//! The OpenAI API handlers: `GET /v1/models` (model-aware routing) and
//! `POST /v1/chat/completions` — request parsing and validation, model
//! resolution, cache-key computation, the prefilter short-circuit
//! (reject / cached serve before any slot or backend work) and the
//! coalescing leader/follower orchestration around
//! [`run_pipeline`](super::pipeline::run_pipeline).

use super::AppState;
use super::logging::{
    PerfInner, PipelineLog, fill_perf_from_value, perf_from_outcome, with_pipeline_log,
};
use super::pipeline::run_pipeline;
use super::respond::{json_error, short16};
use super::sse::{
    render_follower_json, render_stream_follower_terminal, sse_from_completion, sse_response_bytes,
    sse_response_simple,
};
use crate::coalesce::{Flight, SharedOutcome};
use crate::hashing;
use crate::identity::TenantInfo;
use axum::body::{Body, to_bytes};
use axum::extract::State;
use axum::http::{Request, StatusCode};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use lpcache_plugins::{PrefilterDecision, PrefilterRequest};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::sync::mpsc;

pub(super) async fn models(State(state): State<AppState>, req: Request<Body>) -> Response {
    // Model-aware routing: advertise the distinct configured model ids
    // (one entry per model, order of first backend); legacy mode: the
    // single configured MODEL_ID.
    let resp = if state.config.model_routing_enabled() {
        let data: Vec<Value> = state
            .config
            .available_model_ids()
            .into_iter()
            .map(|id| json!({ "id": id }))
            .collect();
        axum::Json(json!({ "data": data })).into_response()
    } else {
        axum::Json(json!({ "data": [{ "id": state.config.model_id }] })).into_response()
    };
    // Caller identity attribution (when the identity middleware ran).
    let tenant = req.extensions().get::<TenantInfo>().map(|t| t.id.clone());
    with_pipeline_log(
        resp,
        PipelineLog {
            tenant,
            ..Default::default()
        },
    )
}

pub(super) async fn chat(
    State(state): State<AppState>,
    req: axum::http::Request<Body>,
) -> Response {
    let t0 = Instant::now();
    // Caller identity (when the identity middleware authenticated this
    // request): attributed in the pipeline log / accounting spool.
    let tenant = req.extensions().get::<TenantInfo>().map(|t| t.id.clone());
    // The request's HTTP headers (names lowercased, values as strings) are
    // shared with the prefilter so header-driven adapters (e.g. the
    // `result_cache` plugin's `cache_control` no-cache bypass) can see them.
    let headers: Vec<(String, String)> = req
        .headers()
        .iter()
        .filter_map(|(name, value)| {
            value
                .to_str()
                .ok()
                .map(|v| (name.as_str().to_ascii_lowercase(), v.to_string()))
        })
        .collect();
    let raw = match to_bytes(req.into_body(), usize::MAX).await {
        Ok(b) => b,
        Err(e) => return json_error(400, format!("reading body failed: {e}")),
    };
    // Payload log (when enabled): capture the raw payload and headers as
    // they arrive — before JSON validation, so malformed bodies are
    // logged too (without a key, since the key is only known for parsed
    // requests).
    let body: Value = match serde_json::from_slice(&raw) {
        Ok(v) => v,
        Err(e) => {
            state.log_payload(None, &raw, &headers);
            return json_error(422, format!("invalid json body: {e}"));
        }
    };
    if !body.is_object() {
        state.log_payload(None, &raw, &headers);
        return json_error(422, "request body must be a JSON object");
    }

    let messages = body
        .get("messages")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let stream = body.get("stream").and_then(Value::as_bool).unwrap_or(false);
    let client_model = body
        .get("model")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(&state.config.model_id)
        .to_string();

    if state.clients.is_empty() {
        return json_error(503, "no backends configured");
    }
    // The model id the cache key and KV filenames are addressed by. With
    // model-aware routing (every backend has a configured `model_id`) the
    // request's `model` must match one of them (case-insensitive) —
    // otherwise the request is a 404 (the model is not served) — and the
    // matched id, lowercased, is used in the key and in the KV file
    // prefix. Without it (the default), the model id the first backend
    // reports (used for cache keys only, as before).
    let backend_model_id = if state.config.model_routing_enabled() {
        let available = state.config.available_model_ids();
        if !available
            .iter()
            .any(|m| m.eq_ignore_ascii_case(&client_model))
        {
            let list = available.join(", ");
            tracing::info!("model_not_found model={client_model}");
            let mut pl = PipelineLog {
                model: Some(client_model.clone()),
                stream: Some(stream),
                tenant: tenant.clone(),
                ..Default::default()
            };
            pl.reason = Some("model_not_found".into());
            return with_pipeline_log(
                json_error(
                    404,
                    format!("model not found: {client_model} (available: {list})"),
                ),
                pl,
            );
        }
        client_model.to_lowercase()
    } else {
        // model_id is taken from the first backend (used for cache keys only)
        state.clients[0].get_model_id().await
    };
    // Lowercase model id for the KV filenames (`{kv_model}_{key}`); the
    // slot manager also filters slot selection on it (model-aware routing).
    let kv_model = backend_model_id.to_lowercase();

    let prefix = hashing::raw_prefix(&messages);
    let full_for_key = format!("{}\n{}", backend_model_id, prefix);
    let key = hashing::prefix_key_sha256(&full_for_key);
    let blocks = hashing::block_hashes_from_text(&prefix, state.config.words_per_block);
    let n_words = hashing::words_from_text(&prefix).len();
    let is_big = n_words > state.config.big_threshold_words;

    // Payload log (when enabled): one file with this request's raw
    // payload (plus a paired `.headers` file), named with the request's
    // KV cache key.
    state.log_payload(Some(&key), &raw, &headers);

    // Request log: the pipeline view of this request (carried in the
    // response's extensions to the request-log middleware); filled in as
    // far as the request gets.
    let mut pl = PipelineLog {
        model: Some(client_model.clone()),
        stream: Some(stream),
        tenant,
        key: Some(short16(&key)),
        key_full: Some(key.clone()),
        n_words: Some(n_words),
        is_big: Some(is_big),
        // Shared performance state (request log); filled in as the backend
        // response arrives.
        perf: Some(Arc::new(Mutex::new(PerfInner::default()))),
        ..Default::default()
    };

    // Prefilter adapter: short-circuit the request before coalescing,
    // slot acquisition, or backend dispatch. A `Reject` gets an immediate
    // JSON error, a `Serve` gets a previously cached backend result — in
    // both cases the request never reaches the llama-server backend (no
    // slot, no restore/save, no meta file, no coalescing group).
    if let Some(pf) = &state.prefilter {
        let preq = PrefilterRequest {
            body: body.clone(),
            messages: Value::Array(messages.clone()),
            model: client_model.clone(),
            backend_model_id: backend_model_id.clone(),
            stream,
            key: key.clone(),
            n_words,
            is_big,
            headers,
        };
        match pf.check(&preq).await {
            PrefilterDecision::Accept => {
                pl.cache_hit = Some(false);
                tracing::debug!(
                    "prefilter_accept filter={} key={}",
                    pf.name(),
                    short16(&key)
                );
            }
            PrefilterDecision::Reject { status, message } => {
                tracing::info!(
                    "prefilter_reject filter={} key={} status={status} n_words={n_words}",
                    pf.name(),
                    short16(&key)
                );
                pl.cache_hit = Some(false);
                pl.reason = Some("prefilter_reject".into());
                return with_pipeline_log(json_error(status, message), pl);
            }
            PrefilterDecision::Serve { status, body } => {
                tracing::info!(
                    "prefilter_serve filter={} key={} status={status} stream={} n_words={n_words}",
                    pf.name(),
                    short16(&key),
                    stream
                );
                pl.cache_hit = Some(true);
                // The cached backend result carries the original
                // `usage`/`timings` — log them as this request's
                // performance (it never reached the backend).
                if let Some(perf) = &pl.perf {
                    fill_perf_from_value(perf, &body);
                }
                // A streaming client expects SSE, not a JSON blob: convert
                // the cached completion to a `text/event-stream` body. A
                // non-2xx cached result is served as JSON (an error), since
                // only a successful completion can be turned into a stream.
                if stream && status == 200 {
                    let sse = sse_from_completion(&body, &client_model);
                    return with_pipeline_log(sse_response_bytes(&sse), pl);
                }
                let st = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
                return with_pipeline_log((st, axum::Json(body)).into_response(), pl);
            }
        }
    }

    // Concurrent-request coalescing (`COALESCE_REQUESTS`): concurrent
    // requests with the same cache key share one backend call — the first
    // becomes the group's leader, the rest wait for its result. Grouping is
    // based solely on the cache key (message content + backend model id):
    // generation parameters do NOT break groups, so followers receive the
    // leader's generated result (leader's sampling params, max_tokens, and
    // stream mode apply to the whole group).
    let grouped: Option<(String, Arc<Flight>)> = if state.config.coalesce_requests {
        let fk = key.clone();
        let (flight, leader) = state.sf.enter(&fk);
        if leader {
            tracing::info!("coalesce_lead key={} group={}", short16(&key), short16(&fk));
            Some((fk, flight))
        } else {
            tracing::info!("coalesce_join key={} group={}", short16(&key), short16(&fk));
            pl.coalesced = Some("follower");
            return with_pipeline_log(
                follower_response(
                    flight,
                    &client_model,
                    stream,
                    state.config.stream_queue_size,
                    pl.perf.clone(),
                )
                .await,
                pl,
            );
        }
    } else {
        None
    };

    if let Some((fk, flight)) = grouped {
        // Leader. Run the pipeline in a spawned task so a disconnect of the
        // leader's own client cannot strand the group's followers: the task
        // always runs to completion and finishes the flight.
        pl.coalesced = Some("leader");
        let state2 = state.clone();
        let body2 = body.clone();
        let client_model2 = client_model.clone();
        let backend_model_id2 = backend_model_id.clone();
        let kv_model2 = kv_model.clone();
        let key2 = key.clone();
        let blocks2 = blocks.clone();
        let prefix2 = prefix.clone();
        let pl2 = pl.clone();
        let grouped2 = Some((fk.clone(), Arc::clone(&flight)));
        let handle = tokio::spawn(async move {
            run_pipeline(
                &state2,
                &body2,
                &client_model2,
                stream,
                &backend_model_id2,
                &kv_model2,
                &key2,
                &blocks2,
                &prefix2,
                is_big,
                n_words,
                t0,
                grouped2,
                pl2,
            )
            .await
        });
        let (resp, outcome) = match handle.await {
            Ok(t) => t,
            Err(e) => {
                // The leader task died (panic/abort): unblock the group.
                flight.finish(SharedOutcome::Json(
                    500,
                    json!({ "error": format!("coalesced leader failed: {e}") }),
                ));
                state.sf.forget(&fk);
                pl.reason = Some("coalesce_leader_failed".into());
                return with_pipeline_log(
                    json_error(500, format!("internal error: coalesced leader failed: {e}")),
                    pl,
                );
            }
        };
        if let Some(o) = outcome {
            flight.finish(o);
            state.sf.forget(&fk);
        }
        // `None` outcome: streaming leader — its reader task finishes the
        // flight after the stream ends.
        return resp;
    }

    // Coalescing disabled: run inline (cancellation semantics unchanged).
    let (resp, _outcome) = run_pipeline(
        &state,
        &body,
        &client_model,
        stream,
        &backend_model_id,
        &kv_model,
        &key,
        &blocks,
        &prefix,
        is_big,
        n_words,
        t0,
        None,
        pl,
    )
    .await;
    resp
}

/// Wait for the leader's terminal result.
///
/// The wakeup interest must be registered (`enable`) **before** the outcome
/// check: `Notify::notified()` only registers on the future's first poll, so
/// a `finish()` landing between an un-poll'ed `notified()` and that first
/// poll would otherwise be lost and the follower would hang forever.
async fn wait_outcome(flight: &Flight) -> SharedOutcome {
    loop {
        let notified = flight.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(o) = flight.outcome() {
            return o;
        }
        notified.await;
    }
}

/// Serve a coalesced (follower) request from the leader's result: no slot
/// is acquired, no backend call is made, and no meta file is written. The
/// leader's `usage`/`timings` (carried in its terminal outcome) are
/// copied into `perf` for the follower's request-log record.
async fn follower_response(
    flight: Arc<Flight>,
    client_model: &str,
    stream: bool,
    stream_queue_size: usize,
    perf: Option<Arc<Mutex<PerfInner>>>,
) -> Response {
    if !stream {
        let outcome = wait_outcome(&flight).await;
        perf_from_outcome(perf.as_ref(), &outcome);
        return render_follower_json(&outcome, client_model);
    }
    // Stream follower: wait until the leader either starts streaming or
    // fails; then tail the live buffer or mirror the error.
    loop {
        let notified = flight.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(o) = flight.outcome() {
            perf_from_outcome(perf.as_ref(), &o);
            return render_stream_follower_terminal(&o, client_model);
        }
        if flight.stream_started() {
            break;
        }
        notified.await;
    }
    let (tx, rx) = mpsc::channel(stream_queue_size);
    let flight2 = Arc::clone(&flight);
    let perf2 = perf;
    tokio::spawn(async move {
        let mut pos = 0usize;
        loop {
            let notified = flight2.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let chunk = flight2.drain_sse_from(&mut pos);
            if !chunk.is_empty() && tx.send(Ok(Bytes::from(chunk))).await.is_err() {
                return; // client went away
            }
            if flight2.outcome().is_some() {
                // Final drain in case the last append raced the finish.
                let rest = flight2.drain_sse_from(&mut pos);
                if !rest.is_empty() {
                    let _ = tx.send(Ok(Bytes::from(rest))).await;
                }
                // Request log: the leader's performance data.
                if let Some(o) = flight2.outcome() {
                    perf_from_outcome(perf2.as_ref(), &o);
                }
                return;
            }
            notified.await;
        }
    });
    sse_response_simple(rx)
}
