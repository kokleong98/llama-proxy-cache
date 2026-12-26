//! The per-request backend pipeline (restore lookup -> slot acquire ->
//! backend call -> save/meta -> release): the [`run_pipeline`]
//! orchestration with the connection-failure failover retry (up to 2
//! attempts on a different backend), the outgoing-body construction and
//! the PD-disaggregation prefill handoff (see
//! `docs/pd-disaggregation.md`).

use super::AppState;
use super::kv::{
    kv_skip_reason, prune_cache, remove_stale_meta, save_big, skip_save_for_self_restore,
    skip_save_on_high_similarity, touch_restored_meta,
};
use super::logging::{
    PipelineLog, fill_perf_from_value, restore_call_label, with_pipeline_log, with_slot,
};
use super::respond::{err_outcome, short16};
use super::stream::{StreamReaderArgs, stream_reader};
use crate::coalesce::{Flight, SharedOutcome};
use crate::config::PdDecodeMode;
use crate::hashing;
use crate::slot_manager::{AcquireTimeout, GSlot, PdTask, SlotGuard};
use axum::body::Body;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use futures::StreamExt;
use lpcache_plugins::{BackendError, JsonChat, RestoreOutcome};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::mpsc;

/// The per-request pipeline (restore lookup -> slot acquire -> backend call
/// -> save/meta -> release). Returns the response and, when coalescing is
/// active, the outcome shared with the group's followers (`None` for a
/// streaming leader: its reader task finishes the flight after the stream
/// ends). `pl` (the request log's pipeline view) is filled in with the
/// slot-related fields plus the failure reason, and attached to the
/// returned response.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_pipeline(
    state: &AppState,
    body: &Value,
    client_model: &str,
    stream: bool,
    backend_model_id: &str,
    kv_model: &str,
    key: &str,
    blocks: &[String],
    prefix: &str,
    is_big: bool,
    n_words: usize,
    t0: Instant,
    grouped: Option<(String, Arc<Flight>)>,
    mut pl: PipelineLog,
) -> (Response, Option<SharedOutcome>) {
    let mut restore_key: Option<String> = None;
    // The shared block prefix (in blocks) of the picked restore candidate
    // — feeds the `SKIP_SAVE_SIMILARITY_TH` post-request save-skip check.
    let mut restore_lcp: Option<usize> = None;
    if is_big {
        if state.config.backends.iter().any(|b| b.kv_cache) {
            // Candidate selection runs against the in-memory meta mirror
            // (see the `meta_store` module) — no per-request meta-file
            // reads: the store is populated at the save stage, loaded
            // from disk at startup, re-synced after each cleanup round,
            // and cold-loaded from disk once while still empty.
            match hashing::find_best_restore_candidate_metas(
                &state.meta_store.candidates(&state.config.meta_dir),
                blocks,
                state.config.words_per_block,
                state.config.lcp_th,
                backend_model_id,
            ) {
                Some((k, ratio, lcp)) => {
                    tracing::info!(
                        "restore_candidate basename={} ratio={ratio:.3}",
                        short16(&k)
                    );
                    restore_key = Some(k.clone());
                    restore_lcp = Some(lcp);
                    // Request log: the candidate the LCP scan picked (may
                    // differ from the request's own key — a closest-prefix
                    // match) and how much of the prompt it covers.
                    pl.restore_candidate = Some(short16(&k));
                    pl.lcp_ratio = Some(ratio);
                    // The save-skip-rule similarity (the metric
                    // `SKIP_SAVE_SIMILARITY_TH` compares against) — computed
                    // here, at candidate selection, so it is in the request
                    // record whether or not the save is actually skipped.
                    pl.save_sim = Some(hashing::block_similarity(lcp, blocks.len()));
                }
                None => tracing::info!("restore_candidate none"),
            }
        } else {
            // No backend supports KV save/restore: skip the meta lookup
            // entirely (a restore could never be issued).
            tracing::info!("kv_restore_skipped reason=no_kv_enabled_backend");
        }
    } else {
        tracing::info!(
            "small_request n_words={n_words} threshold={}",
            state.config.big_threshold_words
        );
    }

    // PD disaggregation (see `docs/pd-disaggregation.md`): for a big request
    // with PD enabled and a non-`fused` decode mode, hand the prefill to a
    // dedicated prefill slot (bounded chat + KV save under the full `key`),
    // then run the existing decode pipeline on a decode-pool slot that
    // restores the prefill's KV. `sticky` with a `role=both`/kv slot serves
    // in place (the fused path, no KV transfer); any prefill failure — or a
    // `fused` mode — falls back to the fused path unchanged.
    let pd_prefill_done = if is_big
        && state.config.pd_disaggregation
        && state.config.pd_decode_mode != PdDecodeMode::Fused
    {
        if state.config.pd_decode_mode == PdDecodeMode::Sticky && state.sm.shared_pool_nonempty() {
            // Sticky with a shared slot: serve in place (no KV transfer).
            pl.pd_mode = Some("sticky");
            false
        } else {
            let done = run_pd_prefill(
                state,
                body,
                client_model,
                is_big,
                key,
                prefix,
                blocks,
                backend_model_id,
                kv_model,
                restore_key.as_deref(),
                &mut pl,
            )
            .await;
            pl.pd_mode = Some(if done { "pd" } else { "fallback" });
            done
        }
    } else {
        false
    };
    // A successful handoff decodes from the decode pool, restoring the
    // prefill's KV (saved under the full `key`); the decode's bookkeeping
    // (self-restore skip, touch/stale meta) then runs against that key.
    if pd_prefill_done {
        restore_key = Some(key.to_string());
    }

    tracing::info!(
        "before_acquire is_big={is_big} pd={:?} restore_key={}",
        pl.pd_mode,
        restore_key.as_ref().map(|k| short16(k)).unwrap_or_default()
    );

    let guard_result: Result<SlotGuard, AcquireTimeout> = if pd_prefill_done {
        match state
            .sm
            .acquire_pd(PdTask::Decode, restore_key.as_deref(), kv_model)
            .await
        {
            Ok(g) => Ok(g),
            // Decode pool busy: the prefill's KV is already saved under `key`,
            // so a full-pool slot restoring it still works (fused fallback).
            Err(AcquireTimeout) => {
                pl.pd_mode = Some("fallback");
                state.sm.acquire(restore_key.as_deref(), kv_model).await
            }
        }
    } else {
        state.sm.acquire(restore_key.as_deref(), kv_model).await
    };
    let mut guard = match guard_result {
        Ok(g) => g,
        Err(AcquireTimeout) => {
            tracing::error!(
                "acquire_timeout is_big={is_big} restore_key={}",
                restore_key.as_ref().map(|k| short16(k)).unwrap_or_default()
            );
            pl.reason = Some("slot_timeout".into());
            let (resp, o) = err_outcome(503, "all slots busy, please retry later");
            return (with_pipeline_log(resp, pl), Some(o));
        }
    };
    let mut g: GSlot = guard.slot;
    tracing::info!("after_acquire g={g} restored={:?}", guard.restored);
    // Request log: whether the acquire actually loaded the KV cache
    // (`lpcache-restored`; re-tracked when a failover retry re-acquires).
    let mut restored = guard
        .restored
        .as_ref()
        .map(|o| matches!(o, RestoreOutcome::Restored));
    let mut restore_call = restore_call_label(guard.restored, guard.restore_call);
    let mut restore_ms = guard.restore_ms;
    // LRU bookkeeping: a successful restore counts as a "use" of the
    // cached entry — bump its meta timestamp so the post-save prune of
    // this very request cannot evict a cache that was just used
    // (README: pruning is by last save/restore time). A rejected restore
    // may instead remove a stale meta (KV file gone from all slot-save
    // dirs).
    touch_restored_meta(state, &guard, &restore_key, backend_model_id);
    remove_stale_meta(state, &guard, &restore_key, backend_model_id);

    // Up to 2 attempts: a connection-level failure (backend unreachable)
    // retries once on a slot of a *different* backend before the client
    // sees an error (deviation from Python, which returned the 500).
    for attempt in 0..2 {
        let client = Arc::clone(&state.clients[g.be]);
        let out_body = build_out_body(body, client_model, is_big, g);

        tracing::info!(
            "dispatch be={} slot={} is_big={is_big} restored={:?} attempt={attempt} backend_model_id={backend_model_id}",
            g.be,
            g.slot,
            guard.restored
        );

        if stream {
            let sc = match client.chat_stream(&out_body, Some(g.slot)).await {
                Ok(sc) => sc,
                Err(e) if matches!(e, BackendError::Other(_)) => {
                    match retry_after_failure(
                        state,
                        key,
                        g,
                        guard,
                        &restore_key,
                        kv_model,
                        attempt,
                        &e.to_string(),
                    )
                    .await
                    {
                        Some(g2) => {
                            g = g2.slot;
                            restored = g2
                                .restored
                                .as_ref()
                                .map(|o| matches!(o, RestoreOutcome::Restored));
                            restore_call = restore_call_label(g2.restored, g2.restore_call);
                            restore_ms = g2.restore_ms;
                            touch_restored_meta(state, &g2, &restore_key, backend_model_id);
                            remove_stale_meta(state, &g2, &restore_key, backend_model_id);
                            guard = g2;
                            continue;
                        }
                        None => {
                            pl = with_slot(pl, g, restored, restore_call, restore_ms);
                            pl.reason = Some("backend_unreachable".into());
                            let (resp, o) = err_outcome(500, format!("backend unreachable: {e}"));
                            return (with_pipeline_log(resp, pl), Some(o));
                        }
                    }
                }
                Err(e) => {
                    state.sm.mark_used(g);
                    state.sm.release(guard);
                    pl = with_slot(pl, g, restored, restore_call, restore_ms);
                    pl.reason = Some("backend_error".into());
                    let (resp, o) = err_outcome(500, e.to_string());
                    return (with_pipeline_log(resp, pl), Some(o));
                }
            };
            if sc.status != 200 {
                // non-2xx: drain the error body, release, pass status
                // through. The backend answered, so it is reachable.
                let mut err_txt = String::new();
                let mut s = sc.stream;
                while let Some(chunk) = s.next().await {
                    match chunk {
                        Ok(b) => err_txt.push_str(&String::from_utf8_lossy(&b)),
                        Err(_) => break,
                    }
                    if err_txt.len() > 65536 {
                        break;
                    }
                }
                state.sm.report_success(g);
                state.sm.mark_used(g);
                state.sm.release(guard);
                let status =
                    StatusCode::from_u16(sc.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
                let val = json!({ "error": err_txt });
                pl = with_slot(pl, g, restored, restore_call, restore_ms);
                pl.reason = Some(format!("provider_http_{}", sc.status));
                return (
                    with_pipeline_log((status, axum::Json(val.clone())).into_response(), pl),
                    Some(SharedOutcome::Json(sc.status, val)),
                );
            }

            // Reader task (see `stream.rs`): pumps SSE chunks through a
            // bounded channel; in its "finally" it does save_after +
            // write_meta + release when the serving backend has `kv_cache`
            // enabled (the same as the Python reader, including for small
            // requests); a `kv_cache: false` backend is never asked to save
            // and gets no meta file. The client-disconnect handling (the
            // oneshot sender rides in the response body; its drop wakes the
            // reader to abort the upstream request) lives there too.
            let (tx, rx) =
                mpsc::channel::<Result<Bytes, std::io::Error>>(state.config.stream_queue_size);
            let (client_gone_tx, client_gone_rx) = tokio::sync::oneshot::channel::<()>();
            // Coalescing: share every SSE chunk with the group's followers
            // and finish their flight when the stream ends.
            let flight: Option<(String, Arc<Flight>)> = grouped.clone();
            if let Some((_, f)) = &flight {
                // The upstream accepted the stream: followers may now commit
                // to a 200 SSE response.
                f.mark_stream_started();
            }
            tracing::info!("stream_reader_start g={g} key={}", short16(key));
            // `SKIP_SAVE_ON_SELF_RESTORE` + `SKIP_SAVE_SIMILARITY_TH`:
            // evaluated here, before `guard` is moved into the reader —
            // when this request successfully restored its own key
            // (self-restore) or a candidate whose blocks nearly cover its
            // own (high similarity), the reader's "finally" save + meta
            // write are skipped (the file already holds this key's state /
            // the new KV would add little beyond the candidate's).
            let skip_self = skip_save_for_self_restore(
                state.config.skip_save_on_self_restore,
                &guard,
                &restore_key,
                key,
                backend_model_id,
                &state.config.meta_dir,
            );
            let skip_sim = skip_save_on_high_similarity(
                state.config.skip_save_similarity_th,
                &guard,
                &restore_key,
                restore_lcp,
                blocks,
            );
            let skip_save = skip_self || skip_sim;
            let skip_reason = kv_skip_reason(skip_self, restore_lcp, blocks, &restore_key);
            tokio::spawn(stream_reader(StreamReaderArgs {
                g,
                guard,
                sc,
                client_gone_rx,
                tx,
                sm: Arc::clone(&state.sm),
                cfg: Arc::clone(&state.config),
                sf: Arc::clone(&state.sf),
                meta_store: Arc::clone(&state.meta_store),
                key: key.to_string(),
                prefix: prefix.to_string(),
                blocks: blocks.to_vec(),
                backend_model_id: backend_model_id.to_string(),
                kv_model: kv_model.to_string(),
                client_model: client_model.to_string(),
                result_store: state.result_store.clone(),
                flight,
                perf: pl.perf.clone(),
                save_ms: Arc::clone(&pl.save_ms),
                skip_save,
                skip_reason,
            }));

            let headers = [
                (header::CONTENT_TYPE, "text/event-stream"),
                (header::CACHE_CONTROL, "no-cache"),
                (header::CONNECTION, "keep-alive"),
            ];
            // bridge the mpsc receiver into a futures Stream (channel close ends
            // it). The oneshot sender rides along in the unfold state, so it is
            // dropped as soon as the client drops the response body — that drop
            // is what wakes the reader to abort the upstream request.
            let stream =
                futures::stream::unfold((rx, client_gone_tx), |(mut rx, gone_tx)| async move {
                    rx.recv().await.map(|item| (item, (rx, gone_tx)))
                });
            pl = with_slot(pl, g, restored, restore_call, restore_ms);
            return (
                with_pipeline_log((headers, Body::from_stream(stream)).into_response(), pl),
                None,
            );
        } else {
            match client.chat_json(&out_body, Some(g.slot)).await {
                Err(BackendError::HttpStatus { status, body }) => {
                    // mirrors the Python `raise_for_status` path -> 500. The
                    // backend answered, so it is reachable.
                    state.sm.report_success(g);
                    state.sm.mark_used(g);
                    state.sm.release(guard);
                    let body: String = body.chars().take(512).collect();
                    pl = with_slot(pl, g, restored, restore_call, restore_ms);
                    pl.reason = Some(format!("provider_http_{status}"));
                    let (resp, o) =
                        err_outcome(500, format!("provider returned HTTP {status}: {body}"));
                    return (with_pipeline_log(resp, pl), Some(o));
                }
                Err(e) if matches!(e, BackendError::Other(_)) => {
                    match retry_after_failure(
                        state,
                        key,
                        g,
                        guard,
                        &restore_key,
                        kv_model,
                        attempt,
                        &e.to_string(),
                    )
                    .await
                    {
                        Some(g2) => {
                            g = g2.slot;
                            restored = g2
                                .restored
                                .as_ref()
                                .map(|o| matches!(o, RestoreOutcome::Restored));
                            restore_call = restore_call_label(g2.restored, g2.restore_call);
                            restore_ms = g2.restore_ms;
                            touch_restored_meta(state, &g2, &restore_key, backend_model_id);
                            remove_stale_meta(state, &g2, &restore_key, backend_model_id);
                            guard = g2;
                            continue;
                        }
                        None => {
                            pl = with_slot(pl, g, restored, restore_call, restore_ms);
                            pl.reason = Some("backend_unreachable".into());
                            let (resp, o) = err_outcome(500, format!("backend unreachable: {e}"));
                            return (with_pipeline_log(resp, pl), Some(o));
                        }
                    }
                }
                Err(e) => {
                    state.sm.mark_used(g);
                    state.sm.release(guard);
                    pl = with_slot(pl, g, restored, restore_call, restore_ms);
                    pl.reason = Some("backend_error".into());
                    let (resp, o) = err_outcome(500, e.to_string());
                    return (with_pipeline_log(resp, pl), Some(o));
                }
                Ok(JsonChat::NonObject) => {
                    state.sm.report_success(g);
                    state.sm.mark_used(g);
                    state.sm.release(guard);
                    pl = with_slot(pl, g, restored, restore_call, restore_ms);
                    pl.reason = Some("provider_non_object".into());
                    let (resp, o) = err_outcome(502, "provider non-JSON body");
                    return (with_pipeline_log(resp, pl), Some(o));
                }
                Ok(JsonChat::NonJson { message, raw }) => {
                    // provider answered 200 with a non-JSON / broken body (the
                    // backend is reachable). In the Python app the returned error
                    // dict is still a dict, so big requests run the same save +
                    // write-meta path before the 200.
                    state.sm.report_success(g);
                    // The slot served a request (small requests never save, so
                    // without this it would stay "never used" and the free-tier
                    // pick would pin all traffic to the first slot forever).
                    state.sm.mark_used(g);
                    let skip_self = skip_save_for_self_restore(
                        state.config.skip_save_on_self_restore,
                        &guard,
                        &restore_key,
                        key,
                        backend_model_id,
                        &state.config.meta_dir,
                    );
                    let skip_sim = skip_save_on_high_similarity(
                        state.config.skip_save_similarity_th,
                        &guard,
                        &restore_key,
                        restore_lcp,
                        blocks,
                    );
                    let skip_save = skip_self || skip_sim;
                    let save_ok = if is_big {
                        if state.config.backends[g.be].kv_cache && skip_save {
                            // `SKIP_SAVE_ON_SELF_RESTORE` /
                            // `SKIP_SAVE_SIMILARITY_TH`: the request just
                            // restored its own key (the KV file already holds
                            // this key's state) or a nearly identical
                            // candidate (the new KV adds little beyond it) —
                            // skip the redundant save + meta write.
                            // report_success/mark_used ran above.
                            tracing::info!(
                                "kv_save_skipped g={g} key={} reason={}",
                                short16(key),
                                kv_skip_reason(skip_self, restore_lcp, blocks, &restore_key)
                            );
                            prune_cache(&state.config, &state.meta_store);
                            false
                        } else if state.config.backends[g.be].kv_cache {
                            match save_big(
                                state,
                                g,
                                key,
                                prefix,
                                blocks,
                                backend_model_id,
                                kv_model,
                            )
                            .await
                            {
                                Ok(out) => {
                                    // Request log: the total duration of the
                                    // action=save API calls (the backend may
                                    // still have rejected the save with a 500).
                                    if let Ok(mut s) = pl.save_ms.lock() {
                                        *s = Some(out.call_ms);
                                    }
                                    out.ok
                                }
                                Err(b) => {
                                    let (resp, o) = *b;
                                    state.sm.release(guard);
                                    pl = with_slot(pl, g, restored, restore_call, restore_ms);
                                    pl.reason = Some("save_failed".into());
                                    return (with_pipeline_log(resp, pl), Some(o));
                                }
                            }
                        } else {
                            // This backend has kv_cache disabled: no KV save
                            // and no meta write (the KV file could not be
                            // loaded back by this backend anyway).
                            tracing::info!(
                                "kv_save_skipped g={g} key={} reason=backend_kv_cache_disabled",
                                short16(key)
                            );
                            false
                        }
                    } else {
                        false
                    };
                    state.sm.release(guard);
                    tracing::info!(
                        "json_done g={g} key={} saved={save_ok} is_big={is_big} dur_ms={}",
                        short16(key),
                        t0.elapsed().as_millis()
                    );
                    let val = json!({ "object": "error", "message": message, "raw": raw });
                    pl = with_slot(pl, g, restored, restore_call, restore_ms);
                    return (
                        with_pipeline_log(
                            (StatusCode::OK, axum::Json(val.clone())).into_response(),
                            pl,
                        ),
                        Some(SharedOutcome::Json(200, val)),
                    );
                }
                Ok(JsonChat::Object(out)) => {
                    state.sm.report_success(g);
                    // The slot served a request. Big requests also stamp
                    // `last_used` in `save_after`; small requests never save, so
                    // without this explicit mark a small-request-only workload
                    // would keep the first slot in the "never used" free tier
                    // and pin all traffic to it.
                    state.sm.mark_used(g);
                    let skip_self = skip_save_for_self_restore(
                        state.config.skip_save_on_self_restore,
                        &guard,
                        &restore_key,
                        key,
                        backend_model_id,
                        &state.config.meta_dir,
                    );
                    let skip_sim = skip_save_on_high_similarity(
                        state.config.skip_save_similarity_th,
                        &guard,
                        &restore_key,
                        restore_lcp,
                        blocks,
                    );
                    let skip_save = skip_self || skip_sim;
                    let save_ok = if is_big {
                        if state.config.backends[g.be].kv_cache && skip_save {
                            // `SKIP_SAVE_ON_SELF_RESTORE` /
                            // `SKIP_SAVE_SIMILARITY_TH`: the request just
                            // restored its own key (the KV file already holds
                            // this key's state) or a nearly identical
                            // candidate (the new KV adds little beyond it) —
                            // skip the redundant save + meta write.
                            // report_success/mark_used ran above.
                            tracing::info!(
                                "kv_save_skipped g={g} key={} reason={}",
                                short16(key),
                                kv_skip_reason(skip_self, restore_lcp, blocks, &restore_key)
                            );
                            prune_cache(&state.config, &state.meta_store);
                            false
                        } else if state.config.backends[g.be].kv_cache {
                            match save_big(
                                state,
                                g,
                                key,
                                prefix,
                                blocks,
                                backend_model_id,
                                kv_model,
                            )
                            .await
                            {
                                Ok(out) => {
                                    // Request log: the total duration of the
                                    // action=save API calls (the backend may
                                    // still have rejected the save with a 500).
                                    if let Ok(mut s) = pl.save_ms.lock() {
                                        *s = Some(out.call_ms);
                                    }
                                    out.ok
                                }
                                Err(b) => {
                                    let (resp, o) = *b;
                                    state.sm.release(guard);
                                    pl = with_slot(pl, g, restored, restore_call, restore_ms);
                                    pl.reason = Some("save_failed".into());
                                    return (with_pipeline_log(resp, pl), Some(o));
                                }
                            }
                        } else {
                            // This backend has kv_cache disabled: no KV save
                            // and no meta write (the KV file could not be
                            // loaded back by this backend anyway).
                            tracing::info!(
                                "kv_save_skipped g={g} key={} reason=backend_kv_cache_disabled",
                                short16(key)
                            );
                            false
                        }
                    } else {
                        false
                    };
                    state.sm.release(guard);
                    tracing::info!(
                        "json_done g={g} key={} saved={save_ok} is_big={is_big} dur_ms={}",
                        short16(key),
                        t0.elapsed().as_millis()
                    );
                    // Result cache: store the fresh backend result under the
                    // request's cache key so a later same-key (non-stream)
                    // request is answered by the result-cache prefilter
                    // before any slot/backend work (see the `result_cache`
                    // plugin). Streaming results are not stored.
                    if let Some(store) = &state.result_store
                        && let Err(e) = store.store(backend_model_id, key, 200, &out)
                    {
                        tracing::warn!("result_cache_store_fail key={}: {e}", short16(key));
                    }
                    pl = with_slot(pl, g, restored, restore_call, restore_ms);
                    // Request log: the backend's `usage`/`timings` from the
                    // completion (llama.cpp includes them in the response).
                    if let Some(perf) = &pl.perf {
                        fill_perf_from_value(perf, &out);
                    }
                    return (
                        with_pipeline_log(
                            (StatusCode::OK, axum::Json(out.clone())).into_response(),
                            pl,
                        ),
                        Some(SharedOutcome::Json(200, out)),
                    );
                }
            }
        }
    }
    unreachable!("every attempt returns or schedules the retry")
}

/// Build the body sent to llama.cpp (same fields as app.py), pinned to
/// slot `g`.
fn build_out_body(body: &Value, client_model: &str, is_big: bool, g: GSlot) -> Value {
    let mut out_body = body.clone();
    out_body["model"] = json!(client_model);
    out_body["cache_prompt"] = json!(is_big);
    out_body["n_keep"] = json!(-1);
    let mut opts = out_body
        .get("options")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    opts.insert("slot_id".into(), json!(g.slot));
    opts.insert("id_slot".into(), json!(g.slot));
    opts.insert("n_keep".into(), json!(-1));
    opts.insert("cache_prompt".into(), json!(is_big));
    out_body["options"] = Value::Object(opts);
    out_body
}

/// Connection-level failure on slot `g`: log it, trip the circuit breaker,
/// mark the slot used, release it, and — on the first attempt — acquire a
/// slot of a *different* backend for the retry (the restore key is
/// re-attempted there). `None` when the retry budget is spent or no other
/// backend has an eligible slot (single-backend deployment, or every other
/// backend cooling down).
#[allow(clippy::too_many_arguments)]
async fn retry_after_failure(
    state: &AppState,
    key: &str,
    g: GSlot,
    guard: SlotGuard,
    restore_key: &Option<String>,
    kv_model: &str,
    attempt: usize,
    err: &str,
) -> Option<SlotGuard> {
    tracing::warn!("chat_error g={g} key={}: {err}", short16(key));
    state.sm.report_failure(g);
    state.sm.mark_used(g);
    state.sm.release(guard);
    if attempt >= 1 {
        return None;
    }
    let g2 = state
        .sm
        .acquire_excluding(g.be, restore_key.as_deref(), kv_model)
        .await
        .ok()?;
    tracing::info!("chat_retry from_g={g} to_g={} attempt=1", g2.slot);
    Some(g2)
}

/// PD prefill handoff (see `docs/pd-disaggregation.md`). Acquires a
/// prefill-pool slot, runs a bounded chat to compute the prompt KV, saves it
/// under `key` (so the decode slot can restore it), and releases the slot.
/// Returns `true` when the handoff succeeded (the caller then runs the decode
/// from the decode pool, restoring the KV saved here); `false` on any failure
/// (empty prefill pool, acquire timeout, chat or save error) — the caller
/// falls back to the fused path, which recomputes the prefill in place.
#[allow(clippy::too_many_arguments)]
async fn run_pd_prefill(
    state: &AppState,
    body: &Value,
    client_model: &str,
    is_big: bool,
    key: &str,
    prefix: &str,
    blocks: &[String],
    backend_model_id: &str,
    kv_model: &str,
    restore_key: Option<&str>,
    pl: &mut PipelineLog,
) -> bool {
    if !state.sm.pd_pool_nonempty(PdTask::Prefill) {
        return false;
    }
    let guard = match state
        .sm
        .acquire_pd(PdTask::Prefill, restore_key, kv_model)
        .await
    {
        Ok(g) => g,
        Err(AcquireTimeout) => {
            tracing::warn!("pd_prefill_no_slot key={}", short16(key));
            return false;
        }
    };
    let g = guard.slot;
    let prefill_max = state.config.pd_prefill_max_tokens;
    let mut prefill_body = build_out_body(body, client_model, is_big, g);
    prefill_body["max_tokens"] = json!(prefill_max);
    let prefill_slot = g.slot;
    let client = Arc::clone(&state.clients[g.be]);
    let chat_ok = client.chat_json(&prefill_body, Some(g.slot)).await.is_ok();
    let save_ok = chat_ok
        && save_big(state, g, key, prefix, blocks, backend_model_id, kv_model)
            .await
            .map(|out| {
                pl.prefill_slot = Some(prefill_slot);
                pl.kv_transfer_ms = Some(out.call_ms);
                true
            })
            .unwrap_or(false);
    state.sm.release(guard);
    if save_ok {
        tracing::info!(
            "pd_prefill_done prefill_slot={prefill_slot} key={} transfer_ms={:.1}",
            short16(key),
            pl.kv_transfer_ms.unwrap_or(0.0)
        );
    } else {
        tracing::warn!(
            "pd_prefill_failed key={} chat_ok={chat_ok} (falling back to fused)",
            short16(key)
        );
    }
    save_ok
}
