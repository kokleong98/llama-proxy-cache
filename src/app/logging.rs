//! Request logging and caller-identity middleware: the pipeline view of
//! one request ([`PipelineLog`], carried in the response's extensions),
//! the backend-reported performance cells ([`PerfInner`]), the pending
//! request record written when the response body is done
//! ([`PendingRequestLog`]), and the two middlewares — caller identity
//! authentication and the request-log / dashboard / accounting record.

use super::AppState;
use super::respond::json_error;
use crate::coalesce::SharedOutcome;
use crate::procsample::ProcSample;
use crate::slot_manager::GSlot;
use axum::body::Body;
use axum::extract::State;
use axum::http::{Request, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use futures::StreamExt;
use lpcache_plugins::{
    Accounting, Dashboard, RequestLogRecord, RequestLogger, RestoreOutcome, format_utc,
};
use serde_json::Value;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// The lpcache pipeline view of one request, carried in the response's
/// extensions to the request-log middleware (see
/// [`request_log_middleware`]). Every field is optional: it is filled in
/// as far as the request got (a rejected request carries no slot, a small
/// request carries no restore outcome, ...), and whatever is missing
/// renders as `-` in the XLF record.
#[derive(Debug, Clone, Default)]
pub(crate) struct PipelineLog {
    /// `lpcache-model`: the model the client asked for.
    pub model: Option<String>,
    /// `lpcache-stream`.
    pub stream: Option<bool>,
    /// `lpcache-key`: the first 16 hex chars of the cache key.
    pub key: Option<String>,
    /// `lpcache-key-full`: the cache key in full (the 64-hex sha256 — the
    /// full form of `lpcache-key`; the dashboard's KV Cache tab pin control
    /// POSTs it to `/_control/meta/pin|unpin`).
    pub key_full: Option<String>,
    /// Caller identity tenant id (present when the identity middleware
    /// authenticated the request — `--identity-file`; missing otherwise).
    pub tenant: Option<String>,
    /// `lpcache-n-words`.
    pub n_words: Option<usize>,
    /// `lpcache-is-big`.
    pub is_big: Option<bool>,
    /// `lpcache-backend`: the backend index the request ran on.
    pub backend: Option<usize>,
    /// `lpcache-slot`.
    pub slot: Option<usize>,
    /// `lpcache-restored`: present when a KV cache restore was attempted
    /// (missing = not attempted, e.g. small requests).
    pub restored: Option<bool>,
    /// `lpcache-restore-call`: how the restore decision turned out —
    /// `ok` (the backend's `action=restore` call loaded the KV),
    /// `skipped` (no backend call: the slot was already running the
    /// requested KV), `rejected` (the backend refused the call), `failed`
    /// (transient backend error). Missing = not attempted.
    pub restore_call: Option<&'static str>,
    /// `lpcache-restore-ms`: the total duration in ms of the backend's
    /// `action=restore` API call — present only when that call was
    /// actually made (missing for `skipped` restores and when no restore
    /// was attempted).
    pub restore_ms: Option<f64>,
    /// `lpcache-save-ms`: the total duration in ms of the backend's
    /// `action=save` API calls for this request — present when a KV cache
    /// save completed (a big request on a `kv_cache`-enabled backend; the
    /// call is timed even when the backend rejected it with a 500),
    /// missing when no save was attempted (small request, `kv_cache`
    /// disabled, prefilter/follower), when the save was skipped after a
    /// successful self-restore (`SKIP_SAVE_ON_SELF_RESTORE`), or when every
    /// save attempt errored.
    /// Shared state like [`PerfInner`] — for streaming requests the save
    /// runs in the reader task (after the response has started), so the
    /// request log reads the cell when the body completes (a client
    /// disconnect racing the save leaves it missing, like `perf`).
    pub save_ms: Arc<Mutex<Option<f64>>>,
    /// `lpcache-restore-candidate`: the first 16 hex chars of the key the
    /// LCP scan picked as the best restore candidate. Equals `key` when
    /// the request repeats a previously cached prefix exactly; differs
    /// when the closest cached prefix belongs to another key (a
    /// closest-prefix match). Missing = no candidate cleared the LCP
    /// threshold, a small request, or no KV-enabled backend.
    pub restore_candidate: Option<String>,
    /// `lpcache-lcp-ratio`: the longest-common-prefix ratio (0..=1) of that
    /// candidate against the request's block hashes (present exactly when
    /// `restore_candidate` is).
    pub lcp_ratio: Option<f64>,
    /// `lpcache-save-sim`: the save-skip-rule similarity (0..=1) of that
    /// candidate against the request — the shared block prefix's share of
    /// the REQUEST's own blocks (`lcp / len(request blocks)`,
    /// `hashing::block_similarity`), the metric `SKIP_SAVE_SIMILARITY_TH`
    /// compares against. Unlike `lcp_ratio` (the selection ratio
    /// `lcp / min(both)`, always `1.0` for a prefix extension), this is
    /// `1.0` only when the candidate covers the whole request (identical
    /// keys included). Present exactly when `restore_candidate` is.
    pub save_sim: Option<f64>,
    /// `lpcache-cache-hit`: present when a prefilter ran (`true` = served
    /// from the prefilter, `false` = let through).
    pub cache_hit: Option<bool>,
    /// `lpcache-coalesced`: `leader`/`follower` when coalescing is enabled.
    pub coalesced: Option<&'static str>,
    /// `lpcache-reason`: a short pipeline outcome for non-successful
    /// requests (missing = the request completed normally).
    pub reason: Option<String>,
    /// `lpcache-prefill-slot`: the slot that ran the PD prefill task (missing
    /// when the request was not served by PD disaggregation — for a fused or
    /// `sticky` request the prefill ran on the decode slot, so there is no
    /// separate prefill slot to record).
    pub prefill_slot: Option<usize>,
    /// `lpcache-pd-mode`: how a big request was served — `pd` (prefill and
    /// decode on separate slots), `sticky` (served in place by a
    /// `role=both`/kv slot), or `fallback` (PD was requested but fell back to
    /// the fused path). Missing for small requests and when PD is disabled.
    pub pd_mode: Option<&'static str>,
    /// `lpcache-kv-transfer-ms`: the duration in ms of the PD prefill's KV
    /// save — the handoff of the prefill's KV cache that the decode slot
    /// restores. Missing when the request was not served by PD.
    pub kv_transfer_ms: Option<f64>,
    /// Shared backend-reported performance state (see [`PerfInner`]).
    /// Filled in as data arrives — the completion JSON (non-streaming) or
    /// the SSE chunks (streaming) — and read by the request log when the
    /// response body completes. `None` for requests outside the chat
    /// pipeline (e.g. `GET /v1/models`).
    pub perf: Option<Arc<Mutex<PerfInner>>>,
}

/// Attach the pipeline view to a response's extensions (the request-log
/// middleware reads it there when the response body finishes).
pub(super) fn with_pipeline_log(mut resp: Response, pl: PipelineLog) -> Response {
    resp.extensions_mut().insert(pl);
    resp
}

/// Fill in the slot-related fields for a request that ran on slot `g`
/// (`restored`/`restore_call` are present when a KV cache restore was
/// attempted; `restore_ms` when the restore decision actually made the
/// backend's `action=restore` API call).
pub(super) fn with_slot(
    mut pl: PipelineLog,
    g: GSlot,
    restored: Option<bool>,
    restore_call: Option<&'static str>,
    restore_ms: Option<f64>,
) -> PipelineLog {
    pl.backend = Some(g.be);
    pl.slot = Some(g.slot);
    pl.restored = restored;
    pl.restore_call = restore_call;
    pl.restore_ms = restore_ms;
    pl
}

/// The `lpcache-restore-call` value for a guard's restore decision:
/// `None` when no restore was attempted, `skipped` when the slot was
/// already running the requested KV (no backend call), otherwise the
/// outcome of the API call.
pub(super) fn restore_call_label(
    restored: Option<RestoreOutcome>,
    api_called: bool,
) -> Option<&'static str> {
    match restored {
        None => None,
        Some(RestoreOutcome::Restored) if !api_called => Some("skipped"),
        Some(RestoreOutcome::Restored) => Some("ok"),
        Some(RestoreOutcome::Rejected) => Some("rejected"),
        Some(RestoreOutcome::Failed) => Some("failed"),
    }
}

/// Backend-reported performance data for one request, shared between the
/// pipeline (which fills it in as data arrives) and the request-log
/// middleware (which reads it when the response body completes). Every
/// field is optional: it is set only when the backend reports it —
/// missing on failure paths and on backends that predate the `timings`
/// object.
#[derive(Debug, Default, Clone)]
pub(crate) struct PerfInner {
    /// Proxy-side time to first token (streaming): from the start of
    /// stream processing until the first SSE chunk from the backend.
    pub ttft_ms: Option<f64>,
    /// `usage.prompt_tokens`.
    pub prompt_tokens: Option<u64>,
    /// `usage.completion_tokens`.
    pub completion_tokens: Option<u64>,
    /// `usage.prompt_tokens_details.cached_tokens` (or `timings.cache_n`)
    /// — the visible effect of a KV restore.
    pub cached_tokens: Option<u64>,
    /// `timings.prompt_ms` (backend prompt processing, ms).
    pub prefill_ms: Option<f64>,
    /// `timings.predicted_ms` (backend generation, ms).
    pub gen_ms: Option<f64>,
    /// `timings.prompt_per_second`.
    pub prefill_tps: Option<f64>,
    /// `timings.predicted_per_second`.
    pub gen_tps: Option<f64>,
}

/// Fill `perf` from a backend completion object (a non-streaming response,
/// or one parsed SSE `data:` payload): the `usage` token counts and the
/// `timings` statistics (llama.cpp sends both in the final response/chunk
/// of every chat completion). Fields the backend did not report are left
/// untouched.
pub(super) fn fill_perf_from_value(perf: &Arc<Mutex<PerfInner>>, value: &Value) {
    let Ok(mut p) = perf.lock() else {
        return;
    };
    if let Some(u) = value.get("usage") {
        p.prompt_tokens = p
            .prompt_tokens
            .or_else(|| u.get("prompt_tokens").and_then(Value::as_u64));
        p.completion_tokens = p
            .completion_tokens
            .or_else(|| u.get("completion_tokens").and_then(Value::as_u64));
        p.cached_tokens = p.cached_tokens.or_else(|| {
            u.pointer("/prompt_tokens_details/cached_tokens")
                .and_then(Value::as_u64)
        });
    }
    if let Some(t) = value.get("timings") {
        p.cached_tokens = p
            .cached_tokens
            .or_else(|| t.get("cache_n").and_then(Value::as_u64));
        p.prefill_ms = p
            .prefill_ms
            .or_else(|| t.get("prompt_ms").and_then(Value::as_f64));
        p.gen_ms = p
            .gen_ms
            .or_else(|| t.get("predicted_ms").and_then(Value::as_f64));
        p.prefill_tps = p
            .prefill_tps
            .or_else(|| t.get("prompt_per_second").and_then(Value::as_f64));
        p.gen_tps = p
            .gen_tps
            .or_else(|| t.get("predicted_per_second").and_then(Value::as_f64));
    }
}

/// Scan complete SSE `data:` lines in `buf` (consuming them; an incomplete
/// trailing line is kept for the next chunk) and feed each parsed payload
/// to [`fill_perf_from_value`]. The proxy passes the stream through
/// byte-for-byte — this only observes it for the request log.
pub(super) fn process_sse_perf(buf: &mut String, perf: &Arc<Mutex<PerfInner>>) {
    while let Some(pos) = buf.find('\n') {
        let line: String = buf.drain(..=pos).collect();
        let Some(data) = line.trim().strip_prefix("data:") else {
            continue;
        };
        let data = data.trim();
        if data.is_empty() || data == "[DONE]" {
            continue;
        }
        let Ok(v) = serde_json::from_str::<Value>(data) else {
            continue;
        };
        fill_perf_from_value(perf, &v);
    }
}

/// Fill `perf` from a coalesced group's terminal outcome (the leader's
/// completion object, or the leader's recorded SSE stream).
pub(super) fn perf_from_outcome(perf: Option<&Arc<Mutex<PerfInner>>>, outcome: &SharedOutcome) {
    let Some(perf) = perf else {
        return;
    };
    match outcome {
        SharedOutcome::Json(status, value) if *status == 200 => fill_perf_from_value(perf, value),
        SharedOutcome::Sse(bytes) => {
            let mut buf = String::from_utf8_lossy(bytes).into_owned();
            process_sse_perf(&mut buf, perf);
        }
        SharedOutcome::Json(_, _) | SharedOutcome::Raw(..) => {}
    }
}

/// One finished request, pending its XLF record. Rides along in the
/// response body's stream state, so it is dropped exactly when the body
/// is done — the stream completed or the client went away — and the
/// record is written from [`Drop`] (the plugin's `log` is synchronous,
/// and the drop is the only hook a disappearing body offers). Logging
/// failures are warned about and swallowed: request logging never breaks
/// request serving.
struct PendingRequestLog {
    logger: Option<Arc<dyn RequestLogger>>,
    dashboard: Option<Arc<dyn Dashboard>>,
    accounting: Option<Arc<dyn Accounting>>,
    method: String,
    uri: Option<String>,
    client_ip: Option<String>,
    user_agent: Option<String>,
    request_bytes: Option<u64>,
    status: u16,
    pl: PipelineLog,
    t0: Instant,
    /// Process resource counters at request start (see the `procsample`
    /// module); the record's `lpcache-cpu-ms` / `lpcache-disk-*` fields
    /// are the delta against a sample taken when the body is done, and
    /// the `lpcache-ram-*` fields the memory gauges at that sample.
    proc0: ProcSample,
    delivered: Arc<AtomicUsize>,
}

impl Drop for PendingRequestLog {
    fn drop(&mut self) {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        // Read the shared performance state last: by the time the body is
        // done, the streaming reader has observed the final chunks (unless
        // the client went away early — then whatever arrived is logged).
        let perf = self
            .pl
            .perf
            .as_ref()
            .and_then(|p| p.lock().ok().map(|g| g.clone()));
        // The streaming reader's save (which runs after the response
        // started) has finished by now too — same caveat for a client
        // disconnect.
        let save_ms = self.pl.save_ms.lock().ok().and_then(|g| *g);
        // The request's proxy-side resource usage: process counters
        // sampled now minus the sample taken when the request started
        // (see the `procsample` module for the concurrency caveat).
        let proc = self.proc0.delta(&ProcSample::now());
        let record = RequestLogRecord {
            tenant: self.pl.tenant.clone(),
            datetime: Some(format_utc(now.as_secs(), now.subsec_nanos())),
            method: Some(self.method.clone()),
            uri: self.uri.clone(),
            client_ip: self.client_ip.clone(),
            user_agent: self.user_agent.clone(),
            request_bytes: self.request_bytes,
            duration_secs: Some(self.t0.elapsed().as_secs_f64()),
            status: Some(self.status),
            response_bytes: Some(self.delivered.load(Ordering::Relaxed) as u64),
            model: self.pl.model.clone(),
            stream: self.pl.stream,
            key: self.pl.key.clone(),
            key_full: self.pl.key_full.clone(),
            n_words: self.pl.n_words,
            is_big: self.pl.is_big,
            backend: self.pl.backend,
            slot: self.pl.slot,
            restored: self.pl.restored,
            restore_call: self.pl.restore_call,
            restore_ms: self.pl.restore_ms,
            save_ms,
            restore_candidate: self.pl.restore_candidate.clone(),
            lcp_ratio: self.pl.lcp_ratio,
            save_sim: self.pl.save_sim,
            cache_hit: self.pl.cache_hit,
            coalesced: self.pl.coalesced,
            reason: self.pl.reason.clone(),
            prefill_slot: self.pl.prefill_slot,
            pd_mode: self.pl.pd_mode,
            kv_transfer_ms: self.pl.kv_transfer_ms,
            prompt_tokens: perf.as_ref().and_then(|p| p.prompt_tokens),
            completion_tokens: perf.as_ref().and_then(|p| p.completion_tokens),
            cached_tokens: perf.as_ref().and_then(|p| p.cached_tokens),
            prefill_ms: perf.as_ref().and_then(|p| p.prefill_ms),
            gen_ms: perf.as_ref().and_then(|p| p.gen_ms),
            prefill_tps: perf.as_ref().and_then(|p| p.prefill_tps),
            gen_tps: perf.as_ref().and_then(|p| p.gen_tps),
            ttft_ms: perf.as_ref().and_then(|p| p.ttft_ms),
            cpu_ms: proc.cpu_ms,
            disk_read_bytes: proc.disk_read_bytes,
            disk_write_bytes: proc.disk_write_bytes,
            ram_bytes: proc.rss_bytes,
            peak_ram_bytes: proc.peak_rss_bytes,
        };
        if let Some(logger) = &self.logger
            && let Err(e) = logger.log(&record)
        {
            tracing::warn!(
                "request_log_write_fail logger={} status={:?}: {e}",
                logger.name(),
                record.status
            );
        }
        // The dashboard (when loaded) gets the same record for its
        // aggregates; a failure only affects the dashboard, not the log.
        if let Some(dashboard) = &self.dashboard
            && let Err(e) = dashboard.record(&record)
        {
            tracing::warn!(
                "dashboard_record_fail dashboard={} status={:?}: {e}",
                dashboard.name(),
                record.status
            );
        }
        // The usage accounting (when loaded) gets the same record through
        // a bounded non-blocking hand-off: a full queue drops the record
        // (counted and warned about by the plugin) — the request is never
        // held up by accounting I/O.
        if let Some(accounting) = &self.accounting
            && let Err(e) = accounting.record(&record)
        {
            tracing::warn!(
                "accounting_record_fail plugin={} status={:?}: {e}",
                accounting.name(),
                record.status
            );
        }
    }
}

/// Whether `path` is one of the dashboard's own routes (the page at
/// `d.path()` or the stats API at `d.stats_path()` — the only two routes
/// the proxy mounts for a dashboard).
fn is_dashboard_own_route(path: &str, d: &dyn Dashboard) -> bool {
    path == d.path() || path == d.stats_path()
}

/// Caller identity middleware (active when `AppState::identity` is set):
/// authenticates the request against the pre-hashed API key snapshot —
/// one sha256 plus one hashmap probe, no I/O and no `await` in between
/// (see the `identity` module docs) — and inserts the [`crate::identity::TenantInfo`]
/// into the request extensions for attribution. Requests without a
/// valid `Authorization: Bearer <key>` are rejected with 401 before any
/// backend work; the rejection carries a [`PipelineLog`] (reason
/// `missing_api_key` / `invalid_api_key`) so the request-log middleware
/// (the outer layer) still records it. Operator (`/_control/...`) and
/// dashboard-own routes are skipped — same rule as the request-log
/// middleware. With no registry configured this is a pass-through.
pub(super) async fn identity_middleware(
    State(state): State<AppState>,
    req: Request<Body>,
    next: Next,
) -> Response {
    let Some(reg) = state.identity.as_deref() else {
        return next.run(req).await;
    };
    let path = req.uri().path();
    if path.starts_with("/_control/")
        || state
            .dashboard
            .as_deref()
            .is_some_and(|d| is_dashboard_own_route(path, d))
    {
        return next.run(req).await;
    }
    let Some(key) = bearer_key(req.headers()) else {
        tracing::warn!("identity_reject missing_api_key");
        let pl = PipelineLog {
            reason: Some("missing_api_key".into()),
            ..Default::default()
        };
        return with_pipeline_log(
            json_error(401, "missing Authorization: Bearer <api key>"),
            pl,
        );
    };
    match reg.lookup(&key) {
        Some(tenant) => {
            let mut req = req;
            req.extensions_mut().insert(tenant);
            next.run(req).await
        }
        None => {
            tracing::warn!("identity_reject invalid_api_key");
            let pl = PipelineLog {
                reason: Some("invalid_api_key".into()),
                ..Default::default()
            };
            with_pipeline_log(json_error(401, "invalid API key"), pl)
        }
    }
}

/// The presented API key: the `Authorization: Bearer <key>` credential
/// (scheme case-insensitive); `None` when the header is missing, not a
/// bearer credential, or carries an empty key.
fn bearer_key(headers: &axum::http::HeaderMap) -> Option<String> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, credential) = value.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    let credential = credential.trim();
    if credential.is_empty() {
        None
    } else {
        Some(credential.to_string())
    }
}

/// Request-log / dashboard / accounting middleware (active when
/// `AppState::request_log`, `AppState::dashboard` and/or
/// `AppState::accounting` is set): captures the W3C fields of every
/// request (method, URI, client IP, user agent, request bytes from
/// `Content-Length`) plus the process resource counters at request start
/// (the record's `lpcache-cpu-ms` / `lpcache-disk-*` fields are the delta
/// against completion), wraps the response body to count the bytes
/// actually handed to the client, and hands the finished request (see
/// [`PendingRequestLog`]) to the request logger, the dashboard and/or the
/// accounting spool when the body is done. The dashboard's own routes
/// (its page and stats API) are skipped: they are not written to the
/// request log, not fed into the dashboard's aggregates and not recorded
/// for accounting, so the page's polling never inflates the statistics.
pub(super) async fn request_log_middleware(
    State(state): State<AppState>,
    req: Request<Body>,
    next: Next,
) -> Response {
    let logger = state.request_log.clone();
    let dashboard = state.dashboard.clone();
    let accounting = state.accounting.clone();
    if logger.is_none() && dashboard.is_none() && accounting.is_none() {
        return next.run(req).await;
    }
    // The dashboard's own routes (the page + the stats API) are its
    // internal polling, not proxy traffic: skip them entirely so they
    // are neither logged nor counted in the dashboard's own statistics.
    // Same for the operator drain control routes (`/_control/...`):
    // operational traffic, not proxied traffic.
    let path = req.uri().path();
    if path.starts_with("/_control/")
        || dashboard
            .as_deref()
            .is_some_and(|d| is_dashboard_own_route(path, d))
    {
        return next.run(req).await;
    }
    let t0 = Instant::now();
    // Resource counters at request start (the record's `lpcache-cpu-ms`
    // / `lpcache-disk-*` fields are the delta against completion; the
    // `lpcache-ram-*` fields the memory gauges there).
    let proc0 = ProcSample::now();
    let method = req.method().to_string();
    let uri = req.uri().path_and_query().map(|pq| pq.as_str().to_string());
    let client_ip = req
        .extensions()
        .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
        .map(|ci| ci.0.to_string());
    let user_agent = req
        .headers()
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let request_bytes = req
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok());

    let resp = next.run(req).await;
    let (mut parts, body) = resp.into_parts();
    let pl = parts.extensions.remove::<PipelineLog>().unwrap_or_default();
    let status = parts.status.as_u16();
    let delivered = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&delivered);
    let pending = PendingRequestLog {
        logger,
        dashboard,
        accounting,
        method,
        uri,
        client_ip,
        user_agent,
        request_bytes,
        status,
        pl,
        t0,
        proc0,
        delivered,
    };
    // Count the bytes handed to the client; the pending record rides
    // along in the stream state and is dropped (writing the record) when
    // the body is done or the client goes away.
    let stream = futures::stream::unfold(
        (body.into_data_stream(), counter, pending),
        |(mut body, counter, pending)| async move {
            match body.next().await {
                Some(Ok(chunk)) => {
                    counter.fetch_add(chunk.len(), Ordering::Relaxed);
                    Some((Ok(chunk), (body, counter, pending)))
                }
                Some(Err(err)) => Some((Err(err), (body, counter, pending))),
                None => None,
            }
        },
    );
    (parts, Body::from_stream(stream)).into_response()
}
