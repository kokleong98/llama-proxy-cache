//! HTTP API (port of `app.py`).
//!
//! - `GET /v1/models` -> `{"data": [{"id": MODEL_ID}]}` — with
//!   model-aware routing (every backend has a configured `model_id`) the
//!   distinct configured model ids instead
//! - `POST /v1/chat/completions`:
//!   - model-aware routing: the request's `model` must match a backend's
//!     `model_id` (case-insensitive) or the request is a `404`
//!     (`model not found`); requests only run on matching backends, and
//!     the KV cache files are named `{lowercase(model_id)}_{key}`
//!   - big requests (word count > BIG_THRESHOLD_WORDS): `cache_prompt=true`,
//!     restore candidate lookup, save + meta after completion
//!   - small requests: no restore, no save/meta on the non-stream path
//!   - stream: a background reader pumps raw SSE bytes through a bounded
//!     channel; in its "finally" it always saves + writes meta + releases
//!     the slot (same as the Python reader task). If the client drops its
//!     connection, the reader aborts the in-flight request to llama-server
//!     (drops the upstream stream, closing the TCP connection — the backend
//!     has no cancel endpoint) before running the cleanup
//!   - non-stream: the full response is read before it is sent; if the
//!     client drops its connection meanwhile, hyper drops the in-flight
//!     handler future, which drops the backend-client future and aborts the
//!     upstream request to llama-server the same way
//!   - 503 when no slot could be acquired within the 300 s timeout
//! - `POST /_control/backends/{index}/drain|resume` — runtime per-backend
//!   drain control (operator endpoints, always mounted): drain takes a
//!   backend out of rotation (in-flight requests finish, no new ones are
//!   assigned — not even via the all-down fail-open path); resume clears
//!   the drain and re-joins the backend via one inline `GET /v1/models`
//!   probe (the 1 s background probe loop keeps checking while it stays
//!   unhealthy). 404 on an out-of-range index; excluded from the request
//!   log and dashboard aggregates (operator traffic, not proxy traffic)
//! - `POST /_control/meta/pin|unpin` — KV cache pin control (operator
//!   endpoints, always mounted): body `{"key": "<64-hex sha256>"}` sets
//!   the `pinned` flag in the entry's meta file, excluding it from every
//!   cleanup path (the per-save `META_MAX` LRU prune and the periodic
//!   `kv_cleanup` chain-depth + LRU re-enforcement). Pinned entries do
//!   not count toward `META_MAX` or occupy a chain depth slot — pinning
//!   an entry never displaces another. The flag is persisted to disk
//!   first (it survives a restart), then mirrored in the in-memory store.
//! - `GET /_control/identity/list`, `POST /_control/identity/reload|add|remove`
//!   — caller identity management (operator endpoints, always mounted):
//!   list the tenants (hashes only), reload the pre-hashed key file, add
//!   or remove a tenant (a raw key is hashed on arrival, never stored).
//!   Excluded from the request log and dashboard aggregates like the
//!   other control routes; see the `identity` module.
//!   404 when the key has no meta file, 400 on a malformed body; excluded
//!   from the request log and dashboard aggregates like the drain routes
//!
//! Request prefilter (optional): when a prefilter plugin is enabled
//! (e.g. the `keyword` and/or `result_cache` plugins from the
//! `lpcache-plugins` crate, configured via `PLUGINS` or the legacy
//! `PREFILTER_*` settings), every request is checked by it right after
//! body parsing / cache-key computation and **before** coalescing, slot
//! acquisition and backend dispatch: rejected requests get an immediate
//! JSON error, and cached results are served directly — in both cases the
//! request never reaches the llama-server backend (no slot, no
//! restore/save, no meta file, no coalescing group). Successful
//! non-streaming backend results are stored in the result store (when the
//! prefilter plugin is backed by one) after the backend call.
//!
//! Concurrent-request coalescing (`COALESCE_REQUESTS`): when enabled,
//! concurrent requests with the same cache key form one group regardless
//! of generation parameters; the first request ("leader") runs the
//! pipeline above and every other request ("follower") waits for the
//! leader and receives its result. Followers never touch slots, backends
//! or meta files. See the `coalesce` module.
//!
//! Request log (optional): when `REQUEST_LOG` is enabled (or a
//! `request_log` spec is present in `PLUGINS`), a middleware wraps every
//! request: the W3C fields (method, URI, client IP, user agent, request
//! bytes, duration, status) are captured by the middleware, and the
//! lpcache pipeline fields (model, stream, key, n_words, is_big, backend,
//! slot, restored, restore_call, cache_hit, coalesced, reason) are attached by the
//! handlers through the response's extensions (`PipelineLog`). One W3C-XLF
//! record is written through the `RequestLogger` plugin when the response
//! body is done — completed, errored, or the client went away — and
//! logging failures are swallowed: logging never breaks request serving.
//! The built-in plugin size-rotates the log file. The middleware also
//! samples the process's CPU and disk-I/O counters (see the `procsample`
//! module) when the request starts and when the body is done, so each
//! record carries the proxy's own resource usage for the request
//! (`lpcache-cpu-ms`, `lpcache-disk-read-bytes`,
//! `lpcache-disk-write-bytes`; approximate under concurrency).
//!
//! The same middleware feeds the loaded dashboard (when one is present)
//! for its aggregates. The dashboard's own routes (its page and
//! `{path}/api/stats`) are its internal polling, not proxy traffic — the
//! middleware skips them, so they are neither written to the request log
//! nor counted in the dashboard's own statistics.
//!
//! The same middleware also feeds the loaded usage accounting plugin (when
//! one is present — `ACCOUNTING_DIR` / an `accounting` spec in
//! `PLUGINS`): each finished request is handed to a bounded spool queue
//! (non-blocking; a full queue drops the record, counted and warned
//! about) and appended as one compact JSONL record to the daily spool
//! file by a dedicated writer thread — for the separate
//! `lpcache-accountant` process to aggregate.
//!
//! Caller identity (optional): when `LPCACHE_IDENTITY_FILE` is set, an
//! inner middleware authenticates every non-control request against the
//! pre-hashed API keys in that file — one sha256 plus one hashmap probe
//! into an in-memory snapshot (no I/O, no `await`: identity never blocks
//! request processing) — inserting the tenant into the request
//! extensions and recording it as the request's `tenant` in the
//! pipeline log / accounting spool. Requests without a valid
//! `Authorization: Bearer <key>` are rejected with 401 (logged with
//! reason `missing_api_key` / `invalid_api_key`). Tenants are managed at
//! runtime through the `/_control/identity/...` endpoints.

use crate::coalesce::{Flight, SharedOutcome, SingleFlight};
use crate::config::{Config, PdDecodeMode};
use crate::hashing;
use crate::meta_store::MetaStore;
use crate::procsample::ProcSample;
use crate::slot_manager::{AcquireTimeout, GSlot, PdTask, SaveOutcome, SlotGuard, SlotManager};
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{Request, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use bytes::Bytes;
use futures::StreamExt;
use crate::identity::{IdentityEntry, IdentityRegistry, TenantInfo, key_hash_hex};
use lpcache_plugins::{
    Accounting, BackendError, BackendScope, BackendStatus, Dashboard, JsonChat, LiveKv,
    LlamaBackend, PayloadLogger, Prefilter, PrefilterDecision, PrefilterRequest, ProxyStatus,
    RequestLogRecord, RequestLogger, RestoreOutcome, ResultStore, format_utc,
};
use serde_json::{Value, json};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;

/// Shared application state (Python: `app.state`).
#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub clients: Vec<Arc<dyn LlamaBackend>>,
    pub sm: Arc<SlotManager>,
    /// In-flight coalesced request groups (active when
    /// `config.coalesce_requests` is enabled).
    pub sf: Arc<SingleFlight>,
    /// Optional prefilter plugin consulted before any slot/backend work
    /// (`None` when no prefilter plugin is configured — the default; see
    /// the `lpcache_plugins` crate).
    pub prefilter: Option<Arc<dyn Prefilter>>,
    /// Optional result store (set when a prefilter plugin is backed by one,
    /// e.g. the `result_cache` plugin): fresh non-streaming backend
    /// results are stored here under the request's cache key, and the
    /// backing prefilter serves hits before any slot/backend work.
    pub result_store: Option<Arc<dyn ResultStore>>,
    /// Optional request logger (the built-in `request_log` plugin, loaded
    /// from `REQUEST_LOG` / the `PLUGINS` settings): one W3C-XLF record is
    /// appended per finished request (`None` = disabled — the default).
    pub request_log: Option<Arc<dyn RequestLogger>>,
    /// Optional request-payload logger (the built-in `payload_log` plugin,
    /// loaded from `REQUEST_PAYLOAD_DIR` / the `PLUGINS` settings): each
    /// chat request's raw payload (plus its HTTP headers in a paired
    /// `.headers` file) is written to a unique file in its configured
    /// directory as it arrives — before parsing, prefiltering or backend
    /// dispatch, so malformed and rejected requests are captured too
    /// (`None` = disabled — the default).
    pub payload_log: Option<Arc<dyn PayloadLogger>>,
    /// Optional dashboard plugin (the built-in `dashboard` plugin, loaded
    /// from the `PLUGINS` settings): serves the real-time statistics web
    /// page at its configured path and receives one
    /// [`RequestLogRecord`] per finished request for its aggregates —
    /// its own page/stats routes are excluded (`None` = disabled — the
    /// default).
    pub dashboard: Option<Arc<dyn Dashboard>>,
    /// Optional usage accounting plugin (the built-in `accounting`
    /// plugin, loaded from `ACCOUNTING_DIR` / the `PLUGINS` settings):
    /// every finished request is handed to a bounded spool queue as one
    /// compact JSONL record and appended to the daily spool file by a
    /// dedicated writer thread — accounting I/O never blocks or breaks
    /// request serving (`None` = disabled — the default). A separate
    /// process (`lpcache-accountant`) aggregates the spool.
    pub accounting: Option<Arc<dyn Accounting>>,
    /// Optional caller identity registry (loaded from
    /// `config.identity_file` at startup): when present, the identity
    /// middleware authenticates every non-control request against the
    /// pre-hashed API keys (`Authorization: Bearer <key>`), 401 on miss —
    /// a sha256 + hashmap probe, never I/O (see the `identity` module).
    /// `None` = identity checking disabled (the default).
    pub identity: Option<Arc<IdentityRegistry>>,
    /// In-memory mirror of `META_DIR` (see the `meta_store` module): a
    /// write-through cache of the per-key meta files, populated at the
    /// save stage and re-synced from disk at startup and after each
    /// periodic cleanup round. Restore-candidate selection reads it
    /// instead of re-reading the meta files on every big request, and
    /// its per-slot "live KV key" tags back the dashboard's live-slot
    /// view.
    pub meta_store: Arc<MetaStore>,
}

impl AppState {
    /// Persist this request's raw payload and HTTP headers to the payload
    /// logger (when loaded): the write runs on the blocking pool so the
    /// async hot path never blocks on disk; a failure is logged and
    /// swallowed — payload logging never breaks request serving.
    fn log_payload(&self, key: Option<&str>, raw: &[u8], headers: &[(String, String)]) {
        let Some(logger) = self.payload_log.as_ref() else {
            return;
        };
        let logger = Arc::clone(logger);
        let key = key.map(str::to_string);
        let payload = raw.to_vec();
        let headers = headers.to_vec();
        tokio::task::spawn_blocking(move || {
            if let Err(e) = logger.log_payload(key.as_deref(), &payload, &headers) {
                tracing::error!("payload_log_write_fail logger={}: {e}", logger.name());
            }
        });
    }
}

pub fn router(state: AppState) -> Router {
    let mut router = Router::new()
        .route("/v1/models", get(models))
        .route("/v1/chat/completions", post(chat))
        // Runtime per-backend drain control (operator endpoints; keep the
        // proxy on a trusted network, like the rest of its surface):
        // take a backend out of / back into rotation at runtime.
        .route("/_control/backends/{index}/drain", post(control_drain))
        .route("/_control/backends/{index}/resume", post(control_resume))
        // KV cache pin control (operator endpoints; `/_control/` traffic is
        // excluded from the request log and dashboard stats like the
        // backend drain routes above): exclude a cached entry from every
        // cleanup path (per-save LRU prune + periodic kv_cleanup) — body
        // `{"key": "<64-hex sha256>"}`.
        .route("/_control/meta/pin", post(control_meta_pin))
        .route("/_control/meta/unpin", post(control_meta_unpin))
        // Caller identity management (operator endpoints; same trusted-
        // network posture as the backend drain routes above): list the
        // tenants, reload the pre-hashed key file, add or remove a tenant.
        .route("/_control/identity/list", get(control_identity_list))
        .route("/_control/identity/reload", post(control_identity_reload))
        .route("/_control/identity/add", post(control_identity_add))
        .route("/_control/identity/remove", post(control_identity_remove));
    // The dashboard plugin (when loaded) owns its routes: the page at its
    // configured `path` and the stats API at `{path}/api/stats`.
    if let Some(d) = &state.dashboard {
        router = router
            .route(d.path(), get(dashboard_page))
            .route(&d.stats_path(), get(dashboard_stats));
    }
    router
        // Identity middleware (inner layer: the request-log middleware
        // below still sees and logs its 401 rejections): authenticates
        // the request against the pre-hashed key snapshot — sha256 +
        // hashmap probe, no I/O — and is a no-op when no registry is
        // configured.
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            identity_middleware,
        ))
        // `from_fn_with_state` because the middleware extracts
        // `State<AppState>` (plain `from_fn` has no state).
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            request_log_middleware,
        ))
        .with_state(state)
}

async fn models(State(state): State<AppState>, req: Request<Body>) -> Response {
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
    with_pipeline_log(resp, PipelineLog { tenant, ..Default::default() })
}

/// `POST /_control/backends/{index}/drain` — take backend `index` out of
/// rotation at runtime (idempotent). From now on no new request is
/// assigned to it (the pick excludes it unconditionally, even via the
/// all-down fail-open path), while requests already in flight on its
/// slots finish normally. Only the matching resume re-joins it.
///
/// 404 when `index` is out of range. Not logged in the request log (like
/// the dashboard's own routes): this is operator traffic, not proxied
/// traffic.
async fn control_drain(
    AxumPath(index): AxumPath<usize>,
    State(state): State<AppState>,
) -> Response {
    if index >= state.config.backends.len() {
        return (
            StatusCode::NOT_FOUND,
            axum::Json(json!({ "error": "backend index out of range" })),
        )
            .into_response();
    }
    state.sm.drain(index);
    let br = state.sm.breaker_state()[index].clone();
    axum::Json(json!({
        "index": index,
        "drained": br.drained,
        "down": br.down,
        "cooldown_secs": br.cooldown_secs,
        "failure_streak": br.failure_streak,
    }))
    .into_response()
}

/// `POST /_control/backends/{index}/resume` — clear backend `index`'s
/// drain and re-join it with the same health check the background probe
/// loop uses (one `GET /v1/models`): when it answers, the backend is
/// eligible immediately (`rejoined: true`); when it does not, the backend
/// stays out of the pool and the 1 s probe loop keeps checking until it
/// answers (`rejoined: false`). Idempotent.
///
/// 404 when `index` is out of range. Not logged in the request log (like
/// the dashboard's own routes): this is operator traffic, not proxied
/// traffic.
async fn control_resume(
    AxumPath(index): AxumPath<usize>,
    State(state): State<AppState>,
) -> Response {
    if index >= state.config.backends.len() {
        return (
            StatusCode::NOT_FOUND,
            axum::Json(json!({ "error": "backend index out of range" })),
        )
            .into_response();
    }
    let rejoined = state.sm.resume(index).await;
    let br = state.sm.breaker_state()[index].clone();
    axum::Json(json!({
        "index": index,
        "drained": br.drained,
        "down": br.down,
        "cooldown_secs": br.cooldown_secs,
        "failure_streak": br.failure_streak,
        "rejoined": rejoined,
    }))
    .into_response()
}

/// `POST /_control/meta/pin` — pin a cached KV entry: body
/// `{"key": "<64-hex sha256>"}` sets `pinned: true` on its meta file,
/// excluding it from every cleanup path (the per-save `META_MAX` LRU
/// prune and the periodic `kv_cleanup` chain-depth + LRU re-enforcement
/// — see `hashing::Meta::pinned`). The pin is persisted in the meta file
/// first (it survives a proxy restart), then mirrored in the in-memory
/// store, so the change is effective immediately; no cleanup round is
/// needed. Idempotent.
///
/// 404 when the key has no meta file; 400 when the body is not
/// `{"key": "<non-empty string>"}` or the file is corrupt/unreadable.
/// Not logged in the request log (like the other `/_control/` routes):
/// this is operator traffic, not proxied traffic.
async fn control_meta_pin(
    State(state): State<AppState>,
    body: Result<axum::Json<serde_json::Value>, axum::extract::rejection::JsonRejection>,
) -> Response {
    control_meta_set_pin(state, body, true).await
}

/// `POST /_control/meta/unpin` — release a pin (see [`control_meta_pin`])
/// and let the entry take part in cleanup again from the next round.
async fn control_meta_unpin(
    State(state): State<AppState>,
    body: Result<axum::Json<serde_json::Value>, axum::extract::rejection::JsonRejection>,
) -> Response {
    control_meta_set_pin(state, body, false).await
}

/// `GET /_control/identity/list` — the configured tenants (ids, key
/// hashes, tags; never raw keys).
async fn control_identity_list(State(state): State<AppState>) -> Response {
    let Some(reg) = state.identity.as_deref() else {
        return json_error(503, "identity management disabled (--identity-file)");
    };
    axum::Json(json!({ "identities": reg.list() })).into_response()
}

/// `POST /_control/identity/reload` — re-read the identity file and swap
/// the snapshot (the read runs on `spawn_blocking`: identity file I/O
/// never sits on the request path).
async fn control_identity_reload(State(state): State<AppState>) -> Response {
    let Some(reg) = state.identity.clone() else {
        return json_error(503, "identity management disabled (--identity-file)");
    };
    match tokio::task::spawn_blocking(move || reg.reload()).await {
        Ok(Ok(())) => axum::Json(json!({ "ok": true })).into_response(),
        Ok(Err(e)) => json_error(500, format!("identity reload failed: {e}")),
        Err(e) => json_error(500, format!("identity reload task failed: {e}")),
    }
}

/// One identity entry from a control-plane JSON object: trimmed non-empty
/// `id`, exactly one key form — raw `key` (hashed here, never stored) or
/// `key_sha256` (validated by the registry) — and optional `tags`.
fn entry_from_value(v: &serde_json::Value) -> Result<IdentityEntry, String> {
    let id = v.get("id").and_then(Value::as_str).unwrap_or("").trim().to_string();
    if id.is_empty() {
        return Err("empty tenant id".to_string());
    }
    let tags = v
        .get("tags")
        .and_then(Value::as_array)
        .map(|a| a.iter().filter_map(Value::as_str).map(str::to_string).collect())
        .unwrap_or_default();
    let key_hash =
        match (v.get("key").and_then(Value::as_str), v.get("key_sha256").and_then(Value::as_str)) {
            (Some(k), None) => key_hash_hex(k),
            (None, Some(h)) => h.trim().to_string(),
            (Some(_), Some(_)) => return Err("give \"key\" or \"key_sha256\", not both".to_string()),
            (None, None) => return Err("needs \"key\" or \"key_sha256\"".to_string()),
        };
    Ok(IdentityEntry { id, key_hash, tags })
}

/// `POST /_control/identity/add` — add (or replace by id) a tenant:
/// body `{"id": "<tenant>", "key": "<raw api key>"}` or
/// `{"id": "<tenant>", "key_sha256": "<64-hex>"}`, plus optional
/// `"tags": ["..."]`. A raw key is hashed here and never stored or
/// logged; the snapshot mutation is in-memory and the file write runs on
/// `spawn_blocking`.
async fn control_identity_add(
    State(state): State<AppState>,
    body: Result<axum::Json<serde_json::Value>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let Some(reg) = state.identity.clone() else {
        return json_error(503, "identity management disabled (--identity-file)");
    };
    let Ok(axum::Json(v)) = body else {
        return json_error(400, "body must be {\"id\": \"<tenant>\", \"key\" | \"key_sha256\": ...}");
    };
    // A single entry object, or a list (`{"identities": [...]}`) for bulk
    // imports: every entry goes through `entry_from_value` and lands in
    // the snapshot in one all-or-nothing `add_all`.
    let entries: Vec<IdentityEntry> = match v.get("identities").and_then(Value::as_array) {
        Some(list) => {
            let mut out = Vec::with_capacity(list.len());
            for (i, e) in list.iter().enumerate() {
                match entry_from_value(e) {
                    Ok(entry) => out.push(entry),
                    Err(msg) => return json_error(400, format!("identities[{i}]: {msg}")),
                }
            }
            if out.is_empty() {
                return json_error(400, "\"identities\" must be a non-empty list");
            }
            out
        }
        None => match entry_from_value(&v) {
            Ok(entry) => vec![entry],
            Err(msg) => {
                return json_error(400, format!("body needs \"key\" (raw) or \"key_sha256\": {msg}"))
            }
        },
    };
    let added = entries.len();
    if let Err(e) = reg.add_all(entries) {
        return json_error(400, format!("identity add failed: {e}"));
    }
    match persist_identity(Arc::clone(&reg)).await {
        Ok(()) => axum::Json(json!({ "ok": true, "added": added })).into_response(),
        Err(r) => r,
    }
}

/// `POST /_control/identity/remove` — remove a tenant: body
/// `{"id": "<tenant>"}`.
async fn control_identity_remove(
    State(state): State<AppState>,
    body: Result<axum::Json<serde_json::Value>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let Some(reg) = state.identity.clone() else {
        return json_error(503, "identity management disabled (--identity-file)");
    };
    let Ok(axum::Json(v)) = body else {
        return json_error(400, "body must be {\"id\": \"<tenant>\"}");
    };
    let id = v.get("id").and_then(Value::as_str).unwrap_or("").trim().to_string();
    if id.is_empty() {
        return json_error(400, "body must be {\"id\": \"<tenant>\"}");
    }
    let removed = reg.remove(&id);
    match persist_identity(Arc::clone(&reg)).await {
        Ok(()) => axum::Json(json!({ "ok": true, "removed": removed })).into_response(),
        Err(r) => r,
    }
}

/// Persist the snapshot to the identity file off the async workers
/// (blocking write); `Ok(())` = persisted, `Err(resp)` = the error
/// response to return.
// axum's `Response` is inherently larger than 128 bytes; boxing the Err
// variant would only add indirection at the two call sites for no gain.
#[allow(clippy::result_large_err)]
async fn persist_identity(reg: Arc<IdentityRegistry>) -> Result<(), Response> {
    match tokio::task::spawn_blocking(move || reg.persist()).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => {
            tracing::error!("identity_persist_fail: {e}");
            Err(json_error(500, format!("identity persist failed: {e}")))
        }
        Err(e) => Err(json_error(500, format!("identity persist task failed: {e}"))),
    }
}

/// The shared pin/unpin implementation: parse `{"key": ...}`, flip the
/// flag on disk (write-through, then store), and report the result.
async fn control_meta_set_pin(
    state: AppState,
    body: Result<axum::Json<serde_json::Value>, axum::extract::rejection::JsonRejection>,
    pinned: bool,
) -> Response {
    let key = match body {
        Ok(axum::Json(v)) => match v.get("key").and_then(|k| k.as_str()) {
            Some(k) if !k.trim().is_empty() => k.trim().to_string(),
            _ => {
                return (
                    StatusCode::BAD_REQUEST,
                    axum::Json(json!({ "error": "body must be {\"key\": \"<64-hex sha256>\"}" })),
                )
                    .into_response();
            }
        },
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                axum::Json(json!({ "error": "body must be {\"key\": \"<64-hex sha256>\"}" })),
            )
                .into_response();
        }
    };
    // The key names the meta file (`locate_meta` joins it into a path
    // under META_DIR): enforce the documented shape — a 64-char
    // **lowercase** hex sha256 — before it touches disk. Anything else is
    // rejected: a path-style key (`../..`, an absolute path) would
    // otherwise escape META_DIR, and an uppercase key (no code path ever
    // produces one — hashes are lowercase hex) would otherwise slip past
    // the shape check and reach the disk lookup as a 404 instead of the
    // documented 400. Same class as the KV basename sanitization
    // (`hashing::sanitize_model_prefix`).
    if key.len() != 64
        || !key.bytes().all(|b| b.is_ascii_hexdigit())
        || key.bytes().any(|b| b.is_ascii_uppercase())
    {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({ "error": "body must be {\"key\": \"<64-hex sha256>\"}" })),
        )
            .into_response();
    }
    // Blocking disk I/O (read + atomic rewrite of one small file) — keep
    // it off the async worker threads, like the rest of the meta I/O.
    let store = state.meta_store.clone();
    let meta_dir = state.config.meta_dir.clone();
    let model_id = state.config.model_id.clone();
    let pin_key = key.clone();
    let res =
        tokio::task::spawn_blocking(move || store.pin(&meta_dir, &model_id, &pin_key, pinned))
            .await;
    match res {
        Ok(Ok(_)) => {
            tracing::info!("meta_{} key={}", if pinned { "pinned" } else { "unpinned" }, &key[..key.len().min(16)]);
            axum::Json(json!({ "key": key, "pinned": pinned })).into_response()
        }
        Ok(Err(e)) if e.kind() == std::io::ErrorKind::NotFound => (
            StatusCode::NOT_FOUND,
            axum::Json(json!({
                "error": "no meta file for this key — the entry has been cleaned up (META_MAX LRU / chain-depth eviction); pinning only works while its meta file exists"
            })),
        )
            .into_response(),
        Ok(Err(e)) => (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({ "error": format!("meta file unreadable: {e}") })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({ "error": format!("pin task failed: {e}") })),
        )
            .into_response(),
    }
}

/// Process start (for the dashboard's `uptime_secs`).
fn process_start() -> &'static Instant {
    static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    START.get_or_init(Instant::now)
}

/// The dashboard page route (mounted only when a dashboard plugin is
/// loaded).
async fn dashboard_page(State(state): State<AppState>) -> Response {
    let d = state
        .dashboard
        .as_ref()
        .expect("dashboard page route only mounted when a dashboard is loaded");
    (
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        d.html(),
    )
        .into_response()
}

/// The dashboard stats API query: the page's time filter polls with
/// `?since=<unix seconds>` to scope the plugin's aggregates to
/// `[since, now]` (absent = the plugin's default aggregation) and its
/// backend filter polls with `?backend=<index>` to restrict them to one
/// backend, or with `?backend=cached` to restrict them to the records
/// served from the result cache, `?backend=coalesced` to the coalesced
/// followers and `?backend=coalesced_groups` to the leaders and
/// followers of the coalesced groups (absent = all backends — every
/// statistic, the default). A bad `backend` value is a 400 (a bad
/// `since` value is rejected by axum's `Query` extractor).
#[derive(serde::Deserialize)]
struct StatsQuery {
    since: Option<u64>,
    backend: Option<String>,
}

/// Parse the `?backend` query value: a backend index, or the reserved
/// words `cached` (the records served from the result cache — they
/// never touch a backend), `coalesced` (the coalesced followers — they
/// joined an in-flight group and never touch a backend) and
/// `coalesced_groups` (the leaders and followers of the coalesced
/// groups). Anything else is bad.
fn parse_backend_filter(v: &str) -> Option<BackendScope> {
    match v {
        "cached" => Some(BackendScope::Cached),
        "coalesced" => Some(BackendScope::Coalesced),
        "coalesced_groups" => Some(BackendScope::CoalescedGroups),
        _ => v
            .parse::<u64>()
            .ok()
            .map(|b| BackendScope::Backend(b as usize)),
    }
}

/// The dashboard stats API route (`{path}/api/stats`): the proxy's live
/// [`ProxyStatus`] merged with the plugin's per-request aggregates,
/// range-scoped by the optional `?since` query parameter and
/// backend-scoped by the optional `?backend` query parameter
/// (an index, `cached`, `coalesced` or `coalesced_groups`).
async fn dashboard_stats(
    State(state): State<AppState>,
    Query(q): Query<StatsQuery>,
) -> Result<axum::Json<Value>, (StatusCode, axum::Json<Value>)> {
    let scope = match &q.backend {
        None => BackendScope::All,
        Some(v) => match parse_backend_filter(v) {
            Some(s) => s,
            None => {
                return Err((
                    StatusCode::BAD_REQUEST,
                    axum::Json(json!({
                        "error": format!(
                            "bad backend filter {v:?}: use a backend index or \"cached\"/\"coalesced\"/\"coalesced_groups\""
                        )
                    })),
                ));
            }
        },
    };
    let d = state
        .dashboard
        .as_ref()
        .expect("dashboard stats route only mounted when a dashboard is loaded");
    Ok(axum::Json(d.stats(&capture_status(&state), q.since, scope)))
}

/// Snapshot of the proxy's live state for a dashboard stats poll: slot
/// occupancy, backend circuit breakers, coalesced groups and the KV meta
/// cache size (the plugin adds its own request aggregates on top).
pub(crate) fn capture_status(state: &AppState) -> ProxyStatus {
    let cfg = &state.config;
    let slots = state.sm.slot_snapshot();
    let in_flight = slots.iter().filter(|s| s.busy).count();
    let breaker = state.sm.breaker_state();
    let backends: Vec<BackendStatus> = cfg
        .backends
        .iter()
        .enumerate()
        .map(|(be, b)| {
            let br = breaker.get(be).cloned().unwrap_or_default();
            let busy = slots.iter().filter(|s| s.be == be && s.busy).count();
            BackendStatus {
                url: b.url.clone(),
                n_slots: b.n_slots,
                busy_slots: busy,
                down: br.down,
                cooldown_secs: br.cooldown_secs,
                failure_streak: br.failure_streak,
                drained: br.drained,
                model_id: b.model_id.clone(),
                // PD role + the KV gate: the dashboard's backends tab
                // shows the role and the PD pool membership it implies
                // (a `kv_cache: false` backend is excluded from both
                // pools — fused/fallback only).
                role: b.role.as_str().to_string(),
                kv_cache: b.kv_cache,
            }
        })
        .collect();
    let meta_files = std::fs::read_dir(&cfg.meta_dir)
        .map(|d| d.filter(|e| e.is_ok()).count())
        .unwrap_or(0);
    // The per-slot "live KV key" tags (the in-memory mirror of the
    // slot manager's `last_kv` beliefs) — the dashboard's KV Cache tab
    // shows which key each slot is currently believed to run.
    let live_kv: Vec<LiveKv> = state
        .meta_store
        .live()
        .into_iter()
        .map(|(key, g)| LiveKv {
            key,
            backend: g.be,
            slot: g.slot,
        })
        .collect();
    // The operator-pinned KV keys (the dashboard's KV Cache tab shows a
    // pin marker on their rows): pinned entries are excluded from every
    // cleanup path — see `hashing::Meta::pinned`.
    let pinned_keys = state.meta_store.pinned_keys();
    // Every key the meta store mirrors (the dashboard's KV Cache tab
    // prechecks pinability against it — a row whose key is absent has
    // been cleaned up, so its pin button renders disabled).
    let meta_keys = state.meta_store.keys();
    ProxyStatus {
        version: crate::config::VERSION.to_string(),
        uptime_secs: process_start().elapsed().as_secs_f64(),
        model_id: cfg.model_id.clone(),
        port: cfg.port,
        coalesce_requests: cfg.coalesce_requests,
        slot_routing_policy: cfg.slot_routing_policy.as_str().to_string(),
        big_threshold_words: cfg.big_threshold_words,
        words_per_block: cfg.words_per_block,
        skip_save_similarity_th: cfg.skip_save_similarity_th,
        meta_max: cfg.meta_max,
        meta_files,
        in_flight,
        total_slots: slots.len(),
        active_groups: state.sf.len(),
        backends,
        slots,
        live_kv,
        pinned_keys,
        meta_keys,
    }
}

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
fn with_pipeline_log(mut resp: Response, pl: PipelineLog) -> Response {
    resp.extensions_mut().insert(pl);
    resp
}

/// Fill in the slot-related fields for a request that ran on slot `g`
/// (`restored`/`restore_call` are present when a KV cache restore was
/// attempted; `restore_ms` when the restore decision actually made the
/// backend's `action=restore` API call).
fn with_slot(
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
fn restore_call_label(restored: Option<RestoreOutcome>, api_called: bool) -> Option<&'static str> {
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
fn fill_perf_from_value(perf: &Arc<Mutex<PerfInner>>, value: &Value) {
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
fn process_sse_perf(buf: &mut String, perf: &Arc<Mutex<PerfInner>>) {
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
fn perf_from_outcome(perf: Option<&Arc<Mutex<PerfInner>>>, outcome: &SharedOutcome) {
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
/// (see the `identity` module docs) — and inserts the [`TenantInfo`]
/// into the request extensions for attribution. Requests without a
/// valid `Authorization: Bearer <key>` are rejected with 401 before any
/// backend work; the rejection carries a [`PipelineLog`] (reason
/// `missing_api_key` / `invalid_api_key`) so the request-log middleware
/// (the outer layer) still records it. Operator (`/_control/...`) and
/// dashboard-own routes are skipped — same rule as the request-log
/// middleware. With no registry configured this is a pass-through.
async fn identity_middleware(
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
        let pl = PipelineLog { reason: Some("missing_api_key".into()), ..Default::default() };
        return with_pipeline_log(json_error(401, "missing Authorization: Bearer <api key>"), pl);
    };
    match reg.lookup(&key) {
        Some(tenant) => {
            let mut req = req;
            req.extensions_mut().insert(tenant);
            next.run(req).await
        }
        None => {
            tracing::warn!("identity_reject invalid_api_key");
            let pl = PipelineLog { reason: Some("invalid_api_key".into()), ..Default::default() };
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
async fn request_log_middleware(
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

async fn chat(State(state): State<AppState>, req: axum::http::Request<Body>) -> Response {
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

/// The per-request pipeline (restore lookup -> slot acquire -> backend call
/// -> save/meta -> release). Returns the response and, when coalescing is
/// active, the outcome shared with the group's followers (`None` for a
/// streaming leader: its reader task finishes the flight after the stream
/// ends). `pl` (the request log's pipeline view) is filled in with the
/// slot-related fields plus the failure reason, and attached to the
/// returned response.
#[allow(clippy::too_many_arguments)]
async fn run_pipeline(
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

            // Reader task: pumps SSE chunks through a bounded channel. In its
            // "finally" it does save_after + write_meta + release when the
            // serving backend has `kv_cache` enabled (the same as the Python
            // reader, including for small requests); a `kv_cache: false`
            // backend is never asked to save and gets no meta file.
            //
            // Client-disconnect handling: the response body carries a oneshot
            // sender; when the client drops its connection to the proxy,
            // hyper drops the body, which drops the sender and wakes the
            // reader. The reader then drops the upstream stream *immediately*
            // (aborting the in-flight request to llama-server — the backend
            // has no cancel endpoint, so the closed TCP connection is the
            // cancellation) before running the cleanup.
            let (tx, rx) =
                mpsc::channel::<Result<Bytes, std::io::Error>>(state.config.stream_queue_size);
            let (client_gone_tx, mut client_gone_rx) = tokio::sync::oneshot::channel::<()>();
            let sm = Arc::clone(&state.sm);
            let cfg = Arc::clone(&state.config);
            let sf = Arc::clone(&state.sf);
            let meta_store = Arc::clone(&state.meta_store);
            let key2 = key.to_string();
            let prefix2 = prefix.to_string();
            let blocks2: Vec<String> = blocks.to_vec();
            let model_id2 = backend_model_id.to_string();
            let kv_model2 = kv_model.to_string();
            // Result cache: aggregate the completed stream into a
            // non-streaming completion and store it (only when the store
            // opts into caching streaming results).
            let client_model2 = client_model.to_string();
            let result_store2: Option<Arc<dyn ResultStore>> = state.result_store.clone();
            // Coalescing: share every SSE chunk with the group's followers
            // and finish their flight when the stream ends.
            let flight: Option<(String, Arc<Flight>)> = grouped.clone();
            if let Some((_, f)) = &flight {
                // The upstream accepted the stream: followers may now commit
                // to a 200 SSE response.
                f.mark_stream_started();
            }
            tracing::info!("stream_reader_start g={g} key={}", short16(&key2));

            // Request log: shared performance state (the reader fills in
            // ttft + the backend `usage`/`timings` as the chunks arrive).
            let perf = pl.perf.clone();
            // Request log: shared save-duration cell — the reader's "finally"
            // save runs after this response has started, so the request log
            // reads the cell when the body completes.
            let save_ms_cell = Arc::clone(&pl.save_ms);
            // `SKIP_SAVE_ON_SELF_RESTORE` + `SKIP_SAVE_SIMILARITY_TH`:
            // evaluated here, before `guard` is moved into the reader —
            // when this request successfully restored its own key
            // (self-restore) or a candidate whose blocks nearly cover its
            // own (high similarity), the reader's "finally" save + meta
            // write are skipped (the file already holds this key's state /
            // the new KV would add little beyond the candidate's).
            let skip_self = skip_save_for_self_restore(
                cfg.skip_save_on_self_restore,
                &guard,
                &restore_key,
                key,
                backend_model_id,
                &cfg.meta_dir,
            );
            let skip_sim = skip_save_on_high_similarity(
                cfg.skip_save_similarity_th,
                &guard,
                &restore_key,
                restore_lcp,
                blocks,
            );
            let skip_save = skip_self || skip_sim;
            let skip_reason = kv_skip_reason(skip_self, restore_lcp, blocks, &restore_key);
            tokio::spawn(async move {
                let mut s = sc.stream;
                let mut client_gone = false;
                // Full SSE bytes (for the result cache when enabled).
                let mut sse_all: Vec<u8> = Vec::new();
                let stream_t0 = Instant::now();
                let mut ttft_ms: Option<f64> = None;
                // Line buffer for SSE perf extraction (a chunk may split a
                // `data:` line; the remainder waits for the next chunk).
                let mut perf_buf = String::new();
                loop {
                    tokio::select! {
                        _ = &mut client_gone_rx => {
                            // the client dropped its connection to the proxy
                            // -> stop pumping and abort the upstream request
                            tracing::warn!(
                                "stream_reader_client_gone g={g} key={} (aborting upstream request)",
                                short16(&key2)
                            );
                            client_gone = true;
                            break;
                        }
                        chunk = s.next() => match chunk {
                            None => break,
                            Some(Ok(bytes)) if !bytes.is_empty() => {
                                sse_all.extend_from_slice(&bytes);
                                if let Some((_, f)) = &flight {
                                    f.append_sse(&bytes);
                                }
                                if let Some(perf) = &perf {
                                    if ttft_ms.is_none() {
                                        ttft_ms =
                                            Some(stream_t0.elapsed().as_secs_f64() * 1000.0);
                                        if let Ok(mut pi) = perf.lock() {
                                            pi.ttft_ms = ttft_ms;
                                        }
                                    }
                                    perf_buf
                                        .push_str(&String::from_utf8_lossy(&bytes));
                                    process_sse_perf(&mut perf_buf, perf);
                                }
                                if tx.send(Ok(bytes)).await.is_err() {
                                    // client went away (body dropped) -> stop
                                    // pumping; still clean up
                                    tracing::warn!(
                                        "stream_reader_client_gone g={g} key={}",
                                        short16(&key2)
                                    );
                                    client_gone = true;
                                    break;
                                }
                            }
                            Some(Ok(_)) => {}
                            Some(Err(e)) => {
                                tracing::warn!(
                                    "stream_reader_error g={g} key={}: {e}",
                                    short16(&key2)
                                );
                                break;
                            }
                        },
                    }
                }
                if client_gone {
                    // Abort the request to llama-server now: dropping the
                    // stream closes the upstream TCP connection; the backend
                    // frees its slot when it notices the closed connection.
                    // The cleanup below (save + meta + release) still runs.
                    drop(s);
                }
                // Per-backend `kv_cache` flag: a backend without slot-save
                // support must never be asked to save, and no meta file is
                // written (it could not be loaded back by this backend
                // anyway) — the same gating as the non-streaming save sites.
                let ok = if cfg.backends[g.be].kv_cache && skip_save {
                    // `SKIP_SAVE_ON_SELF_RESTORE` / `SKIP_SAVE_SIMILARITY_TH`:
                    // the request just restored its own key (the KV file
                    // already holds this key's state) or a nearly identical
                    // candidate (the new KV adds little beyond it) — skip
                    // the redundant save + meta write; the slot bookkeeping
                    // still runs.
                    sm.report_success(g);
                    sm.mark_used(g);
                    tracing::info!(
                        "kv_save_skipped g={g} key={} reason={skip_reason}",
                        short16(&key2)
                    );
                    prune_cache(&cfg, &meta_store);
                    false
                } else if cfg.backends[g.be].kv_cache {
                    match sm.save_after(g, &key2, &kv_model2).await {
                        Ok(out) => {
                            sm.report_success(g);
                            // Request log: the total duration of the
                            // action=save API calls (the backend may still
                            // have rejected the save with a 500).
                            if let Ok(mut s) = save_ms_cell.lock() {
                                *s = Some(out.call_ms);
                            }
                            out.ok
                        }
                        Err(e) => {
                            tracing::warn!(
                                "save_after_exception g={g} key={}: {e}",
                                short16(&key2)
                            );
                            if matches!(e, BackendError::Other(_)) {
                                sm.report_failure(g);
                            }
                            sm.mark_used(g);
                            false
                        }
                    }
                } else {
                    sm.report_success(g);
                    // No save happens for this backend, so stamp `last_used`
                    // here — otherwise its slots stay "never used" and the
                    // free-tier pick pins all traffic to the first one.
                    sm.mark_used(g);
                    tracing::info!(
                        "kv_save_skipped g={g} key={} reason=backend_kv_cache_disabled",
                        short16(&key2)
                    );
                    false
                };
                if cfg.backends[g.be].kv_cache && !skip_save {
                    // Save stage (streaming): same write-through as the
                    // non-streaming path — the meta file is written, then
                    // mirrored in the in-memory store; the slot is tagged
                    // only when the backend save actually landed (a 500
                    // leaves the slot's `last_kv` untouched, like
                    // `save_after` does).
                    let meta = hashing::meta_for(
                        &key2,
                        &prefix2,
                        &blocks2,
                        cfg.words_per_block,
                        &model_id2,
                    );
                    if let Err(e) = hashing::write_meta_meta(&cfg.meta_dir, &meta) {
                        tracing::warn!("write_meta_exception key={}: {e}", short16(&key2));
                    } else {
                        meta_store.insert(meta);
                        if ok {
                            meta_store.set_slot(g, &key2);
                        }
                        prune_cache(&cfg, &meta_store);
                    }
                }
                sm.release(guard);
                tracing::info!("stream_reader_done g={g} key={} saved={ok}", short16(&key2));
                // Result cache: a fully-streamed (not client-aborted) result
                // is aggregated into a non-streaming completion and stored,
                // so a later same-key request — streaming or not — can be
                // served from the cache.
                if !client_gone
                    && let Some(store) = &result_store2
                    && store.caches_streaming()
                {
                    let completion = sse_to_completion(&sse_all, &client_model2);
                    if let Err(e) = store.store(&model_id2, &key2, 200, &completion) {
                        tracing::warn!("result_cache_store_fail key={}: {e}", short16(&key2));
                    }
                }
                // Finish the coalesced group: followers receive the full
                // stream (whatever was produced before the client went away
                // or the upstream ended).
                if let Some((fk, f)) = &flight {
                    let full = f.sse_bytes();
                    f.finish(SharedOutcome::Sse(full));
                    sf.forget(fk);
                }
                // tx is dropped here -> the response stream ends
            });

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

// ---------------------------------------------------------------------------
// Concurrent-request coalescing helpers (COALESCE_REQUESTS)
// ---------------------------------------------------------------------------

/// A JSON error response plus the shared outcome for the group's followers.
fn err_outcome(status: u16, msg: impl std::fmt::Display) -> (Response, SharedOutcome) {
    let msg = msg.to_string();
    (
        json_error(status, msg.clone()),
        SharedOutcome::Json(status, json!({ "error": msg })),
    )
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

/// `SKIP_SAVE_ON_SELF_RESTORE`: whether this request's post-request KV save
/// can be skipped — true only when the request *successfully restored its
/// own key*: the LCP candidate equals the request key, the outcome is
/// `Restored`, and either the `action=restore` API call actually ran and
/// loaded the file (cold — the 200 response proves the KV file's presence
/// and contents) or the acquire was the no-op "already running" warm
/// variant and the key's meta file is still on disk (a pruned or deleted
/// meta file makes the save re-write the pair — heal). The KV file then
/// already holds this key's state and `touch_restored_meta` refreshed its
/// mtime, so re-saving would only rewrite the same key with this request's
/// fresh completion (growing the file every round). This is key *equality*,
/// not `lcp_ratio == 1.0`: a ratio-1.0 *prefix* match (a multi-turn
/// extension) is not a self-restore and must save — that save is what
/// extends the cache chain. `Rejected`/`Failed` restores always save (the
/// save heals a missing/corrupt file).
fn skip_save_for_self_restore(
    enabled: bool,
    guard: &SlotGuard,
    restore_key: &Option<String>,
    key: &str,
    backend_model_id: &str,
    meta_dir: &Path,
) -> bool {
    enabled
        && guard.restored == Some(RestoreOutcome::Restored)
        && restore_key.as_deref() == Some(key)
        // A cold restore call re-verified the file (its 200 loaded it); a
        // warm no-op did not, so trust the file only while the meta is
        // still on disk (the stat runs only for warm self-restores).
        && (guard.restore_call || hashing::meta_exists(meta_dir, backend_model_id, key))
}

/// `SKIP_SAVE_SIMILARITY_TH`: whether this request's post-request KV save
/// can be skipped because its KV would add little beyond the restore
/// candidate it just restored from — true only when the threshold is
/// enabled (`> 0`), a restore candidate was picked, the restore
/// *succeeded*, and the candidate's shared block prefix covers at least
/// `th` of the request's own blocks (the block similarity,
/// `hashing::block_similarity(lcp, len(request blocks))`). The skip covers
/// the `action=save` API call and the meta write (the two are always a
/// pair — a meta without its KV file just triggers rejected restores).
/// `Rejected`/`Failed` restores always save (the save heals the chain),
/// and a request with no candidate saves (the first key of a chain must
/// always be cached). A self-restore (candidate == own key) has
/// similarity `1.0`, so it is skipped by this rule too for any
/// `0 < th < 1` (consistent with `SKIP_SAVE_ON_SELF_RESTORE`; either rule
/// may fire — they are independent OR'd conditions).
fn skip_save_on_high_similarity(
    th: f64,
    guard: &SlotGuard,
    restore_key: &Option<String>,
    restore_lcp: Option<usize>,
    blocks: &[String],
) -> bool {
    th > 0.0
        && restore_key.is_some()
        && guard.restored == Some(RestoreOutcome::Restored)
        && restore_lcp.is_some_and(|lcp| hashing::block_similarity(lcp, blocks.len()) >= th)
}

/// The `kv_save_skipped` log reason for a skipped post-request save:
/// `self_restore` for the self-restore rule, otherwise
/// `high_similarity sim=… candidate=…` with the block similarity to the
/// restore candidate (the rule that fired — `skip_self` is checked first).
fn kv_skip_reason(
    skip_self: bool,
    restore_lcp: Option<usize>,
    blocks: &[String],
    restore_key: &Option<String>,
) -> String {
    if skip_self {
        return "self_restore".to_string();
    }
    format!(
        "high_similarity sim={:.3} candidate={}",
        restore_lcp
            .map(|l| hashing::block_similarity(l, blocks.len()))
            .unwrap_or(0.0),
        restore_key.as_ref().map(|k| short16(k)).unwrap_or_default()
    )
}

/// LRU bookkeeping: a successful restore counts as a "use" of the cached
/// entry — bump its meta-file timestamp (see [`hashing::touch_meta`]).
/// Without this, a just-restored entry could be evicted by this very
/// request's post-save prune (README: pruning is by last save/restore
/// time). A meta file that a concurrent prune already removed is a no-op
/// with a warning.
///
/// The in-memory meta mirror is updated at the same events (see the
/// `meta_store` module): a successful restore bumps the entry's
/// in-memory timestamp and tags the slot with the key (the slot is
/// believed to run it now — the same belief as the slot manager's
/// `last_kv`); a failed or rejected restore cleared that `last_kv`, so
/// the slot's tag is dropped (the key's entry may survive — it can still
/// be restored onto another slot; only the *tag* is gone).
fn touch_restored_meta(
    state: &AppState,
    guard: &SlotGuard,
    restore_key: &Option<String>,
    backend_model_id: &str,
) {
    if guard.restored == Some(RestoreOutcome::Restored)
        && let Some(rk) = restore_key
    {
        hashing::touch_meta(&state.config.meta_dir, backend_model_id, rk);
        state.meta_store.touch(rk);
        state.meta_store.set_slot(guard.slot, rk);
    } else if matches!(
        guard.restored,
        Some(RestoreOutcome::Failed) | Some(RestoreOutcome::Rejected)
    ) {
        state.meta_store.clear_slot(guard.slot);
    }
}

/// Stale-meta cleanup: a *rejected* restore (HTTP 400) means the backend
/// could not load the KV file (missing, corrupt, or too big for the slot
/// context). When the file is absent from every slot-save dir this host
/// can see, the meta entry can never be restored again: remove it so the
/// next matching request stops retrying a doomed restore (each retry
/// logs an error on the backend, e.g. `llama_state_seq_load_file: failed
/// to open ...`). If any visible dir still holds the file — or no dir is
/// visible locally (remote backend) — keep the meta: the 400 may be
/// transient for that one backend ("no available space in KV cache"), and
/// meta files are not backend-specific, so in a multi-backend setup the
/// file may live in another backend's dir.
fn remove_stale_meta(
    state: &AppState,
    guard: &SlotGuard,
    restore_key: &Option<String>,
    backend_model_id: &str,
) {
    if guard.restored == Some(RestoreOutcome::Rejected)
        && let Some(rk) = restore_key
    {
        let dirs: Vec<&std::path::Path> = state
            .config
            .slot_save_dirs()
            .into_iter()
            .filter(|d| d.is_dir())
            .collect();
        if dirs.is_empty() {
            // Backend storage not visible from this host: can't verify
            // the file is gone — keep the meta (status quo).
            return;
        }
        // The meta file is found under its model-prefixed name (or the
        // legacy bare name of a pre-model-prefix write, see
        // `hashing::locate_meta`); the KV file is addressed by its
        // model-prefixed name ({lowercase(model_id)}_{key}; the model id
        // from the restore key's meta file) — or, for caches saved before
        // the prefix, by the legacy bare name.
        let meta_path = hashing::locate_meta(&state.config.meta_dir, backend_model_id, rk);
        let meta_model_id = meta_path.as_deref().and_then(|p| {
            std::fs::read_to_string(p)
                .ok()
                .and_then(|txt| serde_json::from_str::<hashing::Meta>(&txt).ok())
                .map(|m| m.model_id)
        });
        if dirs.iter().any(|d| {
            d.join(rk).is_file()
                || meta_model_id
                    .as_deref()
                    .filter(|m| !m.is_empty())
                    .is_some_and(|m| d.join(hashing::kv_basename(m, rk)).is_file())
        }) {
            // The file still exists somewhere (or the 400 was "no
            // available space"): it may still restore — keep the meta.
            return;
        }
        let Some(path) = meta_path else {
            // A concurrent prune already removed it: nothing to do.
            tracing::debug!("stale_meta_missing key={} (already pruned)", short16(rk));
            return;
        };
        match std::fs::remove_file(&path) {
            Ok(()) => {
                tracing::warn!(
                    "stale_meta_removed key={} (restore rejected; KV file missing from all slot-save dirs)",
                    short16(rk)
                );
                // Mirror the removal in the in-memory meta store.
                state.meta_store.remove(rk);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                tracing::debug!("stale_meta_missing key={} (already pruned)", short16(rk));
            }
            Err(e) => tracing::warn!("stale_meta_remove_fail key={}: {e}", short16(rk)),
        }
    }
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

/// Runs the big-request `save_after` + `write_meta` sequence.
///
/// Returns the save outcome on success (whether the backend accepted the
/// save, plus the total duration of the `action=save` API calls), or a 500
/// response (plus its shared coalescing outcome) when either step fails
/// (mirrors the Python `try / except` around `sm.save_after` +
/// `hs.write_meta`, which bubbles up to the outer 500 handler).
async fn save_big(
    state: &AppState,
    g: GSlot,
    key: &str,
    prefix: &str,
    blocks: &[String],
    backend_model_id: &str,
    kv_model: &str,
) -> Result<SaveOutcome, Box<(Response, SharedOutcome)>> {
    let out = state.sm.save_after(g, key, kv_model).await.map_err(|e| {
        if matches!(e, BackendError::Other(_)) {
            tracing::warn!("save_error g={g} key={}: {e}", short16(key));
            state.sm.report_failure(g);
        }
        state.sm.mark_used(g);
        let msg = e.to_string();
        Box::new((
            json_error(500, msg.clone()),
            SharedOutcome::Json(500, json!({ "error": msg })),
        ))
    })?;
    // Save stage: the meta file is written atomically, then the SAME
    // value is mirrored in the in-memory meta store (write-through —
    // the store never holds an entry the disk does not have) and the
    // slot is tagged with the key (the slot now runs exactly this KV).
    let meta = hashing::meta_for(
        key,
        prefix,
        blocks,
        state.config.words_per_block,
        backend_model_id,
    );
    hashing::write_meta_meta(&state.config.meta_dir, &meta).map_err(|e| {
        let msg = e.to_string();
        Box::new((
            json_error(500, msg.clone()),
            SharedOutcome::Json(500, json!({ "error": msg })),
        ))
    })?;
    state.meta_store.insert(meta);
    state.meta_store.set_slot(g, key);
    prune_cache(&state.config, &state.meta_store);
    tracing::info!(
        "kv_saved g={g} key={} ok={} save_ms={:.1}",
        short16(key),
        out.ok,
        out.call_ms
    );
    Ok(out)
}

/// Bounded LRU cache pruning (deviation from Python, which never prunes).
///
/// After a successful save: if `META_DIR` holds more than `meta_max` meta
/// files, the oldest ones are removed — together with the KV files that
/// bear the model-prefixed name `{lowercase(model_id)}_{key}` (the model
/// id from the pruned meta file) in the configured `--slot-save-path`
/// directories (per-backend `slot_save_path` entries, or `SLOT_SAVE_PATH`
/// for the single-backend fallback). A missing prefixed file falls back
/// to removing the legacy bare `{key}` file (caches saved before the
/// model prefix self-heal). Pruning only ever deletes files, and a later
/// restore of a pruned key simply fails and falls back to a full prefill.
fn prune_cache(config: &Config, store: &MetaStore) {
    if config.meta_max == 0 {
        return;
    }
    let pruned = hashing::prune_meta(&config.meta_dir, config.meta_max);
    if pruned.is_empty() {
        return;
    }
    let dirs = config.slot_save_dirs();
    for (key, model_id) in &pruned {
        hashing::remove_kv_files(&dirs, key, model_id);
        // Mirror the meta-file removal in the in-memory store (drops the
        // entry and any slot tag pointing at the pruned key).
        store.remove(key);
    }
}

/// Startup scan of `META_DIR` (see [`hashing::clean_corrupt_meta`]): the
/// corrupt `.meta.json` files are always removed; their orphan KV files
/// are removed as well only when `STARTUP_CLEANUP_KV` is enabled — with a
/// corrupt meta the `model_id` is unrecoverable, so the KV names are
/// matched by key suffix (see [`remove_orphan_kv`]). Called once at
/// startup, before the listener binds (no concurrent proxy writers yet),
/// and from the e2e tests. Returns the number of corrupt meta files and
/// KV files removed.
pub fn startup_meta_cleanup(config: &Config) -> (usize, usize) {
    let keys = hashing::clean_corrupt_meta(&config.meta_dir);
    if keys.is_empty() {
        return (0, 0);
    }
    let kv_removed = if config.startup_cleanup_kv {
        remove_orphan_kv(&config.slot_save_dirs(), &keys)
    } else {
        0
    };
    if config.startup_cleanup_kv {
        tracing::info!(
            "startup_meta_cleanup removed_corrupt={} kv_removed={kv_removed}",
            keys.len()
        );
    } else {
        tracing::info!(
            "startup_meta_cleanup removed_corrupt={} (orphan KV files left \
             in place; set STARTUP_CLEANUP_KV=true to remove them)",
            keys.len()
        );
    }
    (keys.len(), kv_removed)
}

/// Remove the orphan KV files of `keys` in `dirs`: the legacy bare
/// `{dir}/{key}` file plus any file whose name ends in `_{key}` (the
/// model-prefixed `{lowercase(model_id)}_{key}` form — when the meta file
/// is corrupt the model id is unrecoverable, so the key suffix is matched;
/// cache keys are 64-hex sha256, so a suffix match can only ever hit the
/// key's own files). A missing dir or file is normal (the KV file may live
/// in only some of the slot-save dirs, or in none when no dir is
/// configured). Returns the number of files removed.
pub fn remove_orphan_kv(dirs: &[&Path], keys: &[String]) -> usize {
    let mut removed = 0usize;
    for key in keys {
        for dir in dirs {
            // The legacy bare name (caches saved before the model prefix).
            if std::fs::remove_file(dir.join(key)).is_ok() {
                removed += 1;
            }
            // The model-prefixed form, matched by key suffix.
            let suffix = format!("_{key}");
            let rd = match std::fs::read_dir(dir) {
                Ok(rd) => rd,
                Err(e) => {
                    tracing::debug!(
                        "remove_orphan_kv read_dir failed dir={}: {e}",
                        dir.display()
                    );
                    continue;
                }
            };
            for entry in rd.flatten() {
                if entry.file_name().to_string_lossy().ends_with(&suffix)
                    && std::fs::remove_file(entry.path()).is_ok()
                {
                    removed += 1;
                }
            }
        }
    }
    removed
}

fn json_error(status: u16, msg: impl Into<String>) -> Response {
    let status = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    (status, axum::Json(json!({ "error": msg.into() }))).into_response()
}

fn short16(s: &str) -> String {
    s.chars().take(16).collect()
}

/// Render the leader's result for a non-streaming follower.
fn render_follower_json(outcome: &SharedOutcome, client_model: &str) -> Response {
    match outcome {
        SharedOutcome::Json(status, value) => {
            let mut v = value.clone();
            if *status == 200 {
                // Echo the model name the follower asked for.
                if let Some(o) = v.as_object_mut() {
                    o.insert("model".into(), json!(client_model));
                }
            }
            (
                StatusCode::from_u16(*status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                axum::Json(v),
            )
                .into_response()
        }
        SharedOutcome::Sse(bytes) => {
            // Unreachable in practice (the stream flag is part of the group
            // key): assemble a completion from the stream defensively.
            (
                StatusCode::OK,
                axum::Json(sse_to_completion(bytes, client_model)),
            )
                .into_response()
        }
        SharedOutcome::Raw(status, _mime, bytes) => raw_response(*status, bytes),
    }
}

/// Render the leader's terminal result for a streaming follower (the leader
/// finished, or failed, before this follower started tailing).
fn render_stream_follower_terminal(outcome: &SharedOutcome, client_model: &str) -> Response {
    match outcome {
        // The leader already finished: replay the recorded stream.
        SharedOutcome::Sse(bytes) => sse_response_bytes(bytes),
        SharedOutcome::Json(status, value) => {
            if *status == 200 {
                // Defensive: a stream group normally ends with `Sse`.
                sse_response_bytes(&sse_from_completion(value, client_model))
            } else {
                // The leader failed before streaming: mirror the error.
                (
                    StatusCode::from_u16(*status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                    axum::Json(value.clone()),
                )
                    .into_response()
            }
        }
        SharedOutcome::Raw(status, _mime, bytes) => raw_response(*status, bytes),
    }
}

fn raw_response(status: u16, bytes: &[u8]) -> Response {
    let mut resp = Response::new(Body::from(bytes.to_vec()));
    *resp.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    resp
}

/// SSE response for a follower's live tail channel.
fn sse_response_simple(rx: mpsc::Receiver<Result<Bytes, std::io::Error>>) -> Response {
    let headers = [
        (header::CONTENT_TYPE, "text/event-stream"),
        (header::CACHE_CONTROL, "no-cache"),
        (header::CONNECTION, "keep-alive"),
    ];
    let stream = futures::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    (headers, Body::from_stream(stream)).into_response()
}

/// SSE response replaying already-recorded stream bytes.
fn sse_response_bytes(bytes: &[u8]) -> Response {
    let headers = [
        (header::CONTENT_TYPE, "text/event-stream"),
        (header::CACHE_CONTROL, "no-cache"),
        (header::CONNECTION, "keep-alive"),
    ];
    let b = Bytes::copy_from_slice(bytes);
    let stream = futures::stream::once(async move { Ok::<Bytes, std::io::Error>(b) });
    (headers, Body::from_stream(stream)).into_response()
}

/// Assemble a non-streaming completion object from raw SSE bytes (defensive
/// path: only used if a non-streaming follower ever sees a stream outcome).
fn sse_to_completion(bytes: &[u8], client_model: &str) -> Value {
    let mut content = String::new();
    let mut meta: Option<(String, u64)> = None;
    let mut finish: Option<String> = None;
    let mut usage: Option<Value> = None;
    for line in String::from_utf8_lossy(bytes).lines() {
        let data = match line.trim().strip_prefix("data:") {
            Some(d) => d.trim(),
            None => continue,
        };
        if data == "[DONE]" {
            continue;
        }
        let Ok(v) = serde_json::from_str::<Value>(data) else {
            continue;
        };
        if meta.is_none()
            && let (Some(id), Some(created)) = (
                v.get("id").and_then(Value::as_str),
                v.get("created").and_then(Value::as_u64),
            )
        {
            meta = Some((id.to_string(), created));
        }
        if let Some(choice) = v
            .get("choices")
            .and_then(Value::as_array)
            .and_then(|a| a.first())
        {
            if let Some(delta) = choice
                .get("delta")
                .and_then(|d| d.get("content"))
                .and_then(Value::as_str)
            {
                content.push_str(delta);
            }
            if let Some(fr) = choice.get("finish_reason").and_then(Value::as_str) {
                finish = Some(fr.to_string());
            }
        }
        if let Some(u) = v.get("usage")
            && !u.is_null()
        {
            usage = Some(u.clone());
        }
    }
    let (id, created) = meta.unwrap_or_else(|| ("chatcmpl-coalesced".to_string(), 0));
    json!({
        "id": id,
        "object": "chat.completion",
        "created": created,
        "model": client_model,
        "choices": [{
            "index": 0,
            "message": { "role": "assistant", "content": content },
            "finish_reason": finish.unwrap_or_else(|| "stop".to_string()),
        }],
        "usage": usage.unwrap_or_else(|| json!({
            "prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0
        })),
    })
}

/// Synthesize a minimal SSE stream (one chunk + `[DONE]`) from a
/// non-streaming completion (defensive path).
fn sse_from_completion(value: &Value, client_model: &str) -> Vec<u8> {
    let content = value
        .pointer("/choices/0/message/content")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let finish = value
        .pointer("/choices/0/finish_reason")
        .and_then(Value::as_str)
        .unwrap_or("stop");
    let id = value
        .get("id")
        .cloned()
        .unwrap_or_else(|| json!("chatcmpl-coalesced"));
    let created = value.get("created").cloned().unwrap_or_else(|| json!(0));
    let usage = value.get("usage").cloned().unwrap_or(Value::Null);
    let chunk = json!({
        "id": id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": client_model,
        "choices": [{
            "index": 0,
            "delta": { "role": "assistant", "content": content },
            "finish_reason": finish,
        }],
        "usage": usage,
    });
    format!("data: {chunk}\n\ndata: [DONE]\n\n").into_bytes()
}
