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
//!
//! ## Module layout
//!
//! - [`chat`] — the OpenAI API handlers (`/v1/models`,
//!   `/v1/chat/completions`): request parsing, model routing, cache-key
//!   computation, the prefilter short-circuit and the coalescing
//!   leader/follower orchestration.
//! - [`pipeline`] — the per-request backend pipeline (restore lookup ->
//!   slot acquire -> backend call -> save/meta -> release) with the
//!   failover retry and the PD-disaggregation handoff.
//! - [`kv`] — the KV-cache side effects: the big-request save + meta
//!   write, the save-skip rules, the restore LRU touch / stale-meta
//!   cleanup, the LRU prune and the startup meta cleanup.
//! - [`logging`] — the request-log pipeline view (`PipelineLog`), the
//!   performance cells, the pending-request record and the identity /
//!   request-log middlewares.
//! - [`controls`] — the operator control endpoints
//!   (`/_control/backends/...`, `/_control/meta/...`,
//!   `/_control/identity/...`).
//! - [`dashboard`] — the dashboard page/stats routes and the live
//!   proxy-status capture.
//! - [`stream`] — the background stream-reader task (SSE pump, KV save
//!   stage, result-cache store, coalesced-group finish).
//! - [`sse`] — the SSE response builders and the completion <-> SSE
//!   conversions.
//! - [`respond`] — the shared response helpers (JSON error, raw bytes,
//!   short key rendering).

mod chat;
mod controls;
mod dashboard;
mod kv;
mod logging;
mod pipeline;
mod respond;
mod sse;
mod stream;

pub use kv::{remove_orphan_kv, startup_meta_cleanup};

use chat::{chat, models};
use controls::{
    control_drain, control_identity_add, control_identity_list, control_identity_reload,
    control_identity_remove, control_meta_pin, control_meta_unpin, control_resume,
};
use dashboard::{dashboard_page, dashboard_stats};
use logging::{identity_middleware, request_log_middleware};

use crate::coalesce::SingleFlight;
use crate::config::Config;
use crate::identity::IdentityRegistry;
use crate::meta_store::MetaStore;
use crate::slot_manager::SlotManager;
use axum::Router;
use axum::routing::{get, post};
use lpcache_plugins::{
    Accounting, Dashboard, LlamaBackend, PayloadLogger, Prefilter, RequestLogger, ResultStore,
};
use std::sync::Arc;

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
