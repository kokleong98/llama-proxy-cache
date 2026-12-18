//! Adapter API: the traits every lpcache plugin implements.
//!
//! Eight adapter kinds exist:
//!
//! - [`Prefilter`] — request prefilter, consulted **before** any slot
//!   acquisition, KV-cache restore/save, or backend dispatch. Built-ins:
//!   `keyword`, `qwen_guard`, `chain`, `result_cache` (see the `builtin`
//!   module).
//! - [`ResultStore`] — stores fresh non-streaming backend results (the
//!   `result_cache` plugin's backing cache implements it; the proxy stores
//!   a result after every successful non-streaming backend call).
//! - [`PostCleanup`] — post-serve cleanup for a cache hit (the
//!   `result_cache` plugin can run one after a cached result is read).
//! - [`LlamaBackend`] — one llama.cpp backend (chat stream/JSON, slot
//!   save/restore, model id); the built-in `llama` plugin provides the
//!   reqwest-based [`crate::LlamaClient`].
//! - [`RequestLogger`] — one W3C Extended Log Format (XLF) record per
//!   finished request; the built-in `request_log` plugin writes the
//!   records to a (size-rotated) log file.
//! - [`PayloadLogger`] — dumps each chat request's raw payload and its
//!   request headers to a backing store; the built-in `payload_log`
//!   plugin writes one payload file plus a paired headers file per
//!   request to its configured directory.
//! - [`Accounting`] — usage accounting handed to an out-of-process
//!   consumer without blocking the request path; the built-in `accounting`
//!   plugin appends one compact JSONL record per finished request to a
//!   daily spool file through a bounded non-blocking hand-off (drained by
//!   a dedicated writer thread), consumed by the separate
//!   `lpcache-accountant` process.
//! - [`Dashboard`] — the real-time statistics web dashboard; the proxy
//!   feeds it one [`RequestLogRecord`] per finished request and hands it
//!   a live [`ProxyStatus`] snapshot on every stats poll, and serves its
//!   HTML page + JSON stats endpoint on the paths it declares. The
//!   built-in `dashboard` plugin provides it.
//!
//! All traits are object-safe and used behind `Arc<dyn …>` in the proxy's
//! `AppState`.

use async_trait::async_trait;
use bytes::Bytes;
use futures::Stream;
use serde::Serialize;
use serde_json::Value;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;

// ---------------------------------------------------------------------------
// Prefilter
// ---------------------------------------------------------------------------

/// Snapshot of everything the proxy knows about a request at prefilter
/// time: after body parsing and cache-key computation, before slot
/// acquisition or backend dispatch.
#[derive(Debug, Clone)]
pub struct PrefilterRequest {
    /// The full parsed request body (a JSON object).
    pub body: Value,
    /// The `messages` array (`[]` when the body has none).
    pub messages: Value,
    /// The model the client asked for (the proxy model id when absent).
    pub model: String,
    /// The backend model id used in the cache key.
    pub backend_model_id: String,
    /// `true` when the client asked for a streamed response.
    pub stream: bool,
    /// The request's KV cache key (sha256 hex).
    pub key: String,
    /// Total word count of the concatenated message contents.
    pub n_words: usize,
    /// `true` when `n_words > BIG_THRESHOLD_WORDS` (cache-eligible).
    pub is_big: bool,
    /// The request's HTTP headers as `(lowercased name, value)` pairs
    /// (empty when the proxy has none to share). Names are lowercased so
    /// lookups are plain case-sensitive string compares.
    pub headers: Vec<(String, String)>,
}

/// Outcome of a prefilter check.
#[derive(Debug, Clone, PartialEq)]
pub enum PrefilterDecision {
    /// Forward the request to the normal pipeline.
    Accept,
    /// Reject the request: the client receives a JSON error with this
    /// status and message. The request never reaches the llama-server
    /// backend — no slot is acquired, no cache is restored or saved, no
    /// meta file is written, and (because the check runs before
    /// coalescing) the request never leads or joins a coalesced group.
    Reject { status: u16, message: String },
    /// Serve the client with a previously cached backend result (a full
    /// JSON response with its original status code) — same short-circuit
    /// semantics as [`PrefilterDecision::Reject`], but with a successful
    /// payload instead of an error.
    Serve { status: u16, body: Value },
}

/// A prefilter adapter: an optional short-circuit consulted before any
/// slot/backend work (see the module docs).
///
/// Implementations must be `Send + Sync` — they are shared across all
/// requests behind an `Arc` (see `AppState::prefilter` in the `lpcache`
/// crate).
///
/// ```ignore
/// #[async_trait::async_trait]
/// impl Prefilter for MyFilter {
///     fn name(&self) -> &str { "my_filter" }
///     async fn check(&self, req: &PrefilterRequest) -> PrefilterDecision {
///         if req.n_words > 1000 {
///             return PrefilterDecision::Reject {
///                 status: 413,
///                 message: "prompt too long".to_string(),
///             };
///         }
///         PrefilterDecision::Accept
///     }
/// }
/// ```
#[async_trait]
pub trait Prefilter: Send + Sync {
    /// Short identifier used in log lines (`prefilter_reject filter=…`).
    fn name(&self) -> &str;

    /// Inspect the request and decide: accept (normal pipeline), reject
    /// (immediate JSON error) or serve (immediate cached result).
    async fn check(&self, req: &PrefilterRequest) -> PrefilterDecision;

    /// When this adapter (or a member of it, for chains) is backed by a
    /// result store, the store the proxy should use to persist fresh
    /// non-streaming backend results — `None` for adapters that don't
    /// store results (the default).
    fn result_store(&self) -> Option<Arc<dyn ResultStore>> {
        None
    }
}

// ---------------------------------------------------------------------------
// Result store / post-serve cleanup
// ---------------------------------------------------------------------------

/// Storage of fresh non-streaming backend results, keyed by the request's
/// KV cache key (sha256 hex).
///
/// The proxy calls [`ResultStore::prepare`] once after the plugins are
/// loaded and [`ResultStore::store`] after every successful non-streaming
/// backend call; a prefilter plugin backed by the same store (see
/// [`Prefilter::result_store`]) answers fresh same-key requests from it
/// before any slot/backend work.
pub trait ResultStore: Send + Sync {
    /// Prepare the store for use (e.g. create its backing directory) so a
    /// store failure is visible at startup instead of on the first write.
    /// The proxy calls this once after loading the plugins; a failure is
    /// logged and does not prevent startup. The default is a no-op for
    /// stores that need no preparation.
    fn prepare(&self) -> Result<(), String> {
        Ok(())
    }

    /// Store (or refresh) the result for `model_id` + `key`. `model_id` is
    /// the backend model id used in the cache key (the proxy passes the
    /// same value it hashed into `key`); stores that keep files on disk use
    /// it for the entry filename following the KV cache file naming
    /// convention (`{lowercase(model_id)}_{key}`). Failures are logged by
    /// the proxy; they never affect the in-flight response.
    fn store(&self, model_id: &str, key: &str, status: u16, body: &Value) -> Result<(), String>;

    /// Whether this store should also accept results produced by *streaming*
    /// backend calls. When `true`, the proxy aggregates a completed SSE
    /// stream into a non-streaming completion (see the `lpcache` app) and
    /// stores it here, so a later same-key request — streaming or not — can
    /// be served from the cache. The default is `false`: only non-streaming
    /// backend results are stored.
    fn caches_streaming(&self) -> bool {
        false
    }
}

/// Post-serve cleanup adapter: invoked after the proxy has read a cached
/// result to answer a request (the entry bytes are already in memory, so
/// cleanup may safely remove the file before the response reaches the
/// client). Implementations must be `Send + Sync` — they are shared across
/// all requests behind an `Arc`.
#[async_trait]
pub trait PostCleanup: Send + Sync {
    /// Short identifier used in log lines.
    fn name(&self) -> &str;

    /// Run after a cached result for `key` was served from `path`.
    /// Failures are logged by the adapter; they never affect the response.
    async fn cleanup(&self, key: &str, path: &Path);
}

// ---------------------------------------------------------------------------
// Llama backend
// ---------------------------------------------------------------------------

/// Errors from backend HTTP calls.
#[derive(Debug)]
pub enum BackendError {
    /// Non-2xx status from the backend (body captured for diagnostics).
    HttpStatus { status: u16, body: String },
    /// Network / request-level error.
    Other(String),
}

impl std::fmt::Display for BackendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BackendError::HttpStatus { status, body } => {
                let body: String = body.chars().take(512).collect();
                write!(f, "provider returned HTTP {status}: {body}")
            }
            BackendError::Other(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for BackendError {}

/// Outcome of a restore attempt.
///
/// Python only distinguished "failed"; the `Rejected` (HTTP 400) case is
/// split out so the proxy can tell a *useless KV file* (missing, corrupt,
/// or too big for the slot's context) from a *transient* failure and clean
/// up the stale meta entry (see `lpcache::app::remove_stale_meta`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreOutcome {
    /// The backend loaded the KV file into the slot (HTTP 200).
    Restored,
    /// The backend rejected the file (HTTP 400): it could not be loaded
    /// on that backend (missing, corrupt, or no available space in the
    /// slot's KV cache).
    Rejected,
    /// Any other failure (non-2xx other than 400, or network error) —
    /// treat as transient.
    Failed,
}

/// Outcome of a non-streaming chat call.
#[derive(Debug)]
pub enum JsonChat {
    /// 200 + JSON object — normal response.
    Object(Value),
    /// 200 + valid JSON but not an object (array/scalar) -> proxy 502.
    NonObject,
    /// 200 but the body is not usable JSON -> proxy 200 with an error payload.
    NonJson { message: &'static str, raw: String },
}

/// A streaming chat response (raw SSE bytes).
pub struct StreamChat {
    pub status: u16,
    pub stream: Pin<Box<dyn Stream<Item = Result<Bytes, String>> + Send>>,
}

/// Abstraction over a llama.cpp backend (implemented by the built-in
/// `llama` plugin — `LlamaClient`).
#[async_trait]
pub trait LlamaBackend: Send + Sync {
    /// `Ok(false)` on HTTP 500 (some builds fail that way), `Err` on other
    /// non-2xx / network errors — mirrors `raise_for_status` after the 500 check.
    async fn save_slot(&self, slot_id: usize, basename: &str) -> Result<bool, BackendError>;
    /// Restore a saved KV file into the slot.
    ///
    /// `Rejected` on HTTP 400 (the backend could not load the file),
    /// `Failed` on any other non-2xx or network error.
    ///
    /// Deliberate deviation: Python's `restore_slot` propagates network
    /// errors, which in `app.py` becomes an unhandled 500 that also leaks
    /// the slot lock (the slot is never released). Here we log and return
    /// a non-`Restored` outcome so the chat proceeds without the restore.
    async fn restore_slot(&self, slot_id: usize, basename: &str) -> RestoreOutcome;
    /// Model id reported by the backend; `"unknown"` on failure.
    async fn get_model_id(&self) -> String;
    async fn chat_stream(
        &self,
        body: &Value,
        slot_id: Option<usize>,
    ) -> Result<StreamChat, BackendError>;
    async fn chat_json(
        &self,
        body: &Value,
        slot_id: Option<usize>,
    ) -> Result<JsonChat, BackendError>;

    /// PD prefill task (strategy A): a bounded `chat` call on `slot_id` that
    /// computes the prompt KV, discarding the generated tokens. The
    /// `max_tokens` bound (`PD_PREFILL_MAX_TOKENS`) is already applied to
    /// `body` by the caller. This is the clean seam where a future native
    /// prefill endpoint (strategy B) can be swapped in without touching the
    /// pipeline; the default is a strategy-(A) bounded `chat`.
    ///
    /// `Ok(())` = the bounded chat completed (the prompt KV is now resident
    /// in `slot_id`, ready to be saved); `Err` = the chat itself failed
    /// (transport / non-2xx), which the pipeline treats as a KV-transfer
    /// failure and falls back to the fused path.
    async fn prefill_slot(&self, slot_id: usize, body: &Value) -> Result<(), BackendError> {
        self.chat_json(body, Some(slot_id)).await.map(|_| ())
    }
}

// ---------------------------------------------------------------------------
// RequestLogger
// ---------------------------------------------------------------------------

/// Format a unix timestamp as the request log's W3C-XLF datetime
/// (`%Y-%m-%dT%H:%M:%S.%fZ` — UTC, millisecond precision; the `#Date-format`
/// declared by the built-in `request_log` plugin).
pub fn format_utc(secs: u64, nanos: u32) -> String {
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let (hour, minute, second) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    // Civil-from-days (Howard Hinnant's algorithm): days since 1970-01-01.
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let day = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let month = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    let year = if month <= 2 { y + 1 } else { y };
    let millis = nanos / 1_000_000;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

/// One finished HTTP request, rendered as a single W3C Extended Log Format
/// (XLF) line by a [`RequestLogger`].
///
/// The W3C-style fields (`datetime`, `cs-method`, ...) describe the HTTP
/// transaction; the `lpcache-*` fields carry the KV-cache pipeline's view
/// of the request (filled in as far as the request got). `None` values
/// render as `-` ("not available") in the log file.
#[derive(Debug, Clone, Default)]
pub struct RequestLogRecord {
    // W3C XLF standard fields.
    /// `datetime`: request completion timestamp (UTC,
    /// `%Y-%m-%dT%H:%M:%S.%fZ`; see [`format_utc`]).
    pub datetime: Option<String>,
    /// `cs-method`: the HTTP method (`POST`, `GET`, ...).
    pub method: Option<String>,
    /// `cs-uri`: the request target (path + query string).
    pub uri: Option<String>,
    /// `c-ip`: the client address.
    pub client_ip: Option<String>,
    /// `cs(User-Agent)`: the `User-Agent` request header.
    pub user_agent: Option<String>,
    /// Caller identity tenant id (present when the proxy authenticates
    /// callers against pre-hashed API keys — `--identity-file`; missing
    /// otherwise).
    pub tenant: Option<String>,
    /// `cs-bytes`: the request body size in bytes (Content-Length; `-`
    /// when the client did not announce one).
    pub request_bytes: Option<u64>,
    /// `cs-time`: request duration in seconds, until the response body is
    /// complete (or the client went away early).
    pub duration_secs: Option<f64>,
    /// `sc-status`: the response status code.
    pub status: Option<u16>,
    /// `sc-bytes`: the response body size in bytes (the bytes actually
    /// handed to the client).
    pub response_bytes: Option<u64>,
    // lpcache pipeline fields.
    /// `lpcache-model`: the model the client asked for (the proxy model id
    /// when the body has none).
    pub model: Option<String>,
    /// `lpcache-stream`: `true`/`false` once the request body was parsed.
    pub stream: Option<bool>,
    /// `lpcache-key`: the request's KV cache key (first 16 hex chars).
    pub key: Option<String>,
    /// `lpcache-key-full`: the request's KV cache key in full (the 64-hex
    /// sha256 — the full form of `lpcache-key`, which is its first 16 hex
    /// chars; present whenever `lpcache-key` is present). The dashboard's
    /// KV Cache tab carries it on each row so its pin control can POST the
    /// key to the proxy's `/_control/meta/pin|unpin` operator endpoints.
    pub key_full: Option<String>,
    /// `lpcache-n-words`: word count of the concatenated message contents.
    pub n_words: Option<usize>,
    /// `lpcache-is-big`: `true` when the request is cache-eligible
    /// (more than `BIG_THRESHOLD_WORDS` words).
    pub is_big: Option<bool>,
    /// `lpcache-backend`: the backend index the request ran on.
    pub backend: Option<usize>,
    /// `lpcache-slot`: the slot id the request ran on.
    pub slot: Option<usize>,
    /// `lpcache-restored`: `true`/`false` when a KV cache restore was
    /// attempted (missing = no restore attempted, e.g. small requests).
    pub restored: Option<bool>,
    /// `lpcache-restore-call`: how the restore decision turned out —
    /// `ok` (the backend's `action=restore` call loaded the KV),
    /// `skipped` (no backend call: the slot was already running the
    /// requested KV), `rejected` (the backend refused the call),
    /// `failed` (transient backend error). Missing = not attempted.
    pub restore_call: Option<&'static str>,
    /// `lpcache-restore-ms`: the total duration in ms of the backend's
    /// `action=restore` API call — present only when that call was
    /// actually made (missing when no restore was attempted and when the
    /// slot was already running the requested KV, the `skipped` case).
    pub restore_ms: Option<f64>,
    /// `lpcache-save-ms`: the total duration in ms of the backend's
    /// `action=save` API calls for this request (initial attempt +
    /// retries) — present when a KV cache save completed (a big request
    /// on a `kv_cache`-enabled backend; timed even when the backend
    /// rejected the save with a 500), missing when no save was attempted
    /// (small request, `kv_cache` disabled, prefilter hit, coalesced
    /// follower), when the save was skipped after a successful
    /// self-restore (`SKIP_SAVE_ON_SELF_RESTORE`), or when every save
    /// attempt errored.
    pub save_ms: Option<f64>,
    /// `lpcache-restore-candidate`: the first 16 hex chars of the key the
    /// LCP scan picked as the best restore candidate. Equals `lpcache-key`
    /// when the request repeats a previously cached prefix exactly;
    /// differs when the closest cached prefix belongs to another key (a
    /// closest-prefix match). Missing = no candidate cleared the LCP
    /// threshold, a small request, or no KV-enabled backend.
    pub restore_candidate: Option<String>,
    /// `lpcache-lcp-ratio`: the longest-common-prefix ratio (0..=1) of that
    /// candidate against the request's block hashes — the selection ratio
    /// (`lcp / min(len(request blocks), len(candidate blocks))`); it is
    /// `1.0` for any prefix extension (present exactly when
    /// `restore_candidate` is).
    pub lcp_ratio: Option<f64>,
    /// `lpcache-save-sim`: the save-skip-rule similarity (0..=1) of the
    /// best restore candidate against the request — the shared block
    /// prefix's share of the REQUEST's own blocks (`lcp / len(request
    /// blocks)`), the metric `SKIP_SAVE_SIMILARITY_TH` compares against
    /// (present exactly when `restore_candidate` is). Unlike `lcp_ratio`,
    /// it is `1.0` only when the candidate covers the whole request —
    /// a prefix *extension* scores below `1.0`.
    pub save_sim: Option<f64>,
    /// `lpcache-cache-hit`: `true` when a prefilter served the request
    /// (e.g. the result cache) without a backend call; `false` when a
    /// prefilter ran and let the request through (missing = no prefilter).
    pub cache_hit: Option<bool>,
    /// `lpcache-coalesced`: `leader`/`follower` when concurrent-request
    /// coalescing is enabled (missing = the request ran on its own).
    pub coalesced: Option<&'static str>,
    /// `lpcache-reason`: a short pipeline outcome for non-successful
    /// requests (`slot_timeout`, `backend_unreachable`, `provider_http_*`,
    /// `save_failed`, ...; missing = the request completed normally).
    pub reason: Option<String>,
    /// `lpcache-prefill-slot`: the slot that ran the PD prefill task (missing
    /// when the request was not served by PD disaggregation — for a fused or
    /// `sticky` request the prefill ran on the decode slot, `lpcache-slot`).
    pub prefill_slot: Option<usize>,
    /// `lpcache-pd-mode`: how a big request was served — `pd` (prefill and
    /// decode on separate slots), `sticky` (served in place by a
    /// `role=both`/kv slot), or `fallback` (PD was requested but fell back to
    /// the fused path). Missing for small requests and when PD is disabled.
    pub pd_mode: Option<&'static str>,
    /// `lpcache-kv-transfer-ms`: the duration in ms of the PD prefill's KV
    /// save — the handoff of the prefill's KV cache that the decode slot
    /// restores (missing when the request was not served by PD).
    pub kv_transfer_ms: Option<f64>,
    // lpcache performance fields (backend-reported token counts and
    // timings; missing when the backend did not report them — failure
    // paths, or backends that predate the `timings` object).
    /// `lpcache-prompt-tokens`: the prompt token count
    /// (`usage.prompt_tokens`).
    pub prompt_tokens: Option<u64>,
    /// `lpcache-completion-tokens`: the generated token count
    /// (`usage.completion_tokens`).
    pub completion_tokens: Option<u64>,
    /// `lpcache-cached-tokens`: prompt tokens served from the backend's KV
    /// cache (`usage.prompt_tokens_details.cached_tokens`, or
    /// `timings.cache_n`) — the visible effect of a KV restore.
    pub cached_tokens: Option<u64>,
    /// `lpcache-prefill-ms`: backend prompt-processing time in
    /// milliseconds (`timings.prompt_ms`).
    pub prefill_ms: Option<f64>,
    /// `lpcache-gen-ms`: backend generation time in milliseconds
    /// (`timings.predicted_ms`).
    pub gen_ms: Option<f64>,
    /// `lpcache-prefill-tps`: backend prompt tokens per second
    /// (`timings.prompt_per_second`).
    pub prefill_tps: Option<f64>,
    /// `lpcache-gen-tps`: backend generation tokens per second
    /// (`timings.predicted_per_second`).
    pub gen_tps: Option<f64>,
    /// `lpcache-ttft-ms`: proxy-side time to first token in milliseconds —
    /// from the start of stream processing until the first SSE chunk
    /// received from the backend (streaming requests only).
    pub ttft_ms: Option<f64>,
    // lpcache resource fields (the proxy process's own CPU and disk-I/O
    // consumption during the request plus its resident memory: the
    // counters are process-wide, sampled at request start and when the
    // response body completes (with concurrent requests the per-request
    // values are approximate); the memory gauges are point-in-time
    // values at completion; missing when the platform cannot sample
    // them — renders as `-`).
    /// `lpcache-cpu-ms`: CPU time (user + system) consumed by the proxy
    /// process during the request, in milliseconds (the llama.cpp
    /// backend is a separate process and never counts toward this).
    pub cpu_ms: Option<f64>,
    /// `lpcache-disk-read-bytes`: storage bytes read by the proxy
    /// process during the request (actual disk transfers; Windows
    /// reports page-cache-inclusive transfer counts instead — see the
    /// `lpcache` crate's `procsample` module).
    pub disk_read_bytes: Option<u64>,
    /// `lpcache-disk-write-bytes`: storage bytes written by the proxy
    /// process during the request (same platform caveats as
    /// `disk_read_bytes`).
    pub disk_write_bytes: Option<u64>,
    /// `lpcache-ram-bytes`: the proxy process's resident memory (bytes)
    /// when the request completed — Linux `VmRSS`, macOS physical
    /// footprint, Windows working set (see the `lpcache` crate's
    /// `procsample` module). A point-in-time value, not a per-request
    /// delta.
    pub ram_bytes: Option<u64>,
    /// `lpcache-peak-ram-bytes`: the proxy process's peak resident
    /// memory (bytes, high-water mark since process start) when the
    /// request completed (point-in-time value; same platform caveats
    /// as `ram_bytes`).
    pub peak_ram_bytes: Option<u64>,
}

/// A request-log adapter: receives one [`RequestLogRecord`] per finished
/// request and renders it — the built-in `request_log` plugin writes one
/// XLF line per record to a file, rotating it when it reaches a max size
/// (see the `builtin` module).
///
/// Implementations must be `Send + Sync` — they are shared across all
/// requests behind an `Arc` (see `AppState::request_log` in the `lpcache`
/// crate). Failures are logged by the proxy and swallowed: request logging
/// never breaks request serving.
pub trait RequestLogger: Send + Sync {
    /// The plugin name (for diagnostics).
    fn name(&self) -> &str;

    /// Prepare the backing store (create the parent dir, open the current
    /// file, write the XLF header for a new file). Called once at startup;
    /// [`Self::log`] also works when `prepare` was never called (the file
    /// is opened lazily).
    fn prepare(&self) -> Result<(), String>;

    /// Record one finished request.
    fn log(&self, record: &RequestLogRecord) -> Result<(), String>;
}

/// A request-payload-logging adapter: receives one raw request payload and
/// the request's HTTP headers per chat request and persists them (the
/// built-in `payload_log` plugin writes each payload to a unique file in
/// its configured directory, paired with a `.headers` file holding the
/// request's HTTP headers).
///
/// Unlike [`RequestLogger`] (which records one summary record per
/// *finished* request), a payload logger sees the payload as it arrives —
/// before parsing, prefiltering, or any slot/backend work — so rejected
/// and malformed requests are captured as well.
///
/// Implementations must be `Send + Sync` — they are shared across all
/// requests behind an `Arc` (see `AppState::payload_log` in the `lpcache`
/// crate). Failures are logged by the proxy and swallowed: payload logging
/// never breaks request serving.
pub trait PayloadLogger: Send + Sync {
    /// The plugin name (for diagnostics).
    fn name(&self) -> &str;

    /// Prepare the backing store (create the directory). Called once at
    /// startup so a bad path fails there instead of on the first request.
    fn prepare(&self) -> Result<(), String>;

    /// Persist one request payload and its HTTP headers. `key` is the
    /// request's KV cache key (or its first 16 hex chars) when the payload
    /// could be parsed into a chat request, `None` otherwise;
    /// implementations may use it for file naming. `headers` are the
    /// request's HTTP headers as received — names lowercased, values
    /// restricted to valid UTF-8 strings, in wire order (duplicates kept);
    /// implementations may persist them alongside the payload.
    fn log_payload(
        &self,
        key: Option<&str>,
        payload: &[u8],
        headers: &[(String, String)],
    ) -> Result<(), String>;
}

// ---------------------------------------------------------------------------
// Accounting
// ---------------------------------------------------------------------------

/// A usage-accounting adapter: receives one [`RequestLogRecord`] per
/// finished request and hands it to an out-of-process consumer (the
/// built-in `accounting` plugin appends a compact JSONL record to a daily
/// spool file through a bounded non-blocking hand-off drained by a
/// dedicated writer thread — see the `builtin` module and the separate
/// `lpcache-accountant` binary).
///
/// Unlike [`RequestLogger`] (whose write is synchronous on the completion
/// path), accounting is best-effort by design: [`Self::record`] must not
/// block — the built-in spool does one bounded `try_send` — so a full
/// hand-off queue drops the record (counted and warned about), and disk
/// failures are logged by the writer. Accounting never breaks request
/// serving.
///
/// Implementations must be `Send + Sync` — they are shared across all
/// requests behind an `Arc` (see `AppState::accounting` in the `lpcache`
/// crate).
pub trait Accounting: Send + Sync {
    /// The plugin name (for diagnostics).
    fn name(&self) -> &str;

    /// Prepare the backing store (create the spool directory). Called once
    /// at startup so a bad path fails there instead of on the first
    /// request.
    fn prepare(&self) -> Result<(), String>;

    /// Hand one finished request to the accounting sink. Implementations
    /// must not block (the built-in spool does one bounded `try_send`; a
    /// full queue drops the record, counted and warned); failures are
    /// logged by the proxy and swallowed.
    fn record(&self, record: &RequestLogRecord) -> Result<(), String>;

    /// Start any background machinery the adapter needs (the built-in spool
    /// spawns its writer thread here). Called once at startup, after
    /// [`Self::prepare`]; the default is a no-op for adapters that record
    /// without background work. Calling it more than once is a no-op.
    fn start(&self) {}
}

// ---------------------------------------------------------------------------
// Dashboard
// ---------------------------------------------------------------------------

/// Live state of one proxy slot (the dashboard's slot grid).
#[derive(Debug, Clone, Serialize)]
pub struct SlotStatus {
    /// Backend index the slot belongs to.
    pub be: usize,
    /// Local slot id on that backend.
    pub slot: usize,
    /// `true` while a request holds the slot.
    pub busy: bool,
    /// Seconds since the slot was last used (`None` = never used).
    pub last_used_secs: Option<f64>,
}

/// Circuit-breaker state of one backend (index = backend index).
#[derive(Debug, Default, Clone, Serialize)]
pub struct BackendBreaker {
    /// `true` while the breaker excludes the backend from slot selection.
    pub down: bool,
    /// Seconds remaining in the cooldown (`0.0` = healthy).
    pub cooldown_secs: f64,
    /// Consecutive connection-failure count (drives the escalating
    /// cooldown; reset by any success).
    pub failure_streak: u32,
    /// `true` while the backend is operator-drained (taken out of rotation
    /// via the runtime drain control; in-flight requests finish on it, no
    /// new ones are assigned, and only an explicit resume re-joins it).
    pub drained: bool,
}

/// Live state of one backend (the dashboard's backend table).
#[derive(Debug, Clone, Serialize)]
pub struct BackendStatus {
    /// The backend URL (from `BACKENDS`).
    pub url: String,
    /// Configured slot count for this backend.
    pub n_slots: usize,
    /// Slots currently held by in-flight requests.
    pub busy_slots: usize,
    /// `true` while the circuit breaker excludes the backend.
    pub down: bool,
    /// Seconds remaining in the breaker cooldown (`0.0` = healthy).
    pub cooldown_secs: f64,
    /// Consecutive connection-failure count (reset by any success).
    pub failure_streak: u32,
    /// `true` while the backend is operator-drained (no new requests are
    /// assigned to it until an explicit resume).
    pub drained: bool,
    /// The configured model id this backend serves (model-aware routing;
    /// `None` when model routing is disabled).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_id: Option<String>,
    /// The backend's PD role (`prefill` | `decode` | `both`; `both` is the
    /// default) — which phase of a PD-disaggregated request the proxy may
    /// send to it (see the `lpcache` crate's `config::BackendRole`).
    pub role: String,
    /// Whether this backend supports KV cache save/restore. The hard gate
    /// for PD pool membership: a `false` backend is excluded from both the
    /// prefill and decode pools entirely (fused/fallback path only); with
    /// `true`, pool membership is `role ∈ {prefill, both}` for the prefill
    /// pool and `role ∈ {decode, both}` for the decode pool.
    pub kv_cache: bool,
}

/// One "live KV" tag from the proxy's in-memory meta mirror (see the
/// `lpcache` crate's `meta_store` module): the KV `key` (the full
/// 64-hex cache key — request-log / dashboard records carry its first
/// 16 chars, so consumers match by prefix) that backend `backend`'s
/// `slot` is *currently believed* to be running (a successful restore
/// or save left it there; the belief is dropped when the slot's state
/// becomes unknown). The list is ordered oldest tag first; a key
/// running on several slots has one entry per slot (fold into a
/// per-key map — last write wins — to keep the most recent). A belief,
/// not ground truth — a small request that overwrote the slot's KV
/// without a tracked save leaves the tag stale until the slot's next
/// tracked restore/save.
#[derive(Debug, Clone, Serialize)]
pub struct LiveKv {
    /// The KV cache key (sha256 hex).
    pub key: String,
    /// The backend index of the tagged slot.
    pub backend: usize,
    /// The local slot index of the tagged slot.
    pub slot: usize,
}

/// Snapshot of the proxy's live state, handed to a [`Dashboard`] plugin on
/// every stats request. The proxy fills this in (it knows the slot
/// manager, the coalescing table and the config); the plugin merges it
/// with its own per-request aggregates into the JSON the dashboard polls.
#[derive(Debug, Clone, Serialize)]
pub struct ProxyStatus {
    /// The proxy version string.
    pub version: String,
    /// Seconds since the proxy started.
    pub uptime_secs: f64,
    /// The proxy model id (`MODEL_ID`).
    pub model_id: String,
    /// The proxy listen port.
    pub port: u16,
    /// Whether concurrent-request coalescing is enabled.
    pub coalesce_requests: bool,
    /// The active slot routing policy (`SLOT_ROUTING_POLICY`): `lru` or
    /// `key_affinity`.
    pub slot_routing_policy: String,
    /// The big-request word threshold (`BIG_THRESHOLD_WORDS`).
    pub big_threshold_words: usize,
    /// KV cache words per block (`WORDS_PER_BLOCK`).
    pub words_per_block: usize,
    /// Similarity save-skip threshold (`SKIP_SAVE_SIMILARITY_TH`;
    /// `0` = disabled) — a restored big request whose block similarity to
    /// the restore candidate exceeds it skips its post-request KV save.
    pub skip_save_similarity_th: f64,
    /// LRU bound on meta files (`META_MAX`; `0` = unlimited).
    pub meta_max: usize,
    /// KV meta files currently on disk (`META_DIR`).
    pub meta_files: usize,
    /// Slots currently held by in-flight requests.
    pub in_flight: usize,
    /// Total slots across all backends.
    pub total_slots: usize,
    /// Active coalesced request groups (`0` when coalescing is disabled).
    pub active_groups: usize,
    /// One entry per backend (index = backend index).
    pub backends: Vec<BackendStatus>,
    /// One entry per slot across all backends.
    pub slots: Vec<SlotStatus>,
    /// The per-slot "live KV key" tags (see [`LiveKv`]): which key each
    /// slot is currently believed to be running (empty when no slot
    /// holds a tracked KV cache).
    pub live_kv: Vec<LiveKv>,
    /// The KV cache keys the operator has pinned (`pinned` flag in their
    /// meta files — excluded from every cleanup path). Full 64-hex sha256
    /// keys, sorted; the dashboard shows a pin marker on the matching
    /// KV Cache tab rows (16-char prefix match, like the `live_kv` merge).
    pub pinned_keys: Vec<String>,
    /// Every KV cache key whose meta file currently exists (the
    /// in-memory mirror of `META_DIR`, full 64-hex sha256 keys, sorted).
    /// The dashboard's KV Cache tab uses it to precheck pinability per
    /// row (exact match on the row's `key_full`): a row whose key is
    /// absent has already been cleaned up (META_MAX LRU / chain depth),
    /// so the pin button is rendered disabled instead of POSTing a pin
    /// that would 404.
    pub meta_keys: Vec<String>,
}

/// The backend scope of a dashboard stats query (the `?backend` query
/// parameter of the stats endpoint): which subset of the finished
/// requests the plugin's aggregates are restricted to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BackendScope {
    /// No filtering: every finished request (the default).
    #[default]
    All,
    /// Only the requests that ran on the given backend index (requests
    /// that never touched a backend — cache hits, prefilter rejects,
    /// coalesced followers — do not count). A backend that never got
    /// traffic yields zero statistics.
    Backend(usize),
    /// Only the requests served from the result cache (a result-cache
    /// hit): they are replayed without any backend call, so they carry
    /// no backend index.
    Cached,
    /// Only the coalesced followers (`lpcache-coalesced: follower`): the
    /// requests that joined an in-flight group and received the leader's
    /// result without any backend call, so they carry no backend index
    /// (the leaders count in their backend's scope, not here).
    Coalesced,
    /// Every request that was part of a coalesced group — the leader and
    /// its followers (`lpcache-coalesced` set to `leader` or `follower`).
    /// The leader also counts in its backend's scope: the scopes are
    /// views over the records, not a partition of them.
    CoalescedGroups,
}

/// A dashboard adapter: serves the proxy's real-time statistics as a web
/// page. The proxy mounts two routes for a loaded dashboard plugin —
/// `GET {path}` (the page) and `GET {path}/api/stats` (the JSON payload
/// produced by [`Self::stats`]) — and feeds it one
/// [`RequestLogRecord`] per finished request through [`Self::record`]
/// (the same records the request logger receives). The dashboard's own
/// two routes are excluded: the proxy neither logs nor feeds its page
/// and stats requests, so the page's polling never inflates the
/// aggregates.
///
/// The built-in `dashboard` plugin keeps request counters, throughput
/// time series and a recent-requests ring in memory and renders a
/// self-contained HTML page (no external assets) that polls the stats
/// endpoint.
///
/// Implementations must be `Send + Sync` — they are shared across all
/// requests behind an `Arc` (see `AppState::dashboard` in the `lpcache`
/// crate).
pub trait Dashboard: Send + Sync {
    /// The plugin name (for diagnostics).
    fn name(&self) -> &str;

    /// The URL path the proxy serves the dashboard page on (e.g.
    /// `/dashboard`; must start with `/`). The stats API is mounted at
    /// `{path}/api/stats` automatically.
    fn path(&self) -> &str;

    /// The URL path of the stats JSON endpoint: `{path}/api/stats`
    /// (trailing slashes on `path` are dropped, so it always matches the
    /// route the proxy mounts).
    fn stats_path(&self) -> String {
        format!("{}/api/stats", self.path().trim_end_matches('/'))
    }

    /// The dashboard page: a complete, self-contained HTML document (CSS
    /// and JS inline, no external assets) served as `text/html`.
    fn html(&self) -> String;

    /// The current stats payload, served as JSON from `{path}/api/stats`,
    /// optionally range-scoped by `since` (unix seconds) and
    /// backend-scoped by `scope` ([`BackendScope::Backend`], a backend
    /// index; [`BackendScope::Cached`], the records served from the
    /// result cache; [`BackendScope::Coalesced`], the coalesced
    /// followers; or [`BackendScope::CoalescedGroups`], the leader and
    /// followers of the coalesced groups — [`BackendScope::All`] is the
    /// default, every statistic includes everything): the proxy's live
    /// [`ProxyStatus`] merged with the plugin's aggregates over
    /// `[since, now]` and, when `scope` is not [`BackendScope::All`],
    /// restricted to the records of that scope. `since` of `None`
    /// selects the plugin's default aggregation (the built-in dashboard:
    /// lifetime counters plus the trailing `window_secs` series). The
    /// built-in dashboard's page polls with
    /// `?since=<unix seconds>&backend=<index|cached|coalesced|coalesced_groups>`
    /// so its time and backend filters can scope the KPIs, charts and
    /// recent-requests table.
    fn stats(&self, proxy: &ProxyStatus, since: Option<u64>, scope: BackendScope) -> Value;

    /// Feed one finished request into the plugin's aggregates. Called
    /// (synchronously) exactly once per finished request — success,
    /// error, rejection or client disconnect alike — but never for the
    /// dashboard's own page/stats routes. The default is a no-op for
    /// dashboards that only report live proxy state.
    fn record(&self, record: &RequestLogRecord) -> Result<(), String> {
        let _ = record;
        Ok(())
    }
}
