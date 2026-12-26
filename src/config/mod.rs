//! Configuration (port of `config.py`).
//!
//! Environment variables (same names/defaults as the Python version):
//! - `BACKENDS`: JSON array of `{"url": "...", "n_slots": N}` (optional per
//!   entry: `slot_save_path`, `kv_cache`, `model_id`); a parse error
//!   yields an empty backend list (same as Python). The per-backend
//!   `model_id` (all-or-nothing across backends) enables model-aware
//!   routing: the request's `model` must match a backend's `model_id`
//!   (case-insensitive) or the request is rejected with `404`, and the
//!   KV cache files are named `{lowercase(model_id)}_{key}`.
//! - `LLAMA_URL` / `N_SLOTS`: fallback when `BACKENDS` is not set
//!   (defaults `http://127.0.0.1:8000`, `1`).
//! - `WORDS_PER_BLOCK` (100), `BIG_THRESHOLD_WORDS` (500), `LCP_TH` (0.1)
//! - `SKIP_SAVE_ON_SELF_RESTORE` (`true`; when a big request successfully
//!   restores its own key — the LCP candidate equals the request key — the
//!   post-request `action=save` + meta write are skipped: a cold restore's
//!   200 already proved the KV file's presence, and a warm "already
//!   running" no-op restore skips the save while the key's meta file is
//!   still on disk (a missing meta file makes the save re-write the pair,
//!   healing it); a ratio-1.0 *prefix* match, i.e. a multi-turn extension,
//!   is not a self-restore and still saves)
//! - `SKIP_SAVE_SIMILARITY_TH` (default `0.85`; `0` disables; when `> 0`, a
//!   big request that successfully restored from a candidate key skips the
//!   `action=save` + meta write when its block similarity to that candidate
//!   exceeds the threshold — the shared block prefix's share of the
//!   request's own blocks, `lcp / len(request blocks)`, near `1.0` when the
//!   request only extends the candidate by a few blocks. Limiting the KV
//!   save API calls: a near-duplicate extension's KV adds little beyond
//!   the candidate's. `0` keeps the historical always-save behaviour)
//! - `META_DIR` (`kv_meta`, joined to the current working directory)
//! - `META_MAX` (10; LRU bound on the number of meta files kept,
//!   0 = unlimited)
//! - `STARTUP_CLEANUP_KV` (`false`; at startup corrupt `.meta.json` files
//!   in `META_DIR` are always removed; when true, the orphan KV files of
//!   the removed metas are removed from the slot-save dirs as well)
//! - `KV_CLEANUP_INTERVAL_SECS` (60; seconds between periodic KV cache +
//!   meta cleanup rounds — a background task evicts, per conversation
//!   prefix-chain, the keys older than the newest `MAX_CHAIN_KEPT_DEPTH`
//!   (removing their meta and KV files) and re-enforces the `META_MAX` LRU
//!   bound while idle; `0` = the task is disabled)
//! - `MAX_CHAIN_KEPT_DEPTH` (2; the newest keys kept per conversation
//!   prefix-chain by that cleanup — a chain is a sequence of cached keys
//!   of the same model where each key's block list strictly extends the
//!   previous one's, i.e. successive turns of one conversation; `0` = the
//!   chain-depth rule is disabled)
//! - `SLOT_SAVE_PATH` (optional; the backend's `--slot-save-path`
//!   directory — pruned meta files' KV files are removed from it)
//! - `REQUEST_TIMEOUT` (600 s), `MODEL_ID` (`llama.cpp`), `PORT` (8081)
//! - `LLAMA_API_KEY` (optional: when set, the proxy sends
//!   `Authorization: Bearer <key>` to the backend — llama-server's
//!   `--api-key`)
//! - `COALESCE_REQUESTS` (`false`; when true, concurrent requests with the
//!   same KV cache key are grouped into a single backend call regardless of
//!   generation parameters — see the `coalesce` module)
//! - `SLOT_ROUTING_POLICY` (`key_affinity`; the slot pick policy — the
//!   default `key_affinity` prefers, for a request that carries a KV restore
//!   key, an idle slot already running that key, so the restore becomes a
//!   zero-wire-call skip; `lru` is the original free-first/least-recently-used
//!   pick; unknown values fall back to the default with a warning)
//! - `SAVE_RETRIES` (3) and `SAVE_RETRY_DELAY_MS` (1000): a failed KV cache
//!   save (backend 500 or network/other error) is retried by the slot
//!   manager up to `SAVE_RETRIES` times, waiting `SAVE_RETRY_DELAY_MS`
//!   milliseconds between attempts (`0` retries = disabled)
//! - `STREAM_QUEUE_SIZE` (16; capacity of the per-request bounded channel
//!   that buffers streamed SSE bytes between the background reader and the
//!   HTTP response — smaller values backpressure the backend faster)
//! - `PREFILTER_BLOCKLIST` (legacy; maps to the `keyword` plugin:
//!   comma-separated keywords; when set, requests whose message contents
//!   contain any keyword are rejected with `400` before any slot/backend
//!   work)
//! - `PREFILTER_CASE_INSENSITIVE` (`true`; keyword matching is
//!   case-insensitive)
//! - `PREFILTER_RESULT_CACHE_DIR` (legacy; maps to the `result_cache`
//!   plugin: the cache-result path; when set, the result-cache prefilter
//!   answers fresh same-key requests with a previously cached backend
//!   result before any slot/backend work, and fresh non-streaming results
//!   are stored under `{dir}/{key}.json`)
//! - `PREFILTER_RESULT_CACHE_TTL` (300; per-entry expiry in seconds,
//!   `0` = entries never expire)
//! - `PLUGINS` (optional: a JSON array of plugin specs
//!   `[{"name": "...", "params": {...}}, ...]` — the prefilter plugins to
//!   load from the `lpcache-plugins` registry (built-ins: `keyword`,
//!   `chain`, `result_cache`) plus, when present, the `request_log`
//!   plugin (a spec in `PLUGINS` takes precedence over the `REQUEST_LOG`
//!   settings) and at most one `dashboard` plugin (the real-time
//!   statistics web page; when present, the page is served at its
//!   configured `path`, default `/dashboard`). Custom plugin crates can
//!   register more.
//!   When set, the specs are used as-is and the legacy `PREFILTER_*`
//!   settings above are **ignored**; when unset, the specs are
//!   synthesized from them (see [`Config::plugin_specs`])
//! - `REQUEST_LOG` (`false`; when true, one W3C Extended Log Format (XLF)
//!   record per finished request is appended to the file named by
//!   `REQUEST_LOG_PATH` — the built-in `request_log` plugin)
//! - `REQUEST_LOG_PATH` (`lpcache-request.log`; relative paths resolve
//!   against the current working directory; the parent dir is created)
//! - `REQUEST_LOG_MAX_BYTES` (10 MiB; the file is rotated when it grows
//!   beyond this size — `<path>.1`, `<path>.2`, ...; `0` = no rotation)
//! - `REQUEST_LOG_KEEP` (5; rotated generations retained, the oldest is
//!   dropped; `0` = keep them all)
//! - `REQUEST_LOG_FIELDS` (optional; comma-separated ordered subset of the
//!   known XLF field names — W3C fields `datetime`, `cs-method`,
//!   `cs-uri`, `c-ip`, `cs(User-Agent)`, `cs-bytes`, `cs-time`,
//!   `sc-status`, `sc-bytes` plus lpcache pipeline fields `lpcache-model`,
//!   `lpcache-stream`, `lpcache-key`, `lpcache-key-full`, `lpcache-n-words`,
//!   `lpcache-is-big`,
//!   `lpcache-backend`, `lpcache-slot`, `lpcache-restored`,
//!   `lpcache-cache-hit`, `lpcache-coalesced`, `lpcache-reason` and
//!   lpcache performance fields `lpcache-prompt-tokens`,
//!   `lpcache-completion-tokens`, `lpcache-cached-tokens`,
//!   `lpcache-prefill-ms`, `lpcache-gen-ms`, `lpcache-prefill-tps`,
//!   `lpcache-gen-tps`, `lpcache-ttft-ms` and lpcache resource fields
//!   `lpcache-cpu-ms`, `lpcache-disk-read-bytes`,
//!   `lpcache-disk-write-bytes`, `lpcache-ram-bytes`,
//!   `lpcache-peak-ram-bytes`; default: all of them)
//! - `REQUEST_PAYLOAD_DIR` (optional; when set, each chat request's raw
//!   payload is written to a unique file in this directory as it arrives
//!   (before parsing, prefiltering or backend dispatch — malformed and
//!   rejected requests are captured too; relative paths resolve against
//!   the current working directory, the directory is created at startup)
//!   — the built-in `payload_log` plugin)
//! - `LOG_LEVEL` (`INFO`)
//!
//! Every variable can also be set with a command-line flag (see [`Cli`]);
//! explicit flags take precedence over the environment, which takes
//! precedence over the built-in defaults.

mod cli;
mod core;
mod env;
mod specs;
mod types;

#[cfg(test)]
mod tests;

pub use types::{BackendConf, BackendRole, Cli, Config, PdDecodeMode, RoutingPolicy};

pub const DEFAULT_BACKEND_URL: &str = "http://127.0.0.1:8000";
pub const DEFAULT_N_SLOTS: usize = 1;
pub const DEFAULT_WORDS_PER_BLOCK: usize = 100;
pub const DEFAULT_BIG_THRESHOLD_WORDS: usize = 500;
pub const DEFAULT_LCP_TH: f64 = 0.1;
pub const DEFAULT_SKIP_SAVE_ON_SELF_RESTORE: bool = true;
/// `SKIP_SAVE_SIMILARITY_TH` default: `0.85` — a big request that
/// successfully restored from a candidate key skips the post-request KV
/// save + meta write when the candidate's shared block prefix covers at
/// least this fraction of the request's blocks (the block similarity,
/// `lcp / len(request blocks)`). `0` disables the rule (every restored
/// big request saves).
pub const DEFAULT_SKIP_SAVE_SIMILARITY_TH: f64 = 0.85;
pub const DEFAULT_META_DIR: &str = "kv_meta";
pub const DEFAULT_META_MAX: usize = 10;
pub const DEFAULT_STARTUP_CLEANUP_KV: bool = false;
/// `KV_CLEANUP_INTERVAL_SECS` default: seconds between periodic KV cache +
/// meta cleanup rounds (`0` = the background cleanup task is disabled).
pub const DEFAULT_KV_CLEANUP_INTERVAL_SECS: u64 = 60;
/// `MAX_CHAIN_KEPT_DEPTH` default: the newest keys kept per conversation
/// prefix-chain by the periodic cleanup (`0` = the chain-depth rule is
/// disabled).
pub const DEFAULT_MAX_CHAIN_KEPT_DEPTH: usize = 2;
pub const DEFAULT_REQUEST_TIMEOUT_SECS: f64 = 600.0;
pub const DEFAULT_MODEL_ID: &str = "llama.cpp";
pub const DEFAULT_PORT: u16 = 8081;
pub const DEFAULT_LOG_LEVEL: &str = "INFO";
pub const DEFAULT_STREAM_QUEUE_SIZE: usize = 16;
/// `PREFILTER_CASE_INSENSITIVE` default: keyword matching is
/// case-insensitive.
pub const DEFAULT_PREFILTER_CASE_INSENSITIVE: bool = true;
/// `PREFILTER_RESULT_CACHE_TTL` default: per-entry expiry in seconds
/// (`0` = entries never expire).
pub const DEFAULT_PREFILTER_RESULT_CACHE_TTL_SECS: f64 = 300.0;
/// `SAVE_RETRIES` default: retries after a failed KV cache save (backend
/// 500 or network/other error) before giving up (`0` = no retry).
pub const DEFAULT_SAVE_RETRIES: usize = 3;
/// `SAVE_RETRY_DELAY_MS` default: delay in milliseconds between save retry
/// attempts.
pub const DEFAULT_SAVE_RETRY_DELAY_MS: u64 = 1000;
/// `REQUEST_LOG_PATH` default: the request-log file location.
pub const DEFAULT_REQUEST_LOG_PATH: &str = "lpcache-request.log";
/// `REQUEST_LOG_MAX_BYTES` default: rotation threshold (10 MiB);
/// `0` disables rotation.
pub const DEFAULT_REQUEST_LOG_MAX_BYTES: u64 = 10 * 1024 * 1024;
/// `REQUEST_LOG_KEEP` default: rotated generations retained (`0` keeps
/// them all).
pub const DEFAULT_REQUEST_LOG_KEEP: usize = 5;
/// `ACCOUNTING_QUEUE_SIZE` default: the bounded hand-off queue capacity
/// of the usage accounting spool (records beyond it are dropped and
/// counted — accounting I/O never blocks the request path).
pub const DEFAULT_ACCOUNTING_QUEUE_SIZE: usize = 4096;
/// `PD_DISAGGREGATION` default: `false` — the fused single-slot pipeline
/// (today's behaviour). When `true`, big requests may be split into a
/// prefill task and a decode task routed to (possibly different) slots.
pub const DEFAULT_PD_DISAGGREGATION: bool = false;
/// `PD_PREFILL_MAX_TOKENS` default: the `max_tokens` bound of the
/// prefill task's strategy-(A) bounded chat call (`0` = prompt-only
/// intent). The value is passed through verbatim; llama-server clamps any
/// below-1 bound to a single predicted token, so `0` and `1` are equivalent
/// on today's (llama-server-only) backend.
pub const DEFAULT_PD_PREFILL_MAX_TOKENS: usize = 0;

/// Crate version from `Cargo.toml`, reported by `-V` / `--version` and
/// logged at startup in the `app_start` line.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// One-line version output of `-V` / `--version` (crate name + version).
pub fn version_string() -> String {
    format!("{} {}", env!("CARGO_PKG_NAME"), VERSION)
}
