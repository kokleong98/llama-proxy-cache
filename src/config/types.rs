//! The configuration types: the slot-routing / backend-role / PD-decode
//! policy enums, the [`BackendConf`] entry, the resolved [`Config`] and
//! the [`Cli`] overlay (one option per environment variable).

use serde::Deserialize;
use std::path::PathBuf;
use std::time::Duration;

/// The slot routing policy (`SLOT_ROUTING_POLICY`): which slot a request
/// runs on, among the eligible ones.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RoutingPolicy {
    /// The original policy: an idle never-used slot in insertion order
    /// first, otherwise the least recently used slot. The restore key (if
    /// any) never influences the pick — a picked slot that already runs the
    /// key is detected after the pick and the restore is skipped.
    Lru,
    /// Key-affinity routing: before the free/LRU tiers, prefer an idle slot
    /// already running the requested KV cache key, so the restore becomes a
    /// zero-wire-call skip instead of a redundant backend call.
    #[default]
    KeyAffinity,
}

impl RoutingPolicy {
    /// The canonical short name (logs, the dashboard proxy status, config
    /// files).
    pub fn as_str(self) -> &'static str {
        match self {
            RoutingPolicy::Lru => "lru",
            RoutingPolicy::KeyAffinity => "key_affinity",
        }
    }
}

/// The PD role of a backend (a lpcache-side routing tag, NOT a new backend
/// type): which phase of a PD-disaggregated request the proxy may send to
/// that backend. Omitted = `Both` (the default), so a stock setup is
/// unchanged and the backend joins both the prefill and decode pools.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BackendRole {
    /// Prefill pool only: the backend only runs the prefill task (a bounded
    /// `chat` call that computes the prompt KV, then `action=save`).
    Prefill,
    /// Decode pool only: the backend only runs the decode task
    /// (`action=restore` of the handoff KV, then a `chat` that generates).
    Decode,
    /// Both pools: the backend may run either task; under `sticky` a `both`
    /// slot that ran the prefill also runs the decode in place (no transfer).
    #[default]
    Both,
}

impl BackendRole {
    pub fn as_str(self) -> &'static str {
        match self {
            BackendRole::Prefill => "prefill",
            BackendRole::Decode => "decode",
            BackendRole::Both => "both",
        }
    }
    pub fn parse(v: &str) -> Option<Self> {
        match v.trim().to_ascii_lowercase().as_str() {
            "prefill" => Some(BackendRole::Prefill),
            "decode" => Some(BackendRole::Decode),
            "both" => Some(BackendRole::Both),
            _ => None,
        }
    }
}

/// The PD decode-placement mode (`PD_DECODE_MODE`): where the decode task
/// runs relative to the prefill slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PdDecodeMode {
    /// One slot, no split — the fused (single-slot) pipeline (today's
    /// behaviour). Used when `PD_DISAGGREGATION` is off.
    Fused,
    /// Same-slot reuse: when a `role=both` slot is available the request is
    /// served in place by the fused path (no KV transfer); otherwise it hands
    /// off to a decode slot. The natural default when PD is enabled.
    #[default]
    Sticky,
    /// Always hand off: the prefill slot is released and the decode always
    /// runs on a separate decode slot (max prefill throughput / hardware
    /// specialization).
    Disagg,
}

impl PdDecodeMode {
    pub fn as_str(self) -> &'static str {
        match self {
            PdDecodeMode::Fused => "fused",
            PdDecodeMode::Sticky => "sticky",
            PdDecodeMode::Disagg => "disagg",
        }
    }
    pub fn parse(v: &str) -> Option<Self> {
        match v.trim().to_ascii_lowercase().as_str() {
            "fused" => Some(PdDecodeMode::Fused),
            "sticky" => Some(PdDecodeMode::Sticky),
            "disagg" => Some(PdDecodeMode::Disagg),
            _ => None,
        }
    }
}

/// One llama.cpp backend (an entry of the `BACKENDS` JSON array).
#[derive(Debug, Clone, Deserialize)]
pub struct BackendConf {
    pub url: String,
    pub n_slots: usize,
    /// Optional `--slot-save-path` directory of this backend. When set,
    /// pruning a meta file also removes the KV file with that name from
    /// this directory.
    #[serde(default)]
    pub slot_save_path: Option<String>,
    /// Whether this backend supports KV cache save/restore (needs
    /// llama-server >= 1.05.40 with `--slot-save-path`). When `false`,
    /// the proxy never sends `restore_cache_slot` to this backend and
    /// never runs the post-completion KV save / meta write for a request
    /// served by it. Default: `true`.
    #[serde(default = "default_true")]
    pub kv_cache: bool,
    /// Optional model id this backend serves. All-or-nothing across
    /// backends (see [`Config::validate_backends`]): when set on every
    /// backend, model-aware routing is enabled — the request's `model`
    /// must match one of them (case-insensitive) or the request is
    /// rejected with `404`, requests only run on matching backends, and
    /// the KV cache files for a model are named
    /// `{lowercase(model_id)}_{key}`.
    #[serde(default)]
    pub model_id: Option<String>,
    /// PD role of this backend (see [`BackendRole`]). Omitted = `both` — the
    /// default, so a stock setup is unchanged. A `role: decode` backend must
    /// have `kv_cache: true` (it can never run a decode task without KV
    /// save/restore); see [`Config::validate_backends`].
    #[serde(default)]
    pub role: BackendRole,
}

/// Whether `model_id` is considered set on a backend (present and not
/// blank).
pub(super) fn model_id_set(model_id: &Option<String>) -> bool {
    model_id
        .as_deref()
        .map(str::trim)
        .is_some_and(|s| !s.is_empty())
}

/// Serde default for `BackendConf::kv_cache`: KV save/restore enabled.
fn default_true() -> bool {
    true
}

#[derive(Debug, Clone)]
pub struct Config {
    pub backends: Vec<BackendConf>,
    pub words_per_block: usize,
    pub big_threshold_words: usize,
    pub lcp_th: f64,
    /// `SKIP_SAVE_ON_SELF_RESTORE`: when true, a big request that
    /// successfully restored its own key skips the post-request KV save +
    /// meta write (a cold restore's 200 proved the file's presence; a warm
    /// "already running" no-op restore skips while the key's meta file is
    /// still on disk and heals it by saving when the meta is gone). See the
    /// module docs for the exact condition.
    pub skip_save_on_self_restore: bool,
    /// `SKIP_SAVE_SIMILARITY_TH`: when `> 0`, a big request that
    /// successfully restored from a candidate key skips the post-request
    /// KV save + meta write when the candidate's shared block prefix
    /// covers at least this fraction of the request's own blocks
    /// (`lcp / len(request blocks)`, see `hashing::block_similarity`).
    /// Default `0.85`; `0` = disabled (the historical always-save behaviour).
    pub skip_save_similarity_th: f64,
    pub meta_dir: PathBuf,
    /// LRU bound on the number of meta files kept (0 = unlimited).
    pub meta_max: usize,
    /// `STARTUP_CLEANUP_KV`: at startup corrupt `.meta.json` files in
    /// `META_DIR` are always removed; when true, the orphan KV files of the
    /// removed metas are removed from the slot-save dirs as well (the
    /// corrupt meta lost its `model_id`, so the KV name is matched by key
    /// suffix — see `app::remove_orphan_kv`).
    pub startup_cleanup_kv: bool,
    /// `SLOT_SAVE_PATH` env value (single-backend fallback only).
    pub slot_save_path: Option<PathBuf>,
    /// `KV_CLEANUP_INTERVAL_SECS`: seconds between periodic KV cache + meta
    /// cleanup rounds (the background task evicts, per conversation
    /// prefix-chain, the keys older than the newest
    /// [`Self::max_chain_kept_depth`] — meta file plus the same-named KV
    /// files in the slot-save dirs — and re-enforces the `META_MAX` LRU
    /// bound while idle; `0` = the task is disabled).
    pub kv_cleanup_interval_secs: u64,
    /// `MAX_CHAIN_KEPT_DEPTH`: the newest keys kept per conversation
    /// prefix-chain by the periodic cleanup — a chain is a sequence of
    /// cached keys of the same model where each key's block list strictly
    /// extends the previous one's; `0` = the chain-depth rule is disabled.
    pub max_chain_kept_depth: usize,
    pub request_timeout: Duration,
    pub model_id: String,
    /// `LLAMA_API_KEY`: when set, every request to the backend carries
    /// `Authorization: Bearer <key>` (llama-server's `--api-key`).
    pub api_key: Option<String>,
    pub port: u16,
    pub log_level: String,
    /// `STREAM_QUEUE_SIZE`: capacity of the per-request bounded channel that
    /// buffers streamed SSE bytes between the background reader and the
    /// HTTP response (always >= 1).
    pub stream_queue_size: usize,
    /// `COALESCE_REQUESTS`: group concurrent requests with the same KV cache
    /// key into a single backend call, regardless of generation parameters
    /// (followers receive the leader's result — see the `coalesce` module).
    pub coalesce_requests: bool,
    /// The slot routing policy (`SLOT_ROUTING_POLICY`; default `KeyAffinity`).
    pub slot_routing_policy: RoutingPolicy,
    /// `PLUGINS`: raw JSON array of plugin specs
    /// (`[{"name": "...", "params": {...}}]`). When set, the prefilter
    /// plugins are loaded from it via the `lpcache-plugins` registry and
    /// the legacy `PREFILTER_*` settings below are ignored; when `None`,
    /// the specs are synthesized from them (see [`Config::plugin_specs`]).
    pub plugins: Option<String>,
    /// `PREFILTER_BLOCKLIST` (legacy; maps to the `keyword` plugin):
    /// comma-separated keywords; when non-empty the proxy rejects requests
    /// whose message contents contain any of them before any slot/backend
    /// work.
    pub prefilter_blocklist: Vec<String>,
    /// `PREFILTER_CASE_INSENSITIVE` (legacy; `keyword` plugin param):
    /// case-insensitive keyword matching.
    pub prefilter_case_insensitive: bool,
    /// `PREFILTER_RESULT_CACHE_DIR` (legacy; maps to the `result_cache`
    /// plugin): the cache-result path; when set, the result-cache
    /// prefilter serves fresh same-key requests from previously cached
    /// backend results, and fresh non-streaming results are stored in this
    /// directory. `None` = result cache disabled (the default).
    pub prefilter_result_cache_dir: Option<PathBuf>,
    /// `PREFILTER_RESULT_CACHE_TTL` (legacy; `result_cache` plugin param):
    /// per-entry expiry in seconds (`0` = entries never expire).
    pub prefilter_result_cache_ttl_secs: f64,
    /// `SAVE_RETRIES`: retries after a failed KV cache save (backend 500 or
    /// network/other error) before giving up (`0` = no retry).
    pub save_retries: usize,
    /// `SAVE_RETRY_DELAY_MS`: delay in milliseconds between save retry
    /// attempts.
    pub save_retry_delay_ms: u64,
    /// `REQUEST_LOG`: when true, every finished request is recorded as one
    /// W3C-XLF line in the request-log file (the built-in `request_log`
    /// plugin; see the `lpcache-plugins` crate for the record format).
    /// A `request_log` spec in `PLUGINS` is equivalent to enabling this
    /// (and takes precedence over the `REQUEST_LOG_*` settings).
    pub request_log_enabled: bool,
    /// `REQUEST_LOG_PATH`: the request-log file location (relative paths
    /// resolve against the current working directory).
    pub request_log_path: PathBuf,
    /// `REQUEST_LOG_MAX_BYTES`: the request-log rotation threshold in
    /// bytes (`0` = no rotation).
    pub request_log_max_bytes: u64,
    /// `REQUEST_LOG_KEEP`: rotated log generations retained
    /// (`0` = keep them all).
    pub request_log_keep: usize,
    /// `REQUEST_LOG_FIELDS`: ordered subset of XLF field names to emit
    /// (empty = all known fields).
    pub request_log_fields: Vec<String>,
    /// `REQUEST_PAYLOAD_DIR`: when set, each chat request's raw payload
    /// is written to a unique file in this directory as it arrives (the
    /// built-in `payload_log` plugin; relative paths resolve against the
    /// current working directory, the directory is created at startup).
    /// `None` = payload logging disabled (the default).
    pub request_payload_dir: Option<PathBuf>,
    /// `ACCOUNTING_DIR`: when set, every finished request is handed to a
    /// bounded spool queue and appended as one compact JSONL record to
    /// the daily spool file in this directory (the built-in `accounting`
    /// plugin; relative paths resolve against the current working
    /// directory, the directory is created at startup). The spool is
    /// aggregated by the separate `lpcache-accountant` process —
    /// accounting I/O never blocks the request path. `None` = accounting
    /// disabled (the default).
    pub accounting_dir: Option<PathBuf>,
    /// `ACCOUNTING_QUEUE_SIZE`: the bounded hand-off queue capacity of
    /// the accounting spool (>= 1; records beyond it are dropped and
    /// counted).
    pub accounting_queue_size: usize,
    /// `LPCACHE_IDENTITY_FILE`: when set, callers authenticate against the
    /// pre-hashed API keys in this JSON file (the `identity` registry): a
    /// request without a valid `Authorization: Bearer <key>` is rejected
    /// with 401 before any backend work. The per-request check is a
    /// sha256 + hashmap probe into an in-memory snapshot (no I/O), so
    /// identity never blocks request processing; management goes through
    /// the `/_control/identity/...` endpoints. `None` = identity checking
    /// disabled (the default).
    pub identity_file: Option<PathBuf>,
    /// `--identity-import-file` / `LPCACHE_IDENTITY_IMPORT_FILE`: a JSON
    /// file with a *list* of identities (`{"identities": [{"id",
    /// "key" | "key_sha256", "tags"}]}`) merged into the identity
    /// registry at startup — raw keys are hashed on load and never stored;
    /// the merged snapshot is persisted to [`Self::identity_file`].
    /// Requires `identity_file` (the hash store imports merge into).
    /// `None` = no bootstrap import (the default).
    pub identity_import_file: Option<PathBuf>,
    /// `PD_DISAGGREGATION`: when `true`, big requests may be split into a
    /// prefill task and a decode task routed to (possibly different) slots
    /// (see `docs/pd-disaggregation.md`). Off (the default) = the fused
    /// single-slot pipeline (today's behaviour).
    pub pd_disaggregation: bool,
    /// `PD_DECODE_MODE`: how the decode task is placed relative to the
    /// prefill slot (`fused` | `sticky` | `disagg`; default `sticky`).
    pub pd_decode_mode: PdDecodeMode,
    /// `PD_PREFILL_MAX_TOKENS`: the `max_tokens` bound of the prefill
    /// task's strategy-(A) bounded chat call (default `0`; passed through
    /// verbatim — llama-server clamps below-1 to one predicted token).
    pub pd_prefill_max_tokens: usize,
}

/// Command-line options, one-to-one with the environment variables above.
///
/// Parsing is deliberately minimal (no external CLI crate): each option
/// takes a value in `--flag value` or `--flag=value` form. An explicit
/// option overrides the corresponding environment variable; unset options
/// fall back to the environment, then to the built-in defaults.
#[derive(Debug, Clone, Default)]
pub struct Cli {
    pub backends: Option<String>,
    pub llama_url: Option<String>,
    pub n_slots: Option<String>,
    pub words_per_block: Option<String>,
    pub big_threshold_words: Option<String>,
    pub lcp_th: Option<String>,
    /// Maps to `SKIP_SAVE_ON_SELF_RESTORE` (`true`/`false`, or `1`/`0`).
    pub skip_save_on_self_restore: Option<String>,
    /// Maps to `SKIP_SAVE_SIMILARITY_TH` (block-similarity threshold above
    /// which a restored big request skips its post-request KV save;
    /// `0` = disabled).
    pub skip_save_similarity_th: Option<String>,
    pub meta_dir: Option<String>,
    pub meta_max: Option<String>,
    /// Maps to `STARTUP_CLEANUP_KV` (`true`/`false`, or `1`/`0`).
    pub startup_cleanup_kv: Option<String>,
    /// Maps to `KV_CLEANUP_INTERVAL_SECS` (seconds; `0` = disabled).
    pub kv_cleanup_interval_secs: Option<String>,
    /// Maps to `MAX_CHAIN_KEPT_DEPTH` (newest keys kept per conversation
    /// prefix-chain; `0` = disabled).
    pub max_chain_kept_depth: Option<String>,
    pub slot_save_path: Option<String>,
    pub request_timeout: Option<String>,
    pub model_id: Option<String>,
    pub port: Option<String>,
    /// Maps to `LLAMA_API_KEY`.
    pub api_key: Option<String>,
    pub log_level: Option<String>,
    /// `-h` / `--help` was passed.
    pub help: bool,
    /// `-V` / `--version` was passed.
    pub version: bool,
    /// Maps to `STREAM_QUEUE_SIZE` (per-request SSE channel capacity, >= 1).
    pub stream_queue_size: Option<String>,
    /// Maps to `COALESCE_REQUESTS` (`true`/`false`, or `1`/`0`).
    pub coalesce_requests: Option<String>,
    /// Maps to `SLOT_ROUTING_POLICY` (`lru` or `key_affinity`).
    pub slot_routing_policy: Option<String>,
    /// Maps to `PLUGINS` (JSON array of plugin specs; when set, the legacy
    /// `PREFILTER_*` settings are ignored).
    pub plugins: Option<String>,
    /// Maps to `PREFILTER_BLOCKLIST` (comma-separated keywords).
    pub prefilter_blocklist: Option<String>,
    /// Maps to `PREFILTER_CASE_INSENSITIVE` (`true`/`false`, or `1`/`0`).
    pub prefilter_case_insensitive: Option<String>,
    /// Maps to `PREFILTER_RESULT_CACHE_DIR` (the cache-result path).
    pub prefilter_result_cache_dir: Option<String>,
    /// Maps to `PREFILTER_RESULT_CACHE_TTL` (per-entry expiry, seconds).
    pub prefilter_result_cache_ttl: Option<String>,
    /// Maps to `SAVE_RETRIES` (retries after a failed KV cache save).
    pub save_retries: Option<String>,
    /// Maps to `SAVE_RETRY_DELAY_MS` (delay between save retry attempts).
    pub save_retry_delay_ms: Option<String>,
    /// Maps to `REQUEST_LOG` (`true`/`false`, or `1`/`0`).
    pub request_log: Option<String>,
    /// Maps to `REQUEST_LOG_PATH` (the request-log file location).
    pub request_log_path: Option<String>,
    /// Maps to `REQUEST_LOG_MAX_BYTES` (rotation threshold; `0` = none).
    pub request_log_max_bytes: Option<String>,
    /// Maps to `REQUEST_LOG_KEEP` (rotated generations retained; `0` = all).
    pub request_log_keep: Option<String>,
    /// Maps to `REQUEST_LOG_FIELDS` (comma-separated field subset).
    pub request_log_fields: Option<String>,
    /// Maps to `REQUEST_PAYLOAD_DIR` (the payload-log directory; unset =
    /// payload logging disabled).
    pub request_payload_dir: Option<String>,
    /// Maps to `ACCOUNTING_DIR` (the accounting spool directory; unset =
    /// accounting disabled).
    pub accounting_dir: Option<String>,
    /// Maps to `ACCOUNTING_QUEUE_SIZE` (the bounded hand-off queue
    /// capacity; >= 1).
    pub accounting_queue_size: Option<String>,
    /// Maps to `LPCACHE_IDENTITY_FILE` (the pre-hashed caller identity
    /// file; unset = identity checking disabled).
    pub identity_file: Option<String>,
    /// Maps to `LPCACHE_IDENTITY_IMPORT_FILE` (the bootstrap identity
    /// import list; unset = no import).
    pub identity_import_file: Option<String>,
    /// Maps to `PD_DISAGGREGATION` (`true`/`false`, or `1`/`0`).
    pub pd_disaggregation: Option<String>,
    /// Maps to `PD_DECODE_MODE` (`fused` | `sticky` | `disagg`).
    pub pd_decode_mode: Option<String>,
    /// Maps to `PD_PREFILL_MAX_TOKENS` (the prefill task's `max_tokens`).
    pub pd_prefill_max_tokens: Option<String>,
}
