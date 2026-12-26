//! The [`Config`] construction and validation: the programmatic
//! constructor, the builder-style `with_*` overrides (tests / examples),
//! the known slot-save directories, the model-routing queries and the
//! all-or-nothing backend validation.

use std::path::PathBuf;
use std::time::Duration;

use super::types::{BackendConf, BackendRole, Config, PdDecodeMode, RoutingPolicy, model_id_set};
use super::{
    DEFAULT_ACCOUNTING_QUEUE_SIZE, DEFAULT_KV_CLEANUP_INTERVAL_SECS, DEFAULT_LOG_LEVEL,
    DEFAULT_MAX_CHAIN_KEPT_DEPTH, DEFAULT_META_MAX, DEFAULT_PD_DISAGGREGATION,
    DEFAULT_PD_PREFILL_MAX_TOKENS, DEFAULT_PREFILTER_CASE_INSENSITIVE,
    DEFAULT_PREFILTER_RESULT_CACHE_TTL_SECS, DEFAULT_REQUEST_LOG_KEEP,
    DEFAULT_REQUEST_LOG_MAX_BYTES, DEFAULT_REQUEST_LOG_PATH, DEFAULT_SAVE_RETRIES,
    DEFAULT_SAVE_RETRY_DELAY_MS, DEFAULT_SKIP_SAVE_ON_SELF_RESTORE,
    DEFAULT_SKIP_SAVE_SIMILARITY_TH, DEFAULT_STARTUP_CLEANUP_KV, DEFAULT_STREAM_QUEUE_SIZE,
};

impl Config {
    /// Constructor for tests / programmatic use.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        backends: Vec<BackendConf>,
        words_per_block: usize,
        big_threshold_words: usize,
        lcp_th: f64,
        meta_dir: PathBuf,
        request_timeout: Duration,
        model_id: String,
        port: u16,
    ) -> Self {
        Self {
            backends,
            words_per_block,
            big_threshold_words,
            lcp_th,
            skip_save_on_self_restore: DEFAULT_SKIP_SAVE_ON_SELF_RESTORE,
            skip_save_similarity_th: DEFAULT_SKIP_SAVE_SIMILARITY_TH,
            meta_dir,
            meta_max: DEFAULT_META_MAX,
            startup_cleanup_kv: DEFAULT_STARTUP_CLEANUP_KV,
            slot_save_path: None,
            kv_cleanup_interval_secs: DEFAULT_KV_CLEANUP_INTERVAL_SECS,
            max_chain_kept_depth: DEFAULT_MAX_CHAIN_KEPT_DEPTH,
            request_timeout,
            model_id,
            api_key: None,
            port,
            log_level: DEFAULT_LOG_LEVEL.to_string(),
            stream_queue_size: DEFAULT_STREAM_QUEUE_SIZE,
            coalesce_requests: false,
            slot_routing_policy: RoutingPolicy::default(),
            plugins: None,
            prefilter_blocklist: Vec::new(),
            prefilter_case_insensitive: DEFAULT_PREFILTER_CASE_INSENSITIVE,
            prefilter_result_cache_dir: None,
            prefilter_result_cache_ttl_secs: DEFAULT_PREFILTER_RESULT_CACHE_TTL_SECS,
            save_retries: DEFAULT_SAVE_RETRIES,
            save_retry_delay_ms: DEFAULT_SAVE_RETRY_DELAY_MS,
            request_log_enabled: false,
            request_log_path: PathBuf::from(DEFAULT_REQUEST_LOG_PATH),
            request_log_max_bytes: DEFAULT_REQUEST_LOG_MAX_BYTES,
            request_log_keep: DEFAULT_REQUEST_LOG_KEEP,
            request_log_fields: Vec::new(),
            request_payload_dir: None,
            accounting_dir: None,
            accounting_queue_size: DEFAULT_ACCOUNTING_QUEUE_SIZE,
            identity_file: None,
            identity_import_file: None,
            pd_disaggregation: DEFAULT_PD_DISAGGREGATION,
            pd_decode_mode: PdDecodeMode::default(),
            pd_prefill_max_tokens: DEFAULT_PD_PREFILL_MAX_TOKENS,
        }
    }

    /// Override the LRU meta-file bound (`META_MAX`).
    pub fn with_meta_max(mut self, meta_max: usize) -> Self {
        self.meta_max = meta_max;
        self
    }

    /// Override the startup orphan-KV cleanup flag
    /// (`STARTUP_CLEANUP_KV`).
    pub fn with_startup_cleanup_kv(mut self, on: bool) -> Self {
        self.startup_cleanup_kv = on;
        self
    }

    /// Override the periodic KV cleanup interval in seconds
    /// (`KV_CLEANUP_INTERVAL_SECS`; `0` disables the background task).
    pub fn with_kv_cleanup_interval_secs(mut self, secs: u64) -> Self {
        self.kv_cleanup_interval_secs = secs;
        self
    }

    /// Override the periodic cleanup's max chain kept depth
    /// (`MAX_CHAIN_KEPT_DEPTH`; `0` disables the chain-depth rule).
    pub fn with_max_chain_kept_depth(mut self, depth: usize) -> Self {
        self.max_chain_kept_depth = depth;
        self
    }

    /// Override the concurrent-request coalescing flag
    /// (`COALESCE_REQUESTS`).
    pub fn with_coalesce_requests(mut self, on: bool) -> Self {
        self.coalesce_requests = on;
        self
    }

    /// Override the PD-disaggregation settings (`PD_DISAGGREGATION`,
    /// `PD_DECODE_MODE`, `PD_PREFILL_MAX_TOKENS`).
    pub fn with_pd(
        mut self,
        disaggregation: bool,
        mode: PdDecodeMode,
        prefill_max_tokens: usize,
    ) -> Self {
        self.pd_disaggregation = disaggregation;
        self.pd_decode_mode = mode;
        self.pd_prefill_max_tokens = prefill_max_tokens;
        self
    }

    /// Override the self-restore save-skip flag
    /// (`SKIP_SAVE_ON_SELF_RESTORE`).
    pub fn with_skip_save_on_self_restore(mut self, on: bool) -> Self {
        self.skip_save_on_self_restore = on;
        self
    }

    /// Override the similarity save-skip threshold
    /// (`SKIP_SAVE_SIMILARITY_TH`; `0` disables the rule).
    pub fn with_skip_save_similarity_th(mut self, th: f64) -> Self {
        self.skip_save_similarity_th = th;
        self
    }

    /// Override the slot routing policy (`SLOT_ROUTING_POLICY`).
    pub fn with_slot_routing_policy(mut self, policy: RoutingPolicy) -> Self {
        self.slot_routing_policy = policy;
        self
    }

    /// Override the plugin spec list (`PLUGINS`); when set, the prefilter
    /// plugins are loaded from this JSON array and the legacy
    /// `PREFILTER_*` settings are ignored.
    pub fn with_plugins(mut self, plugins: Option<String>) -> Self {
        self.plugins = plugins;
        self
    }

    /// Override the stream queue capacity (`STREAM_QUEUE_SIZE`); values
    /// below 1 are clamped to 1.
    pub fn with_stream_queue_size(mut self, size: usize) -> Self {
        self.stream_queue_size = size.max(1);
        self
    }

    /// Override the prefilter blocklist (`PREFILTER_BLOCKLIST`).
    pub fn with_prefilter_blocklist(mut self, keywords: Vec<String>) -> Self {
        self.prefilter_blocklist = keywords;
        self
    }

    /// Override the prefilter case-sensitivity flag
    /// (`PREFILTER_CASE_INSENSITIVE`).
    pub fn with_prefilter_case_insensitive(mut self, on: bool) -> Self {
        self.prefilter_case_insensitive = on;
        self
    }

    /// Override the result-cache directory (`PREFILTER_RESULT_CACHE_DIR`);
    /// `None` disables the result cache (the default).
    pub fn with_prefilter_result_cache_dir(mut self, dir: Option<PathBuf>) -> Self {
        self.prefilter_result_cache_dir = dir;
        self
    }

    /// Override the per-entry result-cache expiry in seconds
    /// (`PREFILTER_RESULT_CACHE_TTL`; `0` = entries never expire).
    pub fn with_prefilter_result_cache_ttl_secs(mut self, secs: f64) -> Self {
        self.prefilter_result_cache_ttl_secs = secs.max(0.0);
        self
    }

    /// Enable the request log (`REQUEST_LOG`) with the given file settings
    /// (`fields` is an ordered subset of the known XLF field names;
    /// `None` = all of them).
    pub fn with_request_log(
        mut self,
        path: PathBuf,
        max_bytes: u64,
        keep: usize,
        fields: Option<Vec<String>>,
    ) -> Self {
        self.request_log_enabled = true;
        self.request_log_path = path;
        self.request_log_max_bytes = max_bytes;
        self.request_log_keep = keep;
        self.request_log_fields = fields.unwrap_or_default();
        self
    }

    /// Enable the request payload log (`REQUEST_PAYLOAD_DIR`) with the
    /// given directory; `None` disables it (the default).
    pub fn with_request_payload_dir(mut self, dir: Option<PathBuf>) -> Self {
        self.request_payload_dir = dir;
        self
    }

    /// Enable the usage accounting spool (`ACCOUNTING_DIR`) with the
    /// given directory and bounded hand-off queue capacity (clamped to
    /// >= 1); `None` disables it (the default).
    pub fn with_accounting(mut self, dir: Option<PathBuf>, queue_size: usize) -> Self {
        self.accounting_dir = dir;
        self.accounting_queue_size = queue_size.max(1);
        self
    }

    /// `--slot-save-path` directories known to the proxy, used to remove
    /// KV files when meta files are pruned: the per-backend
    /// `slot_save_path` entries, or — when none of them is set — the
    /// single-backend `SLOT_SAVE_PATH` value.
    pub fn slot_save_dirs(&self) -> Vec<&std::path::Path> {
        let mut dirs: Vec<&std::path::Path> = self
            .backends
            .iter()
            .filter_map(|b| b.slot_save_path.as_ref().map(|s| s.as_ref()))
            .collect();
        if dirs.is_empty()
            && let Some(p) = &self.slot_save_path
        {
            dirs.push(p);
        }
        dirs
    }

    /// Whether model-aware routing is enabled: at least one backend and
    /// `model_id` set on every backend (mixed set/unset is a config
    /// validation error — see [`Config::validate_backends`]). When
    /// enabled, the request's `model` must match a backend's `model_id`
    /// (case-insensitive) or the request is rejected with `404`;
    /// requests only run on matching backends, and the KV cache files for
    /// a model are named `{lowercase(model_id)}_{key}` (the model id in
    /// the cache key hash and in the meta files is lowercased too, so
    /// case variants of one model share the same key).
    pub fn model_routing_enabled(&self) -> bool {
        !self.backends.is_empty() && self.backends.iter().all(|b| model_id_set(&b.model_id))
    }

    /// The distinct backend `model_id`s in order of first appearance
    /// (advertisable model list for `GET /v1/models` when model-aware
    /// routing is enabled; empty otherwise).
    pub fn available_model_ids(&self) -> Vec<&str> {
        let mut out: Vec<&str> = Vec::new();
        for b in &self.backends {
            if let Some(m) = b.model_id.as_deref().filter(|m| !m.trim().is_empty())
                && !out.iter().any(|x| x.eq_ignore_ascii_case(m))
            {
                out.push(m);
            }
        }
        out
    }

    /// Validate the backend list: the per-backend `model_id` must be
    /// all-or-nothing — set on every backend or on none. Mixed set/unset
    /// is an error (it would leave backends that can never match a
    /// request, silently dead). Called at startup; `Err` names the
    /// offending entries.
    pub fn validate_backends(&self) -> Result<(), String> {
        if self.backends.is_empty() {
            return Ok(());
        }
        let set: Vec<usize> = self
            .backends
            .iter()
            .enumerate()
            .filter(|(_, b)| model_id_set(&b.model_id))
            .map(|(i, _)| i)
            .collect();
        if !set.is_empty() && set.len() != self.backends.len() {
            let missing: Vec<String> = self
                .backends
                .iter()
                .enumerate()
                .filter(|(i, _)| !set.contains(i))
                .map(|(i, b)| format!("#{} ({})", i, b.url))
                .collect();
            return Err(format!(
                "BACKENDS model_id must be set on every backend or on none — \
                 set on #{} ({}), missing on {}",
                set.iter()
                    .map(|i| i.to_string())
                    .collect::<Vec<_>>()
                    .join(", #"),
                self.backends[set[0]]
                    .model_id
                    .as_deref()
                    .unwrap_or_default(),
                missing.join(", ")
            ));
        }
        // PD role / kv_cache consistency (§5.1 of docs/pd-disaggregation.md):
        // a `role: decode` backend must be kv-capable — it can never run a
        // decode task without KV save/restore, so that combination is a
        // startup error naming the offending entry (all-or-nothing, like
        // model_id). A `both`/`prefill` backend with `kv_cache: false` is
        // only a warning: it simply drops out of the PD pools and stays on
        // the fused/fallback path (so existing `kv_cache: false` setups
        // keep working).
        for (i, b) in self.backends.iter().enumerate() {
            if b.role == BackendRole::Decode && !b.kv_cache {
                return Err(format!(
                    "BACKENDS[{}] ({}) has role 'decode' but kv_cache=false — a decode backend requires kv_cache=true",
                    i, b.url
                ));
            }
            if !b.kv_cache && b.role != BackendRole::Decode {
                tracing::warn!(
                    "BACKENDS[{}] ({}) has role '{}' with kv_cache=false — it is excluded from the PD pools (fused/fallback only)",
                    i,
                    b.url,
                    b.role.as_str()
                );
            }
        }
        // PD enabled but no KV-capable backend: every request will fall back
        // to the fused path (harmless, but almost certainly a misconfig).
        if self.pd_disaggregation && !self.backends.iter().any(|b| b.kv_cache) {
            tracing::warn!(
                "PD disaggregation enabled but no backend has kv_cache=true — every request will fall back to the fused path"
            );
        }
        Ok(())
    }
}
