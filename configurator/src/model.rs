//! Configuration model for `lpcache-config`.
//!
//! A TOML-friendly mirror of the `lpcache` env/flag settings
//! (see `lpcache/src/config.rs` and `PARAMETERS.md` in the workspace root).
//! Every field maps 1:1 to an `lpcache` environment variable; defaults are
//! taken from the `lpcache::config` constants so the two never drift apart.
//!
//! The on-disk file layout:
//!
//! ```toml
//! [proxy]        PORT / MODEL_ID / LOG_LEVEL / REQUEST_TIMEOUT /
//!                STREAM_QUEUE_SIZE / COALESCE_REQUESTS /
//!                SLOT_ROUTING_POLICY / LLAMA_API_KEY
//! [[backend]]    one entry per backend (BACKENDS when >1, LLAMA_URL /
//!                N_SLOTS / SLOT_SAVE_PATH for a single backend; per-backend
//!                `role` tags a backend for PD pooling)
//! [kv_cache]     WORDS_PER_BLOCK / BIG_THRESHOLD_WORDS / LCP_TH /
//!                SKIP_SAVE_SIMILARITY_TH / META_DIR /
//!                META_MAX / KV_CLEANUP_INTERVAL_SECS / MAX_CHAIN_KEPT_DEPTH /
//!                SLOT_SAVE_PATH / SAVE_RETRIES / SAVE_RETRY_DELAY_MS
//! [pd]           PD_DISAGGREGATION / PD_DECODE_MODE / PD_PREFILL_MAX_TOKENS
//! [prefilter]    PREFILTER_BLOCKLIST / PREFILTER_CASE_INSENSITIVE /
//!                PREFILTER_RESULT_CACHE_DIR / PREFILTER_RESULT_CACHE_TTL
//! [request_log]  REQUEST_LOG / REQUEST_LOG_PATH / REQUEST_LOG_MAX_BYTES /
//!                REQUEST_LOG_KEEP / REQUEST_LOG_FIELDS
//! [payload_log]  REQUEST_PAYLOAD_DIR
//! [plugins]      PLUGINS (raw JSON array of plugin specs)
//! ```

use serde::{Deserialize, Serialize};
use std::fmt::Write;
use std::path::Path;

/// Default configuration file name (resolved against the CWD).
pub const DEFAULT_CONFIG_FILE: &str = "lpcache.config.toml";

/// The full lpcache configuration, in TOML serialization order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct LpcacheConfig {
    pub proxy: ProxyConfig,
    /// TOML array-of-tables section name is `[[backend]]`.
    #[serde(rename = "backend", default)]
    pub backends: Vec<BackendEntry>,
    pub kv_cache: KvCacheConfig,
    pub pd: PdConfig,
    pub prefilter: PrefilterConfig,
    pub request_log: RequestLogConfig,
    pub payload_log: PayloadLogConfig,
    pub plugins: PluginsConfig,
}

/// One llama.cpp backend (an entry of the `BACKENDS` JSON array, or the
/// `LLAMA_URL` / `N_SLOTS` / `SLOT_SAVE_PATH` fallback for a single one).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BackendEntry {
    /// Backend base URL (`BACKENDS[].url` / `LLAMA_URL`).
    pub url: String,
    /// Slot count — must match the backend's `-np/--parallel`.
    pub n_slots: usize,
    /// The backend's `--slot-save-path` dir (`""` = none).
    pub slot_save_path: String,
    /// KV cache save/restore support (`false` for llama-server < 1.05.40).
    pub kv_cache: bool,
    /// The model id this backend serves (`BACKENDS[].model_id`, `""` = none).
    /// All-or-nothing across backends (see [`LpcacheConfig::validate`]):
    /// when set on every backend, the proxy routes requests by the requested
    /// `model` (unknown model → `404`) and names the KV cache files
    /// `{lowercase(model_id)}_{key}`.
    pub model_id: String,
    /// The PD role of this backend (`BACKENDS[].role`: `both` / `prefill` /
    /// `decode`). Default `both`, so a stock setup is unchanged. A `decode`
    /// backend must keep `kv_cache` on (the proxy refuses to start
    /// otherwise); a non-decode backend with `kv_cache: false` only drops
    /// out of the PD pools and stays on the fused/fallback path.
    pub role: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ProxyConfig {
    /// `PORT`: proxy listen port.
    pub port: u16,
    /// `MODEL_ID`: model id advertised by `GET /v1/models`.
    pub model_id: String,
    /// `LOG_LEVEL`: TRACE..ERROR (`RUST_LOG` overrides at runtime).
    pub log_level: String,
    /// `REQUEST_TIMEOUT`: per-request timeout to the backend, seconds.
    pub request_timeout_secs: f64,
    /// `STREAM_QUEUE_SIZE`: per-request SSE channel capacity (>= 1).
    pub stream_queue_size: usize,
    /// `COALESCE_REQUESTS`: group concurrent same-key requests.
    pub coalesce_requests: bool,
    /// `SLOT_ROUTING_POLICY`: the slot pick policy (`lru` = free
    /// never-used slots first, then least recently used; `key_affinity` =
    /// before those tiers, prefer an idle slot already running the
    /// request's KV restore key).
    pub slot_routing_policy: String,
    /// `LLAMA_API_KEY`: sent to the backend as `Authorization: Bearer <key>`
    /// (`""` = no auth header).
    pub api_key: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct KvCacheConfig {
    /// `WORDS_PER_BLOCK`: words per SHA256 hash block.
    pub words_per_block: usize,
    /// `BIG_THRESHOLD_WORDS`: word count above which a request is "big".
    pub big_threshold_words: usize,
    /// `LCP_TH`: min. shared-block ratio (0..1) for a restore candidate.
    pub lcp_th: f64,
    /// `SKIP_SAVE_SIMILARITY_TH`: block-similarity threshold (0..1); when
    /// `> 0`, a big request that successfully restored from a candidate
    /// whose shared block prefix covers at least this fraction of the
    /// request's own blocks skips the post-request KV save + meta write
    /// (limiting KV save API calls). `0` = disabled.
    pub skip_save_similarity_th: f64,
    /// `META_DIR`: meta file directory (relative to the proxy's CWD).
    pub meta_dir: String,
    /// `META_MAX`: LRU bound on meta files kept (`0` = unlimited).
    pub meta_max: usize,
    /// `KV_CLEANUP_INTERVAL_SECS`: seconds between periodic KV cache + meta
    /// cleanup rounds (`0` = the background task is disabled).
    pub kv_cleanup_interval_secs: u64,
    /// `MAX_CHAIN_KEPT_DEPTH`: newest keys kept per conversation
    /// prefix-chain by the periodic cleanup (`0` = disabled).
    pub max_chain_kept_depth: usize,
    /// `SLOT_SAVE_PATH`: backend `--slot-save-path` dir, single-backend
    /// fallback only (`""` = none; with multiple backends use the
    /// per-backend `slot_save_path`).
    pub slot_save_path: String,
    /// `SAVE_RETRIES`: retries after a failed KV cache save (`0` = none).
    pub save_retries: usize,
    /// `SAVE_RETRY_DELAY_MS`: delay between save retry attempts.
    pub save_retry_delay_ms: u64,
}

/// The PD (prefill/decode) disaggregation section (`[pd]` in TOML).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PdConfig {
    /// `PD_DISAGGREGATION`: when `true`, big requests may be split into a
    /// prefill task + a decode task routed to (possibly different) slots.
    pub disaggregation: bool,
    /// `PD_DECODE_MODE`: decode placement (`fused` | `sticky` | `disagg`).
    pub decode_mode: String,
    /// `PD_PREFILL_MAX_TOKENS`: `max_tokens` bound of the prefill task's
    /// bounded chat call (`0` = the request's own `max_tokens`).
    pub prefill_max_tokens: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PrefilterConfig {
    /// `PREFILTER_BLOCKLIST`: keywords; matching requests are rejected with
    /// 400 before any slot/backend work (`[]` = no keyword prefilter).
    pub blocklist: Vec<String>,
    /// `PREFILTER_CASE_INSENSITIVE`: case-insensitive keyword matching.
    pub case_insensitive: bool,
    /// `PREFILTER_RESULT_CACHE_DIR`: result-cache dir (`""` = disabled).
    pub result_cache_dir: String,
    /// `PREFILTER_RESULT_CACHE_TTL`: per-entry expiry seconds (`0` = never).
    pub result_cache_ttl_secs: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct RequestLogConfig {
    /// `REQUEST_LOG`: enable the W3C-XLF request log.
    pub enabled: bool,
    /// `REQUEST_LOG_PATH`: log file location (relative to the proxy's CWD).
    pub path: String,
    /// `REQUEST_LOG_MAX_BYTES`: rotation threshold (`0` = no rotation).
    pub max_bytes: u64,
    /// `REQUEST_LOG_KEEP`: rotated generations retained (`0` = keep all).
    pub keep: usize,
    /// `REQUEST_LOG_FIELDS`: ordered subset of XLF fields (`[]` = all 41).
    pub fields: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PayloadLogConfig {
    /// `REQUEST_PAYLOAD_DIR`: dir for one file per chat-request payload
    /// (`""` = disabled).
    pub dir: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PluginsConfig {
    /// `PLUGINS`: raw JSON array of plugin specs
    /// (`[{"name": "...", "params": {...}}]`). When non-empty, the
    /// `[prefilter]` section above is ignored by the proxy.
    pub json: String,
}

impl Default for BackendEntry {
    fn default() -> Self {
        Self {
            url: lpcache::config::DEFAULT_BACKEND_URL.to_string(),
            n_slots: lpcache::config::DEFAULT_N_SLOTS,
            slot_save_path: String::new(),
            kv_cache: true,
            model_id: String::new(),
            role: lpcache::config::BackendRole::Both.as_str().to_string(),
        }
    }
}

impl Default for ProxyConfig {
    fn default() -> Self {
        Self {
            port: lpcache::config::DEFAULT_PORT,
            model_id: lpcache::config::DEFAULT_MODEL_ID.to_string(),
            log_level: lpcache::config::DEFAULT_LOG_LEVEL.to_string(),
            request_timeout_secs: lpcache::config::DEFAULT_REQUEST_TIMEOUT_SECS,
            stream_queue_size: lpcache::config::DEFAULT_STREAM_QUEUE_SIZE,
            coalesce_requests: false,
            slot_routing_policy: lpcache::config::RoutingPolicy::default()
                .as_str()
                .to_string(),
            api_key: String::new(),
        }
    }
}

impl Default for KvCacheConfig {
    fn default() -> Self {
        Self {
            words_per_block: lpcache::config::DEFAULT_WORDS_PER_BLOCK,
            big_threshold_words: lpcache::config::DEFAULT_BIG_THRESHOLD_WORDS,
            lcp_th: lpcache::config::DEFAULT_LCP_TH,
            skip_save_similarity_th: lpcache::config::DEFAULT_SKIP_SAVE_SIMILARITY_TH,
            meta_dir: lpcache::config::DEFAULT_META_DIR.to_string(),
            meta_max: lpcache::config::DEFAULT_META_MAX,
            kv_cleanup_interval_secs: lpcache::config::DEFAULT_KV_CLEANUP_INTERVAL_SECS,
            max_chain_kept_depth: lpcache::config::DEFAULT_MAX_CHAIN_KEPT_DEPTH,
            slot_save_path: String::new(),
            save_retries: lpcache::config::DEFAULT_SAVE_RETRIES,
            save_retry_delay_ms: lpcache::config::DEFAULT_SAVE_RETRY_DELAY_MS,
        }
    }
}

impl Default for PdConfig {
    fn default() -> Self {
        Self {
            disaggregation: lpcache::config::DEFAULT_PD_DISAGGREGATION,
            decode_mode: lpcache::config::PdDecodeMode::default()
                .as_str()
                .to_string(),
            prefill_max_tokens: lpcache::config::DEFAULT_PD_PREFILL_MAX_TOKENS,
        }
    }
}

impl Default for PrefilterConfig {
    fn default() -> Self {
        Self {
            blocklist: Vec::new(),
            case_insensitive: lpcache::config::DEFAULT_PREFILTER_CASE_INSENSITIVE,
            result_cache_dir: String::new(),
            result_cache_ttl_secs: lpcache::config::DEFAULT_PREFILTER_RESULT_CACHE_TTL_SECS,
        }
    }
}

impl Default for RequestLogConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            path: lpcache::config::DEFAULT_REQUEST_LOG_PATH.to_string(),
            max_bytes: lpcache::config::DEFAULT_REQUEST_LOG_MAX_BYTES,
            keep: lpcache::config::DEFAULT_REQUEST_LOG_KEEP,
            fields: Vec::new(),
        }
    }
}

impl Default for LpcacheConfig {
    fn default() -> Self {
        Self {
            proxy: ProxyConfig::default(),
            backends: vec![BackendEntry::default()],
            kv_cache: KvCacheConfig::default(),
            pd: PdConfig::default(),
            prefilter: PrefilterConfig::default(),
            request_log: RequestLogConfig::default(),
            payload_log: PayloadLogConfig::default(),
            plugins: PluginsConfig::default(),
        }
    }
}

impl LpcacheConfig {
    /// `(errors, warnings)` for the current configuration. Errors mean the
    /// proxy would misbehave or refuse to start; warnings usually indicate
    /// a mismatch with the backend's flags.
    pub fn validate(&self) -> (Vec<String>, Vec<String>) {
        let mut errors = Vec::new();
        let mut warnings = Vec::new();

        if self.backends.is_empty() {
            errors.push("no backends configured — add at least one [[backend]]".into());
        }
        for (i, be) in self.backends.iter().enumerate() {
            let n = i + 1;
            if be.url.trim().is_empty() {
                errors.push(format!("backend {n}: url is empty"));
            } else if !be.url.starts_with("http://") && !be.url.starts_with("https://") {
                errors.push(format!(
                    "backend {n}: url {:?} must start with http:// or https://",
                    be.url
                ));
            }
            if be.n_slots == 0 {
                errors.push(format!("backend {n}: n_slots must be >= 1 (got 0)"));
            }
            if be.kv_cache && be.slot_save_path.trim().is_empty() {
                warnings.push(format!(
                    "backend {n} ({}): kv_cache is enabled but no slot_save_path is set — \
                     KV save/restore needs the backend's --slot-save-path dir",
                    be.url
                ));
            }
            let role = be.role.trim().to_ascii_lowercase();
            match role.as_str() {
                "both" | "prefill" | "decode" => {}
                other => errors.push(format!(
                    "backend {n}: role {other:?} is not one of both / prefill / decode"
                )),
            }
            if role == "decode" && !be.kv_cache {
                errors.push(format!(
                    "backend {n} ({}): role 'decode' requires kv_cache=true — \
                     a decode backend must be KV-capable",
                    be.url
                ));
            }
            if !be.kv_cache && role != "decode" {
                warnings.push(format!(
                    "backend {n} ({}): role '{role}' with kv_cache=false — excluded from \
                     the PD pools (fused/fallback only)",
                    be.url
                ));
            }
        }
        // The per-backend model_id is all-or-nothing (a mixed set would
        // leave backends that can never match a request — the proxy itself
        // refuses to start with one).
        let with_model: Vec<usize> = self
            .backends
            .iter()
            .enumerate()
            .filter(|(_, b)| !b.model_id.trim().is_empty())
            .map(|(i, _)| i + 1)
            .collect();
        if !with_model.is_empty() && with_model.len() != self.backends.len() {
            let missing: Vec<String> = (1..=self.backends.len())
                .filter(|n| !with_model.contains(n))
                .map(|n| n.to_string())
                .collect();
            errors.push(format!(
                "backend model_id must be set on every backend or on none — \
                 set on {}, missing on {}",
                with_model
                    .iter()
                    .map(|n| n.to_string())
                    .collect::<Vec<_>>()
                    .join(", "),
                missing.join(", ")
            ));
        }

        if self.proxy.port == 0 {
            errors.push("proxy.port must be in 1..=65535".into());
        }
        if !matches!(
            self.proxy.log_level.to_ascii_uppercase().as_str(),
            "TRACE" | "DEBUG" | "INFO" | "WARN" | "ERROR" | "OFF"
        ) {
            warnings.push(format!(
                "proxy.log_level {:?} is not one of TRACE/DEBUG/INFO/WARN/ERROR/OFF",
                self.proxy.log_level
            ));
        }
        if self.proxy.request_timeout_secs <= 0.0 {
            errors.push("proxy.request_timeout_secs must be > 0".into());
        }
        if self.proxy.stream_queue_size == 0 {
            errors.push("proxy.stream_queue_size must be >= 1 (0 is not representable)".into());
        }
        if !matches!(
            self.proxy.slot_routing_policy.to_ascii_lowercase().as_str(),
            "lru" | "key_affinity" | "key-affinity"
        ) {
            warnings.push(format!(
                "proxy.slot_routing_policy {:?} is not one of lru / key_affinity — \
                 the proxy would log a warning and fall back to lru",
                self.proxy.slot_routing_policy
            ));
        }

        if self.kv_cache.words_per_block == 0 {
            errors.push("kv_cache.words_per_block must be >= 1".into());
        }
        if !(0.0..=1.0).contains(&self.kv_cache.lcp_th) {
            errors.push(format!(
                "kv_cache.lcp_th {} must be in 0..=1",
                self.kv_cache.lcp_th
            ));
        }
        if !(0.0..=1.0).contains(&self.kv_cache.skip_save_similarity_th) {
            errors.push(format!(
                "kv_cache.skip_save_similarity_th {} must be in 0..=1",
                self.kv_cache.skip_save_similarity_th
            ));
        }
        if self.kv_cache.meta_dir.trim().is_empty() {
            warnings
                .push("kv_cache.meta_dir is empty — the proxy would not store meta files".into());
        }
        if self.backends.len() > 1 && !self.kv_cache.slot_save_path.trim().is_empty() {
            warnings.push(
                "kv_cache.slot_save_path is set, but with multiple backends the \
                 per-backend slot_save_path values are used instead"
                    .into(),
            );
        }
        if self.kv_cache.save_retry_delay_ms == 0 && self.kv_cache.save_retries > 0 {
            warnings.push(
                "kv_cache.save_retries > 0 but save_retry_delay_ms is 0 — \
                 retries are back-to-back"
                    .into(),
            );
        }
        if !matches!(
            self.pd.decode_mode.trim().to_ascii_lowercase().as_str(),
            "fused" | "sticky" | "disagg"
        ) {
            warnings.push(format!(
                "pd.decode_mode {:?} is not one of fused / sticky / disagg — \
                 the proxy would log a warning and fall back to sticky",
                self.pd.decode_mode
            ));
        }
        if self.pd.disaggregation && !self.backends.iter().any(|b| b.kv_cache) {
            warnings.push(
                "pd.disaggregation is on but no backend has kv_cache=true — \
                 every request will fall back to the fused path"
                    .into(),
            );
        }

        if self.prefilter.result_cache_ttl_secs < 0.0 {
            errors.push("prefilter.result_cache_ttl_secs must be >= 0".into());
        }

        // PLUGINS (when set) takes precedence over the [prefilter] section.
        if !self.plugins.json.trim().is_empty() {
            // Full plugin-aware validation: names, required params, types,
            // enums, ranges, nested chain filters (see `plugin_schema`).
            let (pe, pw) = crate::plugin_schema::validate_plugins(&self.plugins.json);
            errors.extend(pe);
            warnings.extend(pw);
        } else {
            if self.prefilter.result_cache_dir.trim().is_empty()
                && self.prefilter.blocklist.is_empty()
            {
                // nothing to warn about — no prefilter configured (the default)
            }
            if !self.prefilter.result_cache_dir.trim().is_empty()
                && self.prefilter.result_cache_ttl_secs == 0.0
            {
                warnings.push(
                    "prefilter.result_cache_ttl_secs is 0 — cached results never expire".into(),
                );
            }
        }

        (errors, warnings)
    }

    /// The compact `BACKENDS` JSON array for this configuration (defaults
    /// omitted: `slot_save_path` only when set, `kv_cache` only when false,
    /// `model_id` only when set).
    pub fn backends_json(&self) -> String {
        let arr: Vec<serde_json::Value> = self
            .backends
            .iter()
            .map(|be| {
                let mut o = serde_json::json!({
                    "url": be.url,
                    "n_slots": be.n_slots,
                });
                if !be.slot_save_path.trim().is_empty() {
                    o["slot_save_path"] = serde_json::json!(be.slot_save_path);
                }
                if !be.kv_cache {
                    o["kv_cache"] = serde_json::json!(false);
                }
                if !be.model_id.trim().is_empty() {
                    o["model_id"] = serde_json::json!(be.model_id.trim());
                }
                if !be.role.trim().is_empty() && !be.role.trim().eq_ignore_ascii_case("both") {
                    o["role"] = serde_json::json!(be.role.trim());
                }
                o
            })
            .collect();
        serde_json::to_string(&arr).unwrap_or_default()
    }

    /// The effective lpcache environment variables, in export order:
    /// `(section, KEY, value)`.
    pub fn env_pairs(&self) -> Vec<(&'static str, String, String)> {
        let mut v: Vec<(&'static str, String, String)> = Vec::new();
        let p = &self.proxy;
        v.push(("proxy", "PORT".into(), p.port.to_string()));
        v.push(("proxy", "MODEL_ID".into(), p.model_id.clone()));
        v.push(("proxy", "LOG_LEVEL".into(), p.log_level.to_uppercase()));
        v.push((
            "proxy",
            "REQUEST_TIMEOUT".into(),
            fmt_num(p.request_timeout_secs),
        ));
        v.push((
            "proxy",
            "STREAM_QUEUE_SIZE".into(),
            p.stream_queue_size.to_string(),
        ));
        v.push((
            "proxy",
            "COALESCE_REQUESTS".into(),
            p.coalesce_requests.to_string(),
        ));
        v.push((
            "proxy",
            "SLOT_ROUTING_POLICY".into(),
            p.slot_routing_policy.clone(),
        ));
        if !p.api_key.trim().is_empty() {
            v.push(("proxy", "LLAMA_API_KEY".into(), p.api_key.clone()));
        }

        let k = &self.kv_cache;
        if self.backends.len() == 1 {
            let be = &self.backends[0];
            v.push(("backend", "LLAMA_URL".into(), be.url.clone()));
            v.push(("backend", "N_SLOTS".into(), be.n_slots.to_string()));
            let save = if be.slot_save_path.trim().is_empty() {
                k.slot_save_path.trim().to_string()
            } else {
                be.slot_save_path.clone()
            };
            if !save.is_empty() {
                v.push(("backend", "SLOT_SAVE_PATH".into(), save));
            }
        } else if !self.backends.is_empty() {
            v.push(("backend", "BACKENDS".into(), self.backends_json()));
        }
        v.push((
            "kv cache",
            "WORDS_PER_BLOCK".into(),
            k.words_per_block.to_string(),
        ));
        v.push((
            "kv cache",
            "BIG_THRESHOLD_WORDS".into(),
            k.big_threshold_words.to_string(),
        ));
        v.push(("kv cache", "LCP_TH".into(), fmt_num(k.lcp_th)));
        v.push((
            "kv cache",
            "SKIP_SAVE_SIMILARITY_TH".into(),
            fmt_num(k.skip_save_similarity_th),
        ));
        v.push(("kv cache", "META_DIR".into(), k.meta_dir.clone()));
        v.push(("kv cache", "META_MAX".into(), k.meta_max.to_string()));
        v.push((
            "kv cache",
            "KV_CLEANUP_INTERVAL_SECS".into(),
            k.kv_cleanup_interval_secs.to_string(),
        ));
        v.push((
            "kv cache",
            "MAX_CHAIN_KEPT_DEPTH".into(),
            k.max_chain_kept_depth.to_string(),
        ));
        v.push((
            "kv cache",
            "SAVE_RETRIES".into(),
            k.save_retries.to_string(),
        ));
        v.push((
            "kv cache",
            "SAVE_RETRY_DELAY_MS".into(),
            k.save_retry_delay_ms.to_string(),
        ));
        let pd = &self.pd;
        v.push((
            "pd",
            "PD_DISAGGREGATION".into(),
            pd.disaggregation.to_string(),
        ));
        v.push((
            "pd",
            "PD_DECODE_MODE".into(),
            pd.decode_mode.trim().to_string(),
        ));
        v.push((
            "pd",
            "PD_PREFILL_MAX_TOKENS".into(),
            pd.prefill_max_tokens.to_string(),
        ));

        let f = &self.prefilter;
        if self.plugins.json.trim().is_empty() {
            if !f.blocklist.is_empty() {
                v.push((
                    "prefilter",
                    "PREFILTER_BLOCKLIST".into(),
                    f.blocklist.join(","),
                ));
                v.push((
                    "prefilter",
                    "PREFILTER_CASE_INSENSITIVE".into(),
                    f.case_insensitive.to_string(),
                ));
            }
            if !f.result_cache_dir.trim().is_empty() {
                v.push((
                    "prefilter",
                    "PREFILTER_RESULT_CACHE_DIR".into(),
                    f.result_cache_dir.clone(),
                ));
                v.push((
                    "prefilter",
                    "PREFILTER_RESULT_CACHE_TTL".into(),
                    fmt_num(f.result_cache_ttl_secs),
                ));
            }
        }

        let r = &self.request_log;
        if r.enabled {
            v.push(("request log", "REQUEST_LOG".into(), "true".into()));
            v.push(("request log", "REQUEST_LOG_PATH".into(), r.path.clone()));
            v.push((
                "request log",
                "REQUEST_LOG_MAX_BYTES".into(),
                r.max_bytes.to_string(),
            ));
            v.push(("request log", "REQUEST_LOG_KEEP".into(), r.keep.to_string()));
            if !r.fields.is_empty() {
                v.push((
                    "request log",
                    "REQUEST_LOG_FIELDS".into(),
                    r.fields.join(","),
                ));
            }
        }

        let pl = &self.payload_log;
        if !pl.dir.trim().is_empty() {
            v.push((
                "payload log",
                "REQUEST_PAYLOAD_DIR".into(),
                pl.dir.trim().to_string(),
            ));
        }

        if !self.plugins.json.trim().is_empty() {
            v.push((
                "plugins",
                "PLUGINS".into(),
                self.plugins.json.trim().to_string(),
            ));
        }
        v
    }

    /// The effective `lpcache` command-line flags (every setting explicit,
    /// flag names exactly as in `lpcache --help`), as `"<flag> <value>"`
    /// pairs.
    pub fn cli_args(&self) -> Vec<String> {
        let p = &self.proxy;
        let k = &self.kv_cache;
        let mut a: Vec<String> = vec![
            format!("--port {}", p.port),
            format!("--model-id {}", p.model_id),
            format!("--log-level {}", p.log_level.to_uppercase()),
            format!("--request-timeout {}", fmt_num(p.request_timeout_secs)),
            format!("--stream-queue-size {}", p.stream_queue_size),
            format!("--coalesce-requests {}", p.coalesce_requests),
            format!("--slot-routing-policy {}", p.slot_routing_policy),
        ];
        if !p.api_key.trim().is_empty() {
            a.push(format!("--api-key {}", p.api_key));
        }
        if self.backends.len() == 1 {
            let be = &self.backends[0];
            a.push(format!("--llama-url {}", be.url));
            a.push(format!("--n-slots {}", be.n_slots));
            let save = if be.slot_save_path.trim().is_empty() {
                k.slot_save_path.trim().to_string()
            } else {
                be.slot_save_path.clone()
            };
            if !save.is_empty() {
                a.push(format!("--slot-save-path {}", save));
            }
        } else if !self.backends.is_empty() {
            a.push(format!("--backends {}", self.backends_json()));
        }
        a.push(format!("--words-per-block {}", k.words_per_block));
        a.push(format!("--big-threshold-words {}", k.big_threshold_words));
        a.push(format!("--lcp-th {}", fmt_num(k.lcp_th)));
        a.push(format!(
            "--skip-save-similarity-th {}",
            fmt_num(k.skip_save_similarity_th)
        ));
        a.push(format!("--meta-dir {}", k.meta_dir));
        a.push(format!("--meta-max {}", k.meta_max));
        a.push(format!(
            "--kv-cleanup-interval-secs {}",
            k.kv_cleanup_interval_secs
        ));
        a.push(format!("--max-chain-kept-depth {}", k.max_chain_kept_depth));
        a.push(format!("--save-retries {}", k.save_retries));
        a.push(format!("--save-retry-delay-ms {}", k.save_retry_delay_ms));
        let pd = &self.pd;
        a.push(format!("--pd-disaggregation {}", pd.disaggregation));
        a.push(format!("--pd-decode-mode {}", pd.decode_mode.trim()));
        a.push(format!("--pd-prefill-max-tokens {}", pd.prefill_max_tokens));
        let f = &self.prefilter;
        if self.plugins.json.trim().is_empty() {
            if !f.blocklist.is_empty() {
                a.push(format!("--prefilter-blocklist {}", f.blocklist.join(",")));
                a.push(format!(
                    "--prefilter-case-insensitive {}",
                    f.case_insensitive
                ));
            }
            if !f.result_cache_dir.trim().is_empty() {
                a.push(format!(
                    "--prefilter-result-cache-dir {}",
                    f.result_cache_dir
                ));
                a.push(format!(
                    "--prefilter-result-cache-ttl {}",
                    fmt_num(f.result_cache_ttl_secs)
                ));
            }
        }
        let r = &self.request_log;
        if r.enabled {
            a.push("--request-log true".into());
            a.push(format!("--request-log-path {}", r.path));
            a.push(format!("--request-log-max-bytes {}", r.max_bytes));
            a.push(format!("--request-log-keep {}", r.keep));
            if !r.fields.is_empty() {
                a.push(format!("--request-log-fields {}", r.fields.join(",")));
            }
        }
        let pl = &self.payload_log;
        if !pl.dir.trim().is_empty() {
            a.push(format!("--request-payload-dir {}", pl.dir.trim()));
        }
        if !self.plugins.json.trim().is_empty() {
            a.push(format!("--plugins {}", self.plugins.json.trim()));
        }
        a
    }

    /// Human-readable dump (used by `lpcache-config show`).
    pub fn show(&self, source: &str) -> String {
        let (errors, warnings) = self.validate();
        let mut s = String::new();
        let _ = writeln!(s, "lpcache configuration — {source}\n");
        let p = &self.proxy;
        let _ = writeln!(s, "  [proxy]");
        let _ = writeln!(s, "  port                   {}", p.port);
        let _ = writeln!(s, "  model_id               {}", p.model_id);
        let _ = writeln!(s, "  log_level              {}", p.log_level);
        let _ = writeln!(
            s,
            "  request_timeout_secs   {}",
            fmt_num(p.request_timeout_secs)
        );
        let _ = writeln!(s, "  stream_queue_size      {}", p.stream_queue_size);
        let _ = writeln!(s, "  coalesce_requests      {}", p.coalesce_requests);
        let _ = writeln!(s, "  slot_routing_policy    {}", p.slot_routing_policy);
        let _ = writeln!(
            s,
            "  api_key                {}",
            if p.api_key.trim().is_empty() {
                "(none)"
            } else {
                "********"
            }
        );
        let _ = writeln!(s, "\n  [backends]  ({})", self.backends.len());
        for (i, be) in self.backends.iter().enumerate() {
            let save = if be.slot_save_path.trim().is_empty() {
                "(none)"
            } else {
                be.slot_save_path.as_str()
            };
            let _ = writeln!(
                s,
                "  {}. {}  slots={}  kv_cache={}  role={}  model_id={}  slot_save_path={}",
                i + 1,
                be.url,
                be.n_slots,
                be.kv_cache,
                be.role,
                if be.model_id.trim().is_empty() {
                    "(none)"
                } else {
                    be.model_id.as_str()
                },
                save
            );
        }
        let k = &self.kv_cache;
        let _ = writeln!(s, "\n  [kv_cache]");
        let _ = writeln!(s, "  words_per_block        {}", k.words_per_block);
        let _ = writeln!(s, "  big_threshold_words    {}", k.big_threshold_words);
        let _ = writeln!(s, "  lcp_th                 {}", fmt_num(k.lcp_th));
        let _ = writeln!(
            s,
            "  skip_save_similarity_th {}",
            fmt_num(k.skip_save_similarity_th)
        );
        let _ = writeln!(s, "  meta_dir               {}", k.meta_dir);
        let _ = writeln!(
            s,
            "  meta_max               {}{}",
            k.meta_max,
            if k.meta_max == 0 { " (unlimited)" } else { "" }
        );
        let _ = writeln!(
            s,
            "  kv_cleanup_interval_secs {}{}",
            k.kv_cleanup_interval_secs,
            if k.kv_cleanup_interval_secs == 0 {
                " (disabled)"
            } else {
                ""
            }
        );
        let _ = writeln!(
            s,
            "  max_chain_kept_depth   {}{}",
            k.max_chain_kept_depth,
            if k.max_chain_kept_depth == 0 {
                " (disabled)"
            } else {
                ""
            }
        );
        let _ = writeln!(
            s,
            "  slot_save_path         {}",
            if k.slot_save_path.trim().is_empty() {
                "(none)"
            } else {
                k.slot_save_path.as_str()
            }
        );
        let _ = writeln!(s, "  save_retries           {}", k.save_retries);
        let _ = writeln!(s, "  save_retry_delay_ms    {}", k.save_retry_delay_ms);
        let pd = &self.pd;
        let _ = writeln!(s, "\n  [pd]");
        let _ = writeln!(s, "  disaggregation         {}", pd.disaggregation);
        let _ = writeln!(s, "  decode_mode            {}", pd.decode_mode);
        let _ = writeln!(s, "  prefill_max_tokens     {}", pd.prefill_max_tokens);
        let f = &self.prefilter;
        let _ = writeln!(s, "\n  [prefilter]");
        let blocklist = if f.blocklist.is_empty() {
            "(none)".to_string()
        } else {
            f.blocklist.join(", ")
        };
        let _ = writeln!(s, "  blocklist              {}", blocklist);
        let _ = writeln!(s, "  case_insensitive       {}", f.case_insensitive);
        let _ = writeln!(
            s,
            "  result_cache_dir       {}",
            if f.result_cache_dir.trim().is_empty() {
                "(disabled)"
            } else {
                f.result_cache_dir.as_str()
            }
        );
        let _ = writeln!(
            s,
            "  result_cache_ttl_secs  {}",
            fmt_num(f.result_cache_ttl_secs)
        );
        let r = &self.request_log;
        let _ = writeln!(s, "\n  [request_log]");
        if r.enabled {
            let _ = writeln!(s, "  enabled                true");
            let _ = writeln!(s, "  path                   {}", r.path);
            let _ = writeln!(s, "  max_bytes              {}", r.max_bytes);
            let _ = writeln!(s, "  keep                   {}", r.keep);
            let fields = if r.fields.is_empty() {
                "(all)".to_string()
            } else {
                r.fields.join(", ")
            };
            let _ = writeln!(s, "  fields                 {}", fields);
        } else {
            let _ = writeln!(s, "  enabled                false");
        }
        let pl = &self.payload_log;
        let _ = writeln!(s, "\n  [payload_log]");
        if pl.dir.trim().is_empty() {
            let _ = writeln!(s, "  dir                    (disabled)");
        } else {
            let _ = writeln!(s, "  dir                    {}", pl.dir);
        }
        let _ = writeln!(s, "\n  [plugins]");
        let _ = writeln!(
            s,
            "  json                   {}",
            if self.plugins.json.trim().is_empty() {
                "(none — synthesized from the prefilter settings)"
            } else {
                self.plugins.json.trim()
            }
        );
        if errors.is_empty() && warnings.is_empty() {
            let _ = writeln!(s, "\n  validation: OK");
        } else {
            for e in &errors {
                let _ = writeln!(s, "  validation error:  {e}");
            }
            for w in &warnings {
                let _ = writeln!(s, "  validation warning: {w}");
            }
        }
        s
    }

    /// Get a dot-separated key (`proxy.port`, `kv_cache.lcp_th`, ...).
    /// Vector fields are returned comma-joined; `None` for unknown keys.
    pub fn get_key(&self, key: &str) -> Option<String> {
        match key {
            "proxy.port" => Some(self.proxy.port.to_string()),
            "proxy.model_id" => Some(self.proxy.model_id.clone()),
            "proxy.log_level" => Some(self.proxy.log_level.clone()),
            "proxy.request_timeout_secs" => Some(fmt_num(self.proxy.request_timeout_secs)),
            "proxy.stream_queue_size" => Some(self.proxy.stream_queue_size.to_string()),
            "proxy.coalesce_requests" => Some(self.proxy.coalesce_requests.to_string()),
            "proxy.slot_routing_policy" => Some(self.proxy.slot_routing_policy.clone()),
            "proxy.api_key" => Some(self.proxy.api_key.clone()),
            "kv_cache.words_per_block" => Some(self.kv_cache.words_per_block.to_string()),
            "kv_cache.big_threshold_words" => Some(self.kv_cache.big_threshold_words.to_string()),
            "kv_cache.lcp_th" => Some(fmt_num(self.kv_cache.lcp_th)),
            "kv_cache.skip_save_similarity_th" => {
                Some(fmt_num(self.kv_cache.skip_save_similarity_th))
            }
            "kv_cache.meta_dir" => Some(self.kv_cache.meta_dir.clone()),
            "kv_cache.meta_max" => Some(self.kv_cache.meta_max.to_string()),
            "kv_cache.kv_cleanup_interval_secs" => {
                Some(self.kv_cache.kv_cleanup_interval_secs.to_string())
            }
            "kv_cache.max_chain_kept_depth" => Some(self.kv_cache.max_chain_kept_depth.to_string()),
            "kv_cache.slot_save_path" => Some(self.kv_cache.slot_save_path.clone()),
            "kv_cache.save_retries" => Some(self.kv_cache.save_retries.to_string()),
            "kv_cache.save_retry_delay_ms" => Some(self.kv_cache.save_retry_delay_ms.to_string()),
            "pd.disaggregation" => Some(self.pd.disaggregation.to_string()),
            "pd.decode_mode" => Some(self.pd.decode_mode.clone()),
            "pd.prefill_max_tokens" => Some(self.pd.prefill_max_tokens.to_string()),
            "prefilter.blocklist" => Some(self.prefilter.blocklist.join(",")),
            "prefilter.case_insensitive" => Some(self.prefilter.case_insensitive.to_string()),
            "prefilter.result_cache_dir" => Some(self.prefilter.result_cache_dir.clone()),
            "prefilter.result_cache_ttl_secs" => {
                Some(fmt_num(self.prefilter.result_cache_ttl_secs))
            }
            "request_log.enabled" => Some(self.request_log.enabled.to_string()),
            "request_log.path" => Some(self.request_log.path.clone()),
            "request_log.max_bytes" => Some(self.request_log.max_bytes.to_string()),
            "request_log.keep" => Some(self.request_log.keep.to_string()),
            "request_log.fields" => Some(self.request_log.fields.join(",")),
            "payload_log.dir" => Some(self.payload_log.dir.clone()),
            "plugins.json" => Some(self.plugins.json.clone()),
            _ => None,
        }
    }

    /// All valid dot-separated keys, in order.
    pub fn keys() -> &'static [&'static str] {
        &[
            "proxy.port",
            "proxy.model_id",
            "proxy.log_level",
            "proxy.request_timeout_secs",
            "proxy.stream_queue_size",
            "proxy.coalesce_requests",
            "proxy.slot_routing_policy",
            "proxy.api_key",
            "kv_cache.words_per_block",
            "kv_cache.big_threshold_words",
            "kv_cache.lcp_th",
            "kv_cache.skip_save_similarity_th",
            "kv_cache.meta_dir",
            "kv_cache.meta_max",
            "kv_cache.kv_cleanup_interval_secs",
            "kv_cache.max_chain_kept_depth",
            "kv_cache.slot_save_path",
            "kv_cache.save_retries",
            "kv_cache.save_retry_delay_ms",
            "pd.disaggregation",
            "pd.decode_mode",
            "pd.prefill_max_tokens",
            "prefilter.blocklist",
            "prefilter.case_insensitive",
            "prefilter.result_cache_dir",
            "prefilter.result_cache_ttl_secs",
            "request_log.enabled",
            "request_log.path",
            "request_log.max_bytes",
            "request_log.keep",
            "request_log.fields",
            "payload_log.dir",
            "plugins.json",
        ]
    }

    /// Set a dot-separated key from its string value; `Err` naming the key
    /// when the value does not parse (or the key is unknown).
    pub fn set_key(&mut self, key: &str, value: &str) -> Result<(), String> {
        let set_bool = |field: &mut bool, v: &str, k: &str| -> Result<(), String> {
            let v = v.trim().to_ascii_lowercase();
            match v.as_str() {
                "true" | "1" | "yes" | "on" => {
                    *field = true;
                    Ok(())
                }
                "false" | "0" | "no" | "off" => {
                    *field = false;
                    Ok(())
                }
                _ => Err(format!("key {k}: {v:?} is not a boolean")),
            }
        };
        let set_list = |field: &mut Vec<String>, v: &str| {
            *field = v
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            Ok::<(), String>(())
        };
        match key {
            "proxy.port" => self.proxy.port = parse_u16(value, key)?,
            "proxy.model_id" => self.proxy.model_id = value.to_string(),
            "proxy.log_level" => self.proxy.log_level = value.to_uppercase(),
            "proxy.request_timeout_secs" => {
                self.proxy.request_timeout_secs = parse_f64(value, key)?
            }
            "proxy.stream_queue_size" => self.proxy.stream_queue_size = parse_usize(value, key)?,
            "proxy.coalesce_requests" => set_bool(&mut self.proxy.coalesce_requests, value, key)?,
            "proxy.slot_routing_policy" => {
                self.proxy.slot_routing_policy = value.trim().to_string()
            }
            "proxy.api_key" => self.proxy.api_key = value.to_string(),
            "kv_cache.words_per_block" => self.kv_cache.words_per_block = parse_usize(value, key)?,
            "kv_cache.big_threshold_words" => {
                self.kv_cache.big_threshold_words = parse_usize(value, key)?
            }
            "kv_cache.lcp_th" => self.kv_cache.lcp_th = parse_f64(value, key)?,
            "kv_cache.skip_save_similarity_th" => {
                self.kv_cache.skip_save_similarity_th = parse_f64(value, key)?
            }
            "kv_cache.meta_dir" => self.kv_cache.meta_dir = value.to_string(),
            "kv_cache.meta_max" => self.kv_cache.meta_max = parse_usize(value, key)?,
            "kv_cache.kv_cleanup_interval_secs" => {
                self.kv_cache.kv_cleanup_interval_secs = parse_u64(value, key)?
            }
            "kv_cache.max_chain_kept_depth" => {
                self.kv_cache.max_chain_kept_depth = parse_usize(value, key)?
            }
            "kv_cache.slot_save_path" => self.kv_cache.slot_save_path = value.to_string(),
            "kv_cache.save_retries" => self.kv_cache.save_retries = parse_usize(value, key)?,
            "kv_cache.save_retry_delay_ms" => {
                self.kv_cache.save_retry_delay_ms = parse_u64(value, key)?
            }
            "pd.disaggregation" => set_bool(&mut self.pd.disaggregation, value, key)?,
            "pd.decode_mode" => {
                let v = value.trim().to_ascii_lowercase();
                if lpcache::config::PdDecodeMode::parse(&v).is_none() {
                    return Err(format!(
                        "key {key}: {v:?} is not a mode (fused, sticky, disagg)"
                    ));
                }
                self.pd.decode_mode = v;
            }
            "pd.prefill_max_tokens" => self.pd.prefill_max_tokens = parse_usize(value, key)?,
            "prefilter.blocklist" => set_list(&mut self.prefilter.blocklist, value)?,
            "prefilter.case_insensitive" => {
                set_bool(&mut self.prefilter.case_insensitive, value, key)?
            }
            "prefilter.result_cache_dir" => self.prefilter.result_cache_dir = value.to_string(),
            "prefilter.result_cache_ttl_secs" => {
                self.prefilter.result_cache_ttl_secs = parse_f64(value, key)?
            }
            "request_log.enabled" => set_bool(&mut self.request_log.enabled, value, key)?,
            "request_log.path" => self.request_log.path = value.to_string(),
            "request_log.max_bytes" => self.request_log.max_bytes = parse_u64(value, key)?,
            "request_log.keep" => self.request_log.keep = parse_usize(value, key)?,
            "request_log.fields" => set_list(&mut self.request_log.fields, value)?,
            "payload_log.dir" => self.payload_log.dir = value.to_string(),
            "plugins.json" => self.plugins.json = value.to_string(),
            _ => {
                return Err(format!(
                    "unknown key {key:?} (valid keys: {})",
                    Self::keys().join(", ")
                ));
            }
        }
        Ok(())
    }
}

fn parse_u16(v: &str, key: &str) -> Result<u16, String> {
    v.trim()
        .parse::<u16>()
        .map_err(|_| format!("key {key}: {v:?} is not a valid port (1..=65535)"))
}
fn parse_usize(v: &str, key: &str) -> Result<usize, String> {
    v.trim()
        .parse::<usize>()
        .map_err(|_| format!("key {key}: {v:?} is not a non-negative integer"))
}
fn parse_u64(v: &str, key: &str) -> Result<u64, String> {
    v.trim()
        .parse::<u64>()
        .map_err(|_| format!("key {key}: {v:?} is not a non-negative integer"))
}
fn parse_f64(v: &str, key: &str) -> Result<f64, String> {
    v.trim()
        .parse::<f64>()
        .map_err(|_| format!("key {key}: {v:?} is not a number"))
}

/// Read a config from `path` (missing top-level sections fall back to the
/// defaults, matching `serde(default)`); `Err` on I/O or parse failure.
pub fn load(path: &Path) -> Result<LpcacheConfig, String> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    toml::from_str(&raw).map_err(|e| format!("{} is not valid TOML: {e}", path.display()))
}

/// Write the config as pretty-printed TOML to `path` (parent dirs created).
pub fn save(path: &Path, cfg: &LpcacheConfig) -> Result<(), String> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("cannot create {}: {e}", parent.display()))?;
    }
    let raw = toml::to_string_pretty(cfg).map_err(|e| format!("cannot serialize config: {e}"))?;
    std::fs::write(path, raw).map_err(|e| format!("cannot write {}: {e}", path.display()))
}

/// Format a float without a trailing `.0` when it is integral
/// (`600.0` → `600`, `0.1` → `0.1`), matching lpcache env expectations.
pub fn fmt_num(n: f64) -> String {
    if n.fract() == 0.0 && n.abs() < 9e15 {
        format!("{}", n as i64)
    } else {
        format!("{n}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_roundtrip() {
        let cfg = LpcacheConfig::default();
        let toml = toml::to_string_pretty(&cfg).unwrap();
        let back: LpcacheConfig = toml::from_str(&toml).unwrap();
        assert_eq!(back.proxy.port, 8081);
        assert_eq!(back.backends.len(), 1);
        assert_eq!(back.backends[0].url, lpcache::config::DEFAULT_BACKEND_URL);
        assert_eq!(back.kv_cache.lcp_th, lpcache::config::DEFAULT_LCP_TH);
        assert_eq!(
            back.kv_cache.skip_save_similarity_th,
            lpcache::config::DEFAULT_SKIP_SAVE_SIMILARITY_TH
        );
        let (errors, _) = cfg.validate();
        assert!(errors.is_empty(), "defaults must be valid: {errors:?}");
    }

    #[test]
    fn set_get_keys() {
        let mut cfg = LpcacheConfig::default();
        cfg.set_key("proxy.port", "9000").unwrap();
        assert_eq!(cfg.get_key("proxy.port").unwrap(), "9000");
        cfg.set_key("prefilter.blocklist", "foo, bar ,").unwrap();
        assert_eq!(cfg.get_key("prefilter.blocklist").unwrap(), "foo,bar");
        cfg.set_key("proxy.coalesce_requests", "yes").unwrap();
        assert_eq!(cfg.get_key("proxy.coalesce_requests").unwrap(), "true");
        cfg.set_key("proxy.slot_routing_policy", "key_affinity")
            .unwrap();
        assert_eq!(
            cfg.get_key("proxy.slot_routing_policy").unwrap(),
            "key_affinity"
        );
        assert!(cfg.set_key("nope.nope", "x").is_err());
        assert!(cfg.set_key("proxy.port", "nope").is_err());
    }

    #[test]
    fn env_pairs_single_backend() {
        let mut cfg = LpcacheConfig::default();
        cfg.proxy.api_key = "sekret".into();
        cfg.kv_cache.slot_save_path = "kvcache".into();
        cfg.prefilter.blocklist = vec!["bad".into()];
        let pairs = cfg.env_pairs();
        let get = |k: &str| {
            pairs
                .iter()
                .find(|(_, key, _)| key == k)
                .map(|(_, _, v)| v.clone())
        };
        assert_eq!(get("LLAMA_URL").as_deref(), Some("http://127.0.0.1:8000"));
        assert_eq!(get("N_SLOTS").as_deref(), Some("1"));
        assert_eq!(get("SLOT_SAVE_PATH").as_deref(), Some("kvcache"));
        assert_eq!(get("LLAMA_API_KEY").as_deref(), Some("sekret"));
        assert_eq!(get("SLOT_ROUTING_POLICY").as_deref(), Some("key_affinity"));
        assert_eq!(get("PREFILTER_BLOCKLIST").as_deref(), Some("bad"));
        assert!(get("BACKENDS").is_none());
        assert!(get("REQUEST_LOG").is_none());
        // payload logging off by default
        assert!(get("REQUEST_PAYLOAD_DIR").is_none());
        cfg.payload_log.dir = "/var/payloads".into();
        let get = |k: &str| {
            cfg.env_pairs()
                .iter()
                .find(|(_, key, _)| key == k)
                .map(|(_, _, v)| v.clone())
        };
        assert_eq!(get("REQUEST_PAYLOAD_DIR").as_deref(), Some("/var/payloads"));
    }

    #[test]
    fn env_pairs_multi_backend() {
        let mut cfg = LpcacheConfig::default();
        cfg.backends.push(BackendEntry {
            url: "http://10.0.0.2:8000".into(),
            n_slots: 2,
            slot_save_path: "/data/kv2".into(),
            kv_cache: false,
            model_id: String::new(),
            role: "both".into(),
        });
        let pairs = cfg.env_pairs();
        let get = |k: &str| {
            pairs
                .iter()
                .find(|(_, key, _)| key == k)
                .map(|(_, _, v)| v.clone())
        };
        assert!(get("LLAMA_URL").is_none());
        let backends = get("BACKENDS").unwrap();
        let v: serde_json::Value = serde_json::from_str(&backends).unwrap();
        assert_eq!(v.as_array().unwrap().len(), 2);
        assert_eq!(v[1]["kv_cache"], false);
        assert_eq!(v[1]["slot_save_path"], "/data/kv2");
        assert_eq!(v[0].get("kv_cache"), None, "default true must be omitted");
    }

    #[test]
    fn validation_catches_basics() {
        let mut cfg = LpcacheConfig::default();
        cfg.backends.clear();
        cfg.proxy.port = 0;
        cfg.kv_cache.lcp_th = 2.0;
        cfg.kv_cache.skip_save_similarity_th = 2.0;
        let (errors, _) = cfg.validate();
        assert!(errors.iter().any(|e| e.contains("no backends")));
        assert!(errors.iter().any(|e| e.contains("port")));
        assert!(errors.iter().any(|e| e.contains("lcp_th")));
        assert!(errors.iter().any(|e| e.contains("skip_save_similarity_th")));

        let mut cfg = LpcacheConfig::default();
        cfg.kv_cache.slot_save_path.clear();
        let (_, warnings) = cfg.validate();
        assert!(warnings.iter().any(|w| w.contains("slot_save_path")));

        let mut cfg = LpcacheConfig::default();
        cfg.proxy.slot_routing_policy = "round_robin".into();
        let (errors, warnings) = cfg.validate();
        assert!(errors.is_empty());
        assert!(warnings.iter().any(|w| w.contains("slot_routing_policy")));
    }

    #[test]
    fn cli_args_contain_known_flags() {
        let cfg = LpcacheConfig::default();
        let args = cfg.cli_args();
        assert!(args.contains(&"--port 8081".to_string()));
        assert!(args.contains(&"--llama-url http://127.0.0.1:8000".to_string()));
        assert!(args.contains(&"--coalesce-requests false".to_string()));
        assert!(args.contains(&"--slot-routing-policy key_affinity".to_string()));
        assert!(!args.iter().any(|a| a.starts_with("--request-log ")));
    }

    #[test]
    fn backend_model_id_all_or_nothing() {
        // none set -> valid (legacy mode)
        let mut cfg = LpcacheConfig::default();
        cfg.backends.push(BackendEntry::default());
        let (errors, _) = cfg.validate();
        assert!(errors.is_empty(), "unset everywhere is legacy: {errors:?}");

        // all set -> valid
        let mut cfg = LpcacheConfig::default();
        cfg.backends[0].model_id = "m1".into();
        let be2 = BackendEntry {
            model_id: "m2".into(),
            ..Default::default()
        };
        cfg.backends.push(be2);
        let (errors, _) = cfg.validate();
        assert!(errors.is_empty(), "set everywhere is enabled: {errors:?}");

        // mixed -> error naming the missing backend
        let mut cfg = LpcacheConfig::default();
        cfg.backends[0].model_id = "m1".into();
        cfg.backends.push(BackendEntry::default());
        let (errors, _) = cfg.validate();
        assert!(
            errors
                .iter()
                .any(|e| e.contains("model_id") && e.contains("missing on 2")),
            "{errors:?}"
        );

        // blank counts as unset
        let mut cfg = LpcacheConfig::default();
        cfg.backends[0].model_id = "m1".into();
        cfg.backends.push(BackendEntry {
            model_id: "   ".into(),
            ..Default::default()
        });
        let (errors, _) = cfg.validate();
        assert!(errors.iter().any(|e| e.contains("model_id")), "{errors:?}");
    }

    #[test]
    fn backends_json_includes_model_id_when_set() {
        let mut cfg = LpcacheConfig::default();
        let json = cfg.backends_json();
        assert!(
            !json.contains("model_id"),
            "default (empty) must be omitted: {json}"
        );
        cfg.backends[0].model_id = "Llama-3.2-1B".into();
        let json = cfg.backends_json();
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v[0]["model_id"], "Llama-3.2-1B");
    }

    #[test]
    fn show_lists_backend_model_id() {
        let mut cfg = LpcacheConfig::default();
        let s = cfg.show("test");
        assert!(s.contains("model_id=(none)"), "{s}");
        cfg.backends[0].model_id = "m1".into();
        let s = cfg.show("test");
        assert!(s.contains("model_id=m1"), "{s}");
    }

    #[test]
    fn pd_section_defaults_keys_and_export() {
        let cfg = LpcacheConfig::default();
        assert!(!cfg.pd.disaggregation);
        assert_eq!(cfg.pd.decode_mode, "sticky");
        assert_eq!(cfg.pd.prefill_max_tokens, 0);
        // an old file without [pd] falls back to the defaults
        let back: LpcacheConfig = toml::from_str("[proxy]\nport = 8081\n").unwrap();
        assert_eq!(back.pd, cfg.pd);
        let toml = toml::to_string_pretty(&cfg).unwrap();
        let back: LpcacheConfig = toml::from_str(&toml).unwrap();
        assert_eq!(back.pd, cfg.pd);

        let mut cfg = cfg;
        cfg.set_key("pd.disaggregation", "true").unwrap();
        cfg.set_key("pd.decode_mode", "DISAGG").unwrap();
        cfg.set_key("pd.prefill_max_tokens", "64").unwrap();
        assert_eq!(cfg.get_key("pd.disaggregation").as_deref(), Some("true"));
        assert_eq!(cfg.get_key("pd.decode_mode").as_deref(), Some("disagg"));
        assert_eq!(cfg.get_key("pd.prefill_max_tokens").as_deref(), Some("64"));
        assert!(cfg.set_key("pd.decode_mode", "nope").is_err());

        let pairs = cfg.env_pairs();
        let get = |k: &str| {
            pairs
                .iter()
                .find(|(_, key, _)| key == k)
                .map(|(_, _, v)| v.clone())
        };
        assert_eq!(get("PD_DISAGGREGATION").as_deref(), Some("true"));
        assert_eq!(get("PD_DECODE_MODE").as_deref(), Some("disagg"));
        assert_eq!(get("PD_PREFILL_MAX_TOKENS").as_deref(), Some("64"));
        let args = cfg.cli_args();
        assert!(args.contains(&"--pd-disaggregation true".to_string()));
        assert!(args.contains(&"--pd-decode-mode disagg".to_string()));
        assert!(args.contains(&"--pd-prefill-max-tokens 64".to_string()));
    }

    #[test]
    fn role_validation_and_export() {
        // decode + kv_cache=false is a startup error in the proxy
        let mut cfg = LpcacheConfig::default();
        cfg.backends[0].role = "decode".into();
        cfg.backends[0].kv_cache = false;
        let (errors, _) = cfg.validate();
        assert!(
            errors.iter().any(|e| e.contains("role 'decode'")),
            "{errors:?}"
        );

        // an unknown role name is an error
        let mut cfg = LpcacheConfig::default();
        cfg.backends[0].role = "prefill-er".into();
        let (errors, _) = cfg.validate();
        assert!(errors.iter().any(|e| e.contains("role")), "{errors:?}");

        // non-decode + kv_cache=false is only a warning (PD pools exclusion)
        let mut cfg = LpcacheConfig::default();
        cfg.backends[0].role = "prefill".into();
        cfg.backends[0].kv_cache = false;
        let (errors, warnings) = cfg.validate();
        assert!(errors.is_empty(), "{errors:?}");
        assert!(
            warnings.iter().any(|w| w.contains("PD pools")),
            "{warnings:?}"
        );

        // disaggregation on with no KV-capable backend warns about the
        // fused-path fallback
        let mut cfg = LpcacheConfig::default();
        cfg.pd.disaggregation = true;
        cfg.backends[0].kv_cache = false;
        let (_, warnings) = cfg.validate();
        assert!(
            warnings.iter().any(|w| w.contains("fused path")),
            "{warnings:?}"
        );

        // role omitted from BACKENDS json when both, present otherwise
        let mut cfg = LpcacheConfig::default();
        assert!(!cfg.backends_json().contains("role"));
        cfg.backends[0].role = "prefill".into();
        let v: serde_json::Value = serde_json::from_str(&cfg.backends_json()).unwrap();
        assert_eq!(v[0]["role"], "prefill");
    }
}
