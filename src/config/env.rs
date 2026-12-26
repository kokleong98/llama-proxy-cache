//! Environment loading: [`Config::from_env`] / [`Config::from_env_map`]
//! (the env-map parser — every setting with its default, warning and
//! falling back on bad values) and the typed env-var readers.

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use super::types::{BackendConf, BackendRole, Cli, Config, PdDecodeMode, RoutingPolicy};
use super::{
    DEFAULT_ACCOUNTING_QUEUE_SIZE, DEFAULT_BACKEND_URL, DEFAULT_BIG_THRESHOLD_WORDS,
    DEFAULT_KV_CLEANUP_INTERVAL_SECS, DEFAULT_LCP_TH, DEFAULT_LOG_LEVEL,
    DEFAULT_MAX_CHAIN_KEPT_DEPTH, DEFAULT_META_DIR, DEFAULT_META_MAX, DEFAULT_MODEL_ID,
    DEFAULT_N_SLOTS, DEFAULT_PD_DISAGGREGATION, DEFAULT_PD_PREFILL_MAX_TOKENS, DEFAULT_PORT,
    DEFAULT_PREFILTER_CASE_INSENSITIVE, DEFAULT_PREFILTER_RESULT_CACHE_TTL_SECS,
    DEFAULT_REQUEST_LOG_KEEP, DEFAULT_REQUEST_LOG_MAX_BYTES, DEFAULT_REQUEST_LOG_PATH,
    DEFAULT_REQUEST_TIMEOUT_SECS, DEFAULT_SAVE_RETRIES, DEFAULT_SAVE_RETRY_DELAY_MS,
    DEFAULT_SKIP_SAVE_ON_SELF_RESTORE, DEFAULT_SKIP_SAVE_SIMILARITY_TH, DEFAULT_STARTUP_CLEANUP_KV,
    DEFAULT_STREAM_QUEUE_SIZE, DEFAULT_WORDS_PER_BLOCK,
};

impl Config {
    /// Load configuration from the process environment (semantics of `config.py`).
    pub fn from_env() -> Self {
        let vars: HashMap<String, String> = std::env::vars().collect();
        Self::from_env_map(&vars)
    }

    /// Same as [`Config::from_env`], but from an explicit map (testable).
    pub fn from_env_map(vars: &HashMap<String, String>) -> Self {
        let backends = match vars.get("BACKENDS") {
            Some(raw) => match serde_json::from_str::<Vec<BackendConf>>(raw) {
                Ok(v) => v,
                Err(e) => {
                    tracing::warn!("BACKENDS parse failed, using no backends: {e}");
                    Vec::new()
                }
            },
            None => {
                let url = vars
                    .get("LLAMA_URL")
                    .cloned()
                    .unwrap_or_else(|| DEFAULT_BACKEND_URL.to_string());
                let n_slots = env_int(vars, "N_SLOTS", DEFAULT_N_SLOTS);
                vec![BackendConf {
                    url,
                    n_slots,
                    slot_save_path: None,
                    kv_cache: true,
                    model_id: None,
                    role: BackendRole::Both,
                }]
            }
        };
        let meta_dir = std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(
                vars.get("META_DIR")
                    .cloned()
                    .unwrap_or_else(|| DEFAULT_META_DIR.to_string()),
            );
        // Only meaningful for the single-backend fallback (like
        // LLAMA_URL/N_SLOTS); per-backend dirs come from the BACKENDS JSON.
        let slot_save_path = if vars.contains_key("BACKENDS") {
            None
        } else {
            vars.get("SLOT_SAVE_PATH").map(PathBuf::from)
        };
        // Blank/whitespace-only values are treated as unset (no header sent).
        let api_key = vars
            .get("LLAMA_API_KEY")
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());
        Self {
            backends,
            words_per_block: env_int(vars, "WORDS_PER_BLOCK", DEFAULT_WORDS_PER_BLOCK),
            big_threshold_words: env_int(vars, "BIG_THRESHOLD_WORDS", DEFAULT_BIG_THRESHOLD_WORDS),
            lcp_th: env_float(vars, "LCP_TH", DEFAULT_LCP_TH),
            skip_save_on_self_restore: env_bool(
                vars,
                "SKIP_SAVE_ON_SELF_RESTORE",
                DEFAULT_SKIP_SAVE_ON_SELF_RESTORE,
            ),
            skip_save_similarity_th: env_skip_save_similarity_th(vars),
            meta_dir,
            meta_max: env_int(vars, "META_MAX", DEFAULT_META_MAX),
            startup_cleanup_kv: env_bool(vars, "STARTUP_CLEANUP_KV", DEFAULT_STARTUP_CLEANUP_KV),
            slot_save_path,
            kv_cleanup_interval_secs: env_int(
                vars,
                "KV_CLEANUP_INTERVAL_SECS",
                DEFAULT_KV_CLEANUP_INTERVAL_SECS as usize,
            ) as u64,
            max_chain_kept_depth: env_int(
                vars,
                "MAX_CHAIN_KEPT_DEPTH",
                DEFAULT_MAX_CHAIN_KEPT_DEPTH,
            ),
            request_timeout: Duration::from_secs_f64(env_float(
                vars,
                "REQUEST_TIMEOUT",
                DEFAULT_REQUEST_TIMEOUT_SECS,
            )),
            model_id: vars
                .get("MODEL_ID")
                .cloned()
                .unwrap_or_else(|| DEFAULT_MODEL_ID.to_string()),
            api_key,
            port: env_int(vars, "PORT", DEFAULT_PORT as usize) as u16,
            log_level: vars
                .get("LOG_LEVEL")
                .cloned()
                .unwrap_or_else(|| DEFAULT_LOG_LEVEL.to_string()),
            stream_queue_size: env_stream_queue_size(vars),
            coalesce_requests: env_bool(vars, "COALESCE_REQUESTS", false),
            slot_routing_policy: env_routing_policy(vars),
            // Raw JSON array of plugin specs; parsed by `plugin_specs`.
            // Unset = synthesize the specs from the PREFILTER_* settings.
            plugins: vars.get("PLUGINS").cloned(),
            // Comma-separated keywords; empty entries dropped. Unset /
            // blank list = prefilter disabled.
            prefilter_blocklist: vars
                .get("PREFILTER_BLOCKLIST")
                .map(|raw| {
                    raw.split(',')
                        .map(|k| k.trim().to_string())
                        .filter(|k| !k.is_empty())
                        .collect()
                })
                .unwrap_or_default(),
            prefilter_case_insensitive: env_bool(
                vars,
                "PREFILTER_CASE_INSENSITIVE",
                DEFAULT_PREFILTER_CASE_INSENSITIVE,
            ),
            // Unset / blank dir = result cache disabled.
            prefilter_result_cache_dir: vars
                .get("PREFILTER_RESULT_CACHE_DIR")
                .map(|raw| raw.trim().to_string())
                .filter(|v| !v.is_empty())
                .map(PathBuf::from),
            prefilter_result_cache_ttl_secs: env_result_cache_ttl(vars),
            save_retries: env_int(vars, "SAVE_RETRIES", DEFAULT_SAVE_RETRIES),
            save_retry_delay_ms: env_int(
                vars,
                "SAVE_RETRY_DELAY_MS",
                DEFAULT_SAVE_RETRY_DELAY_MS as usize,
            ) as u64,
            request_log_enabled: env_bool(vars, "REQUEST_LOG", false),
            request_log_path: vars
                .get("REQUEST_LOG_PATH")
                .map(|raw| raw.trim().to_string())
                .filter(|v| !v.is_empty())
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from(DEFAULT_REQUEST_LOG_PATH)),
            request_log_max_bytes: env_int(
                vars,
                "REQUEST_LOG_MAX_BYTES",
                DEFAULT_REQUEST_LOG_MAX_BYTES as usize,
            ) as u64,
            request_log_keep: env_int(vars, "REQUEST_LOG_KEEP", DEFAULT_REQUEST_LOG_KEEP),
            request_log_fields: vars
                .get("REQUEST_LOG_FIELDS")
                .map(|raw| {
                    raw.split(',')
                        .map(|f| f.trim().to_string())
                        .filter(|f| !f.is_empty())
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default(),
            request_payload_dir: vars
                .get("REQUEST_PAYLOAD_DIR")
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
                .map(PathBuf::from),
            // Unset / blank dir = accounting disabled.
            accounting_dir: vars
                .get("ACCOUNTING_DIR")
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
                .map(PathBuf::from),
            accounting_queue_size: env_accounting_queue_size(vars),
            // Unset / blank file = identity checking disabled.
            identity_file: vars
                .get("LPCACHE_IDENTITY_FILE")
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
                .map(PathBuf::from),
            identity_import_file: vars
                .get("LPCACHE_IDENTITY_IMPORT_FILE")
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
                .map(PathBuf::from),
            pd_disaggregation: env_bool(vars, "PD_DISAGGREGATION", DEFAULT_PD_DISAGGREGATION),
            pd_decode_mode: env_pd_decode_mode(vars),
            pd_prefill_max_tokens: env_int(
                vars,
                "PD_PREFILL_MAX_TOKENS",
                DEFAULT_PD_PREFILL_MAX_TOKENS,
            ),
        }
    }

    /// Same as [`Config::from_env`], but with explicit command-line
    /// options layered on top: CLI > environment > built-in defaults.
    pub fn from_cli(cli: &Cli) -> Self {
        let base: HashMap<String, String> = std::env::vars().collect();
        Self::from_env_map(&cli.merged_env(&base))
    }
}

fn env_int(vars: &HashMap<String, String>, key: &str, default: usize) -> usize {
    match vars.get(key) {
        Some(v) => match v.trim().parse::<usize>() {
            Ok(n) => n,
            Err(_) => {
                tracing::warn!("env {key}={v:?} is not a non-negative integer, using {default}");
                default
            }
        },
        None => default,
    }
}

fn env_float(vars: &HashMap<String, String>, key: &str, default: f64) -> f64 {
    match vars.get(key) {
        Some(v) => match v.trim().parse::<f64>() {
            Ok(n) => n,
            Err(_) => {
                tracing::warn!("env {key}={v:?} is not a float, using {default}");
                default
            }
        },
        None => default,
    }
}

/// Parse `STREAM_QUEUE_SIZE` (the per-request SSE channel capacity): like
/// [`env_int`], but the value must be >= 1 — a channel capacity of 0 is not
/// representable, so `0` (as well as invalid values) falls back to the
/// default with a warning.
fn env_stream_queue_size(vars: &HashMap<String, String>) -> usize {
    let n = env_int(vars, "STREAM_QUEUE_SIZE", DEFAULT_STREAM_QUEUE_SIZE);
    if n == 0 {
        tracing::warn!(
            "env STREAM_QUEUE_SIZE=0 is not allowed (capacity must be >= 1), using {}",
            DEFAULT_STREAM_QUEUE_SIZE
        );
        DEFAULT_STREAM_QUEUE_SIZE
    } else {
        n
    }
}

/// Parse `ACCOUNTING_QUEUE_SIZE` (the bounded hand-off queue capacity of
/// the usage accounting spool): like [`env_int`], but the value must be
/// at least 1 — a queue capacity of 0 would drop every record, so `0`
/// (as well as invalid values) falls back to the default with a warning.
fn env_accounting_queue_size(vars: &HashMap<String, String>) -> usize {
    let n = env_int(vars, "ACCOUNTING_QUEUE_SIZE", DEFAULT_ACCOUNTING_QUEUE_SIZE);
    if n == 0 {
        tracing::warn!(
            "env ACCOUNTING_QUEUE_SIZE=0 is not allowed (capacity must be >= 1), using {}",
            DEFAULT_ACCOUNTING_QUEUE_SIZE
        );
        DEFAULT_ACCOUNTING_QUEUE_SIZE
    } else {
        n
    }
}

/// Parse `PREFILTER_RESULT_CACHE_TTL` (the per-entry result-cache expiry
/// in seconds, `0` = never expire): like [`env_float`], but negative
/// values fall back to the default with a warning.
fn env_result_cache_ttl(vars: &HashMap<String, String>) -> f64 {
    let n = env_float(
        vars,
        "PREFILTER_RESULT_CACHE_TTL",
        DEFAULT_PREFILTER_RESULT_CACHE_TTL_SECS,
    );
    if n < 0.0 {
        tracing::warn!(
            "env PREFILTER_RESULT_CACHE_TTL={n} is negative, using {DEFAULT_PREFILTER_RESULT_CACHE_TTL_SECS}"
        );
        DEFAULT_PREFILTER_RESULT_CACHE_TTL_SECS
    } else {
        n
    }
}

/// Parse `SKIP_SAVE_SIMILARITY_TH` (the block-similarity threshold of the
/// similarity save-skip rule): like [`env_float`], but values outside
/// `0..=1` fall back to the default with a warning (a similarity outside
/// that range is not expressible).
fn env_skip_save_similarity_th(vars: &HashMap<String, String>) -> f64 {
    let n = env_float(
        vars,
        "SKIP_SAVE_SIMILARITY_TH",
        DEFAULT_SKIP_SAVE_SIMILARITY_TH,
    );
    if !(0.0..=1.0).contains(&n) {
        tracing::warn!(
            "env SKIP_SAVE_SIMILARITY_TH={n} is outside 0..=1, using {DEFAULT_SKIP_SAVE_SIMILARITY_TH}"
        );
        DEFAULT_SKIP_SAVE_SIMILARITY_TH
    } else {
        n
    }
}

/// Parse a boolean env var (`1/true/yes/on` = true, `0/false/no/off` =
/// false; anything else warns and falls back to `default`).
fn env_bool(vars: &HashMap<String, String>, key: &str, default: bool) -> bool {
    match vars.get(key) {
        Some(v) => match v.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => true,
            "0" | "false" | "no" | "off" => false,
            other => {
                tracing::warn!("env {key}={other:?} is not a boolean, using {default}");
                default
            }
        },
        None => default,
    }
}

/// Parse a `SLOT_ROUTING_POLICY` value (`lru`, `key_affinity`;
/// case-insensitive, `key-affinity` accepted as an alias). Unknown values
/// log a warning and fall back to the default.
fn parse_routing_policy(v: &str) -> RoutingPolicy {
    match v.trim().to_ascii_lowercase().as_str() {
        "lru" => RoutingPolicy::Lru,
        "key_affinity" | "key-affinity" => RoutingPolicy::KeyAffinity,
        other => {
            let default = RoutingPolicy::default();
            tracing::warn!(
                "env SLOT_ROUTING_POLICY={other:?} is not a routing policy (lru, key_affinity), using {}",
                default.as_str()
            );
            default
        }
    }
}

/// `SLOT_ROUTING_POLICY` from env vars; unset = the default policy.
fn env_routing_policy(vars: &HashMap<String, String>) -> RoutingPolicy {
    match vars.get("SLOT_ROUTING_POLICY") {
        Some(v) => parse_routing_policy(v),
        None => RoutingPolicy::default(),
    }
}

/// `PD_DECODE_MODE` from env vars; unset = the default mode. Unknown values
/// log a warning and fall back to the default.
fn env_pd_decode_mode(vars: &HashMap<String, String>) -> PdDecodeMode {
    match vars.get("PD_DECODE_MODE") {
        Some(v) => match PdDecodeMode::parse(v) {
            Some(mode) => mode,
            None => {
                let default = PdDecodeMode::default();
                tracing::warn!(
                    "env PD_DECODE_MODE={v:?} is not a mode (fused, sticky, disagg), using {}",
                    default.as_str()
                );
                default
            }
        },
        None => PdDecodeMode::default(),
    }
}
