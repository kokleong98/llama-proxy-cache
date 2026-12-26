//! Command-line parsing: [`Cli::from_args`] / [`Cli::parse`] (the
//! dependency-free `--flag value` / `--flag=value` parser), the usage
//! text and the env-merge that layers the CLI overrides onto the process
//! environment (CLI > environment > built-in defaults).

use std::collections::HashMap;

use super::types::Cli;

impl Cli {
    /// Parse the process command line (everything after the program name).
    pub fn from_args() -> Result<Self, String> {
        Self::parse(std::env::args().skip(1))
    }

    /// Parse arguments (testable). Unknown flags and flags with a missing
    /// value are errors; when a flag is given twice, the last one wins.
    pub fn parse<I>(args: I) -> Result<Self, String>
    where
        I: IntoIterator,
        I::Item: AsRef<str>,
    {
        let mut cli = Cli::default();
        let mut it = args.into_iter();
        while let Some(raw) = it.next() {
            let arg = raw.as_ref();
            // `--flag=value` form; split on the first '=' only, so values
            // containing '=' survive.
            let (name, inline) = match arg.split_once('=') {
                Some((name, value)) if name.starts_with("--") => (name, Some(value)),
                _ => (arg, None),
            };
            if name == "-h" || name == "--help" {
                cli.help = true;
                continue;
            }
            if name == "-V" || name == "--version" {
                cli.version = true;
                continue;
            }
            let value = match inline {
                Some(v) => v.to_string(),
                None => match it.next() {
                    Some(next) => next.as_ref().to_string(),
                    None => return Err(format!("missing value for {name}")),
                },
            };
            match name {
                "--backends" => cli.backends = Some(value),
                "--llama-url" => cli.llama_url = Some(value),
                "--n-slots" => cli.n_slots = Some(value),
                "--words-per-block" => cli.words_per_block = Some(value),
                "--big-threshold-words" => cli.big_threshold_words = Some(value),
                "--lcp-th" => cli.lcp_th = Some(value),
                "--skip-save-on-self-restore" => cli.skip_save_on_self_restore = Some(value),
                "--skip-save-similarity-th" => cli.skip_save_similarity_th = Some(value),
                "--meta-dir" => cli.meta_dir = Some(value),
                "--meta-max" => cli.meta_max = Some(value),
                "--startup-cleanup-kv" => cli.startup_cleanup_kv = Some(value),
                "--kv-cleanup-interval-secs" => cli.kv_cleanup_interval_secs = Some(value),
                "--max-chain-kept-depth" => cli.max_chain_kept_depth = Some(value),
                "--slot-save-path" => cli.slot_save_path = Some(value),
                "--request-timeout" => cli.request_timeout = Some(value),
                "--model-id" => cli.model_id = Some(value),
                "--port" => cli.port = Some(value),
                "--api-key" => cli.api_key = Some(value),
                "--log-level" => cli.log_level = Some(value),
                "--stream-queue-size" => cli.stream_queue_size = Some(value),
                "--coalesce-requests" => cli.coalesce_requests = Some(value),
                "--slot-routing-policy" => cli.slot_routing_policy = Some(value),
                "--plugins" => cli.plugins = Some(value),
                "--prefilter-blocklist" => cli.prefilter_blocklist = Some(value),
                "--prefilter-case-insensitive" => cli.prefilter_case_insensitive = Some(value),
                "--prefilter-result-cache-dir" => cli.prefilter_result_cache_dir = Some(value),
                "--prefilter-result-cache-ttl" => cli.prefilter_result_cache_ttl = Some(value),
                "--save-retries" => cli.save_retries = Some(value),
                "--save-retry-delay-ms" => cli.save_retry_delay_ms = Some(value),
                "--request-log" => cli.request_log = Some(value),
                "--request-log-path" => cli.request_log_path = Some(value),
                "--request-log-max-bytes" => cli.request_log_max_bytes = Some(value),
                "--request-log-keep" => cli.request_log_keep = Some(value),
                "--request-log-fields" => cli.request_log_fields = Some(value),
                "--request-payload-dir" => cli.request_payload_dir = Some(value),
                "--accounting-dir" => cli.accounting_dir = Some(value),
                "--accounting-queue-size" => cli.accounting_queue_size = Some(value),
                "--identity-file" => cli.identity_file = Some(value),
                "--identity-import-file" => cli.identity_import_file = Some(value),
                "--pd-disaggregation" => cli.pd_disaggregation = Some(value),
                "--pd-decode-mode" => cli.pd_decode_mode = Some(value),
                "--pd-prefill-max-tokens" => cli.pd_prefill_max_tokens = Some(value),
                other => return Err(format!("unknown argument {other}")),
            }
        }
        Ok(cli)
    }

    /// `-h` / `--help` text.
    pub fn usage() -> &'static str {
        r#"Usage: lpcache [OPTIONS]

Every option maps to an environment variable of the same setting.
Explicit options take precedence over environment variables, which take
precedence over the built-in defaults.

Options:
  --backends <JSON>             BACKENDS             JSON array of backend objects: url, n_slots, slot_save_path, kv_cache, model_id (model_id is all-or-nothing across backends; when set, the request's model must match a backend's model_id (case-insensitive) or the request is a 404, and KV cache files are named {lowercase(model_id)}_{key})
  --llama-url <URL>             LLAMA_URL            single-backend fallback (default http://127.0.0.1:8000)
  --n-slots <N>                 N_SLOTS              slot count for the fallback backend (default 1)
  --words-per-block <N>         WORDS_PER_BLOCK      words per hash block (default 100)
  --big-threshold-words <N>     BIG_THRESHOLD_WORDS  word count making a request "big" (default 500)
  --lcp-th <F>                  LCP_TH               min. shared-block ratio 0..1 to restore a cache (default 0.1)
  --skip-save-on-self-restore <BOOL>  SKIP_SAVE_ON_SELF_RESTORE  skip the post-request KV save when the request successfully restored its own key (the file already holds that state; ratio-1.0 prefix matches still save) (default true)
  --skip-save-similarity-th <F>  SKIP_SAVE_SIMILARITY_TH  skip the post-request KV save of a restored big request when its block similarity to the restore candidate (the shared block prefix's share of the request's blocks) meets or exceeds this threshold 0..1 (limiting KV save API calls) (default 0.85; 0 = disabled)
  --meta-dir <PATH>             META_DIR             meta file dir (default ./kv_meta, relative to CWD)
  --meta-max <N>                META_MAX             max meta files kept; oldest pruned (default 10, 0 = unlimited)
  --startup-cleanup-kv <BOOL>   STARTUP_CLEANUP_KV   the startup meta scan also removes the orphan KV files of removed corrupt metas (default false; the corrupt meta files themselves are always removed)
  --kv-cleanup-interval-secs <SECS>  KV_CLEANUP_INTERVAL_SECS  seconds between periodic KV cache + meta cleanup rounds: per conversation prefix-chain, keep the newest MAX_CHAIN_KEPT_DEPTH keys (remove the older metas and their KV files) and re-enforce the META_MAX LRU bound (default 60; 0 = disabled)
  --max-chain-kept-depth <N>    MAX_CHAIN_KEPT_DEPTH  newest keys kept per conversation prefix-chain (a sequence of cached keys where each key's block list strictly extends the previous one's — successive turns of one conversation) by the periodic cleanup (default 2; 0 = disabled)
  --slot-save-path <PATH>       SLOT_SAVE_PATH       backend --slot-save-path dir (single-backend fallback)
  --request-timeout <SECS>      REQUEST_TIMEOUT      per-request timeout to the backend (default 600)
  --model-id <ID>               MODEL_ID             model id advertised by /v1/models (default llama.cpp)
  --port <PORT>                 PORT                 proxy listen port (default 8081)
  --api-key <KEY>               LLAMA_API_KEY        sent as Authorization: Bearer <KEY>
  --log-level <LEVEL>           LOG_LEVEL            TRACE..ERROR (default INFO; RUST_LOG overrides)
  --stream-queue-size <N>       STREAM_QUEUE_SIZE    per-request SSE channel capacity (default 16, must be >= 1)
  --coalesce-requests <BOOL>    COALESCE_REQUESTS    group concurrent same-key requests into one backend call (default false)
  --slot-routing-policy <POL>   SLOT_ROUTING_POLICY  slot pick policy: key_affinity (for a request with a KV restore key, prefer an idle slot already running that key so the restore is a no-op) or lru (free-first, then least recently used) (default key_affinity)
  --plugins <JSON>              PLUGINS              JSON array of plugin specs [{"name": "...", "params": {...}}] selecting the prefilter plugins (built-ins: keyword, chain, result_cache) plus optional request_log and dashboard plugins; when set, the legacy PREFILTER_* settings are ignored (default: synthesized from them)
  --prefilter-blocklist <LIST>  PREFILTER_BLOCKLIST  (legacy: keyword plugin) comma-separated keywords; matching requests are rejected (400) before the backend (default: disabled)
  --prefilter-case-insensitive <BOOL>  PREFILTER_CASE_INSENSITIVE  keyword matching is case-insensitive (default true)
  --prefilter-result-cache-dir <PATH>  PREFILTER_RESULT_CACHE_DIR  dir for cached backend results ({key}.json); when set, fresh same-key non-stream requests are answered from the cache before the backend (default: disabled)
  --prefilter-result-cache-ttl <SECS>  PREFILTER_RESULT_CACHE_TTL  cached-result expiry in seconds (default 300, 0 = never)
  --save-retries <N>            SAVE_RETRIES         retries after a failed KV cache save (backend 500 or other error) (default 3, 0 = no retry)
  --save-retry-delay-ms <MS>    SAVE_RETRY_DELAY_MS  delay in milliseconds between save retry attempts (default 1000)
  --request-log <BOOL>          REQUEST_LOG          write one W3C-XLF record per finished request to the request-log file (default false)
  --request-log-path <PATH>     REQUEST_LOG_PATH     request-log file location; relative paths resolve against the CWD (default lpcache-request.log)
  --request-log-max-bytes <N>   REQUEST_LOG_MAX_BYTES rotation threshold in bytes; the file is rotated when exceeded (default 10 MiB, 0 = no rotation)
  --request-log-keep <N>        REQUEST_LOG_KEEP     rotated generations retained (default 5, 0 = keep all)
  --request-log-fields <LIST>   REQUEST_LOG_FIELDS   comma-separated ordered subset of XLF field names (default: all fields)
  --request-payload-dir <PATH>  REQUEST_PAYLOAD_DIR  write each chat request's raw payload to a unique file in this directory as it arrives (relative paths resolve against the CWD, created at startup; default: disabled)
  --accounting-dir <PATH>       ACCOUNTING_DIR       append one compact JSONL usage record per finished request to the daily spool file in this directory (relative paths resolve against the CWD, created at startup; aggregated out-of-process by `lpcache-accountant`; default: disabled)
  --accounting-queue-size <N>   ACCOUNTING_QUEUE_SIZE  bounded hand-off queue capacity of the accounting spool (records beyond it are dropped and counted — accounting never blocks the request path; default 4096, must be >= 1)
  --identity-file <PATH>        LPCACHE_IDENTITY_FILE  authenticate callers against the pre-hashed API keys in this JSON file ({"identities": [{"id", "key_sha256", "tags"}]}): 401 without a valid `Authorization: Bearer <key>`; the check is a sha256 + hashmap probe (never blocks the request path); manage tenants via /_control/identity/{list,reload,add,remove} (default: disabled)
  --identity-import-file <PATH> LPCACHE_IDENTITY_IMPORT_FILE  bootstrap list of identities with raw or pre-hashed keys ({"identities": [{"id", "key" | "key_sha256", "tags"}]}): merged into the identity registry at startup (raw keys are hashed, never stored) and persisted to the identity file; requires --identity-file (default: none)
  --pd-disaggregation <BOOL>    PD_DISAGGREGATION    split big requests into prefill + decode tasks routed to (possibly different) slots (default false)
  --pd-decode-mode <MODE>       PD_DECODE_MODE       decode placement: fused | sticky | disagg (default sticky)
  --pd-prefill-max-tokens <N>   PD_PREFILL_MAX_TOKENS max_tokens bound of the prefill task's bounded chat call (default 0)
  -V, --version                 show version and exit
  -h, --help                    show this help and exit

Notes:
  * every option maps to an environment variable of the same setting;
    both --flag value and --flag=value are accepted
  * with BACKENDS set, LLAMA_URL / N_SLOTS / SLOT_SAVE_PATH are ignored —
    per-backend values in the JSON array win
  * BACKENDS model_id is all-or-nothing (every backend or none): when
    set, a request's model must match a backend's model_id
    (case-insensitive) or it is rejected with 404, requests only run on
    matching backends, GET /v1/models lists the distinct model ids, and
    KV cache files are named {lowercase(model_id)}_{key}; when unset
    (the default) routing is model-unaware and the cache key / KV file
    name use the model id the first backend reports
  * LLAMA_API_KEY is sent to the backend as "Authorization: Bearer <key>"
    (llama-server --api-key); a blank value means no auth
  * META_DIR and a relative SLOT_SAVE_PATH resolve against the CWD
  * invalid numeric/boolean values fall back to the default with a warning;
    booleans accept 1/true/yes/on and 0/false/no/off
  * META_MAX=0 disables pruning; a restore of a pruned key falls back to a
    full prefill
  * the periodic KV cleanup (KV_CLEANUP_INTERVAL_SECS, default 60; 0 =
    disabled) runs on a background task and never blocks request
    serving: per conversation prefix-chain (same-model keys where each
    key's block list strictly extends the previous one's) it removes the
    meta files — and the same-named KV files in the slot-save dirs — of
    every key older than the newest MAX_CHAIN_KEPT_DEPTH (default 2;
    0 = disabled), then re-enforces the META_MAX LRU bound; a later
    request for an evicted key falls back to a full prefill and re-saves
  * at startup, corrupt .meta.json files in META_DIR (unreadable or failing
    the meta schema) are removed; with STARTUP_CLEANUP_KV=1 the orphan KV
    files of the removed metas in the slot-save dirs are removed too
  * PREFILTER_BLOCKLIST is a comma-separated keyword list (surrounding
    whitespace ignored); when set, requests whose message contents contain
    any keyword are rejected with 400 before slot acquisition or backend
    dispatch; unset/blank = no prefilter
  * PREFILTER_RESULT_CACHE_DIR enables the result-cache prefilter: fresh
    (non-expired) same-key requests are answered with the previously
    cached backend result before any slot/backend work; fresh non-streaming
    results are stored as {dir}/{key}.json; streaming requests are never
    served from the cache; PREFILTER_RESULT_CACHE_TTL is the per-entry
    expiry in seconds (0 = never); when both PREFILTER_BLOCKLIST and the
    result cache are set, the blocklist runs first (reject wins over serve)
  * REQUEST_LOG=1 enables the built-in request_log plugin: each finished
    request (success, error, 400 block, abort or disconnect) appends one
    W3C-XLF record (header + space-separated values, missing values as -)
    to REQUEST_LOG_PATH; the file is size-rotated at REQUEST_LOG_MAX_BYTES
    (current becomes .1, older generations shift up, REQUEST_LOG_KEEP
    retained); REQUEST_LOG_FIELDS selects an ordered subset of fields
    (defaults to all W3C + lpcache-* pipeline fields); a request_log spec
    in PLUGINS takes precedence over the REQUEST_LOG_* settings
  * REQUEST_PAYLOAD_DIR enables the built-in payload_log plugin: each chat
    request's raw payload is written to
    {dir}/{seq:06}-{timestamp}-{key16}.json as it arrives (non-UTF-8
    payloads use .bin, key16 = first 16 hex chars of the KV cache key or
    "nokey") — before parsing, prefiltering or backend dispatch, so
    malformed and rejected requests are captured too; relative paths
    resolve against the CWD and the directory is created at startup; a
    payload_log spec in PLUGINS takes precedence
  * the backend should be started with matching llama-server flags:
    -np/--parallel (N_SLOTS), --api-key (LLAMA_API_KEY) and a
    --slot-save-path directory (SLOT_SAVE_PATH)
  * slot acquire timeout (300 s) and circuit-breaker cooldowns (5..60 s)
    are built-in behaviour, not configurable
"#
    }

    /// Effective setting map: `base` (usually the process environment)
    /// with every explicitly-set option layered on top.
    pub fn merged_env(&self, base: &HashMap<String, String>) -> HashMap<String, String> {
        let mut m = base.clone();
        let opts: &[(&str, &Option<String>)] = &[
            ("BACKENDS", &self.backends),
            ("LLAMA_URL", &self.llama_url),
            ("N_SLOTS", &self.n_slots),
            ("WORDS_PER_BLOCK", &self.words_per_block),
            ("BIG_THRESHOLD_WORDS", &self.big_threshold_words),
            ("LCP_TH", &self.lcp_th),
            ("SKIP_SAVE_ON_SELF_RESTORE", &self.skip_save_on_self_restore),
            ("SKIP_SAVE_SIMILARITY_TH", &self.skip_save_similarity_th),
            ("META_DIR", &self.meta_dir),
            ("META_MAX", &self.meta_max),
            ("STARTUP_CLEANUP_KV", &self.startup_cleanup_kv),
            ("KV_CLEANUP_INTERVAL_SECS", &self.kv_cleanup_interval_secs),
            ("MAX_CHAIN_KEPT_DEPTH", &self.max_chain_kept_depth),
            ("SLOT_SAVE_PATH", &self.slot_save_path),
            ("REQUEST_TIMEOUT", &self.request_timeout),
            ("MODEL_ID", &self.model_id),
            ("PORT", &self.port),
            ("LLAMA_API_KEY", &self.api_key),
            ("LOG_LEVEL", &self.log_level),
            ("STREAM_QUEUE_SIZE", &self.stream_queue_size),
            ("COALESCE_REQUESTS", &self.coalesce_requests),
            ("SLOT_ROUTING_POLICY", &self.slot_routing_policy),
            ("PLUGINS", &self.plugins),
            ("PREFILTER_BLOCKLIST", &self.prefilter_blocklist),
            (
                "PREFILTER_CASE_INSENSITIVE",
                &self.prefilter_case_insensitive,
            ),
            (
                "PREFILTER_RESULT_CACHE_DIR",
                &self.prefilter_result_cache_dir,
            ),
            (
                "PREFILTER_RESULT_CACHE_TTL",
                &self.prefilter_result_cache_ttl,
            ),
            ("SAVE_RETRIES", &self.save_retries),
            ("SAVE_RETRY_DELAY_MS", &self.save_retry_delay_ms),
            ("REQUEST_LOG", &self.request_log),
            ("REQUEST_LOG_PATH", &self.request_log_path),
            ("REQUEST_LOG_MAX_BYTES", &self.request_log_max_bytes),
            ("REQUEST_LOG_KEEP", &self.request_log_keep),
            ("REQUEST_LOG_FIELDS", &self.request_log_fields),
            ("REQUEST_PAYLOAD_DIR", &self.request_payload_dir),
            ("ACCOUNTING_DIR", &self.accounting_dir),
            ("ACCOUNTING_QUEUE_SIZE", &self.accounting_queue_size),
            ("LPCACHE_IDENTITY_FILE", &self.identity_file),
            ("LPCACHE_IDENTITY_IMPORT_FILE", &self.identity_import_file),
            ("PD_DISAGGREGATION", &self.pd_disaggregation),
            ("PD_DECODE_MODE", &self.pd_decode_mode),
            ("PD_PREFILL_MAX_TOKENS", &self.pd_prefill_max_tokens),
        ];
        for (env_name, value) in opts {
            if let Some(v) = value {
                m.insert(env_name.to_string(), v.clone());
            }
        }
        m
    }
}
