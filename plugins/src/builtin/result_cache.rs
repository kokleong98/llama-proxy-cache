//! `result_cache` plugin — file-based result cache + cached-result
//! prefilter adapter (+ optional post-serve cleanup).
//!
//! [`ResultCache`] stores completed non-streaming backend results (a JSON
//! response body plus its status code) on disk, one file per request KV
//! cache key, named after the KV cache file convention:
//! `{dir}/{lowercase(model_id)}_{key}.json` with a `stored_at` timestamp.
//! Legacy bare `{key}.json` entries (written before the model prefix
//! existed) are still read and migrated to the new name in place on first
//! access. Entries expire after the configured TTL; expired entries are
//! removed lazily on read (there is no background sweeper). Writes are
//! atomic (temp file + rename), so a concurrent reader never sees a torn
//! entry.
//!
//! [`CachedResultPrefilter`] is the prefilter side of the plugin: on a
//! fresh (non-expired) cache hit for the request's hash key it answers the
//! client with the cached backend result (`PrefilterDecision::Serve`) —
//! **no slot is acquired, no backend is called, no KV cache is
//! restored/saved, no meta file is written, and the request never leads or
//! joins a coalescing group**. By default streaming requests always pass
//! through (`Accept`): only non-streaming JSON results are cached, so a
//! `stream: true` request can never be answered from the cache. With
//! `cache_streaming` enabled, the plugin also (a) serves fresh entries to
//! streaming clients — the proxy converts the cached completion to SSE —
//! and (b) accepts aggregated streaming backend results (the proxy turns a
//! completed SSE stream into a non-streaming completion before storing it).
//! The proxy obtains the same cache from `Prefilter::result_store` and
//! stores fresh backend results in it after the backend call.
//!
//! Post-serve cleanup: an optional [`PostCleanup`] adapter runs after a
//! cached result has been read for the client (before the response is
//! sent). The built-in [`RemoveAfterServe`] deletes the entry file — a
//! one-shot cache where each result is served at most once.
//!
//! Params:
//! - `dir` (required): the cache-result path (dir holding the
//!   `{lowercase(model_id)}_{key}.json` entries); created on first write.
//! - `ttl_secs` (default `300`): per-entry expiry in seconds, `0` = entries
//!   never expire.
//! - `cleanup` (optional): `"remove_after_serve"` attaches the built-in
//!   one-shot cleanup adapter; omitted/`null` = no cleanup.
//! - `cache_streaming` (default `false`): also cache streaming results
//!   (aggregated to a non-streaming completion) and serve cached results to
//!   streaming clients (converted to SSE).
//! - `cache_control` (default `false`): honor the request's `Cache-Control`
//!   header — a request carrying the `no-cache` directive (case-insensitive,
//!   e.g. `no-cache` or `no-cache, no-store`) is forwarded to the backend
//!   instead of being answered from the cache.

use crate::api::{PostCleanup, Prefilter, PrefilterDecision, PrefilterRequest, ResultStore};
use crate::registry::{PluginError, PluginFactory};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// One cached backend result: the response status code, the full JSON
/// response body, and the storage time (unix seconds) used for TTL expiry.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Entry {
    status: u16,
    body: Value,
    stored_at: f64,
}

/// Current unix time in seconds (`0.0` if the clock is pre-epoch).
fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Monotonic suffix for per-put temp files (unique within this process).
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Filesystem-safe form of a model id for cache entry filenames —
/// mirrors `lpcache::hashing::sanitize_model_prefix` (this crate cannot
/// depend on the proxy crate): lowercase, every character outside
/// `[a-z0-9._-]` becomes `_`, and runs of dots collapse to one (the same
/// rules llama-server's `fs_validate_filename` enforces on KV filenames).
/// A backend reporting its model id as a full path (the default
/// llama-server launch, without `--alias`) would otherwise make the entry
/// path escape the cache directory and silently never cache.
fn sanitize_model_prefix(model_id: &str) -> String {
    let mut out = String::with_capacity(model_id.len());
    let mut prev_dot = false;
    for c in model_id.chars() {
        let c = c.to_ascii_lowercase();
        if c == '.' {
            if !prev_dot {
                out.push('.');
            }
            prev_dot = true;
        } else if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
            prev_dot = false;
            out.push(c);
        } else {
            prev_dot = false;
            out.push('_');
        }
    }
    out
}

/// The result-cache entry filename for `model_id` + `key`: the KV cache
/// file naming convention (`{lowercase(model_id)}_{key}`, sanitized model
/// prefix — the same scheme `lpcache::hashing::kv_basename` uses for the
/// backend's KV files) plus a `.json` extension, so both caches are
/// addressed by the same visible model prefix.
pub fn entry_name(model_id: &str, key: &str) -> String {
    format!("{}_{key}.json", sanitize_model_prefix(model_id))
}

/// File-based cache of non-streaming backend results, keyed by the
/// request's KV cache key (sha256 hex).
pub struct ResultCache {
    dir: PathBuf,
    /// Per-entry expiry; zero = entries never expire.
    ttl: Duration,
    /// When true, streaming backend results are also aggregated into a
    /// non-streaming completion and cached, and fresh entries are served to
    /// streaming clients (converted to SSE by the proxy).
    cache_streaming: bool,
}

impl ResultCache {
    /// Build a cache over `dir` with per-entry expiry `ttl`
    /// (zero = never expires) and streaming support `cache_streaming`. The
    /// directory is created on first write.
    pub fn new(dir: PathBuf, ttl: Duration) -> Self {
        Self {
            dir,
            ttl,
            cache_streaming: false,
        }
    }

    /// Enable (or disable) caching of streaming results and serving cached
    /// results to streaming clients. See the module docs.
    pub fn with_cache_streaming(mut self, cache_streaming: bool) -> Self {
        self.cache_streaming = cache_streaming;
        self
    }

    /// Whether this cache also handles streaming results (see the field).
    pub fn cache_streaming(&self) -> bool {
        self.cache_streaming
    }

    /// The cache-result path (directory holding the
    /// `{lowercase(model_id)}_{key}.json` entries).
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The configured per-entry expiry (zero = never expires).
    pub fn ttl(&self) -> Duration {
        self.ttl
    }

    /// The file path for the entry of `model_id` + `key`
    /// (`{dir}/{lowercase(model_id)}_{key}.json`).
    pub fn path_for(&self, model_id: &str, key: &str) -> PathBuf {
        self.dir.join(entry_name(model_id, key))
    }

    /// The legacy (pre model-prefix) entry path for `key`
    /// (`{dir}/{key}.json`).
    fn legacy_path_for(&self, key: &str) -> PathBuf {
        self.dir.join(format!("{key}.json"))
    }

    /// Read the entry for `model_id` + `key`: `None` on a miss, an expired
    /// entry (lazily removed), or a corrupt entry (lazily removed). A
    /// legacy bare `{key}.json` entry is still served and migrated to the
    /// new name in place (best effort — a concurrent request may have won
    /// the rename race).
    pub fn get(&self, model_id: &str, key: &str) -> Option<(u16, Value)> {
        let path = self.path_for(model_id, key);
        let raw = match std::fs::read(&path) {
            Ok(raw) => raw,
            Err(_) => {
                let legacy = self.legacy_path_for(key);
                let Ok(raw) = std::fs::read(&legacy) else {
                    return None;
                };
                match std::fs::rename(&legacy, &path) {
                    Ok(()) => tracing::info!(
                        "result_cache_migrated legacy={} -> {}",
                        legacy.display(),
                        path.display()
                    ),
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                        // A concurrent request already migrated it.
                    }
                    Err(e) => {
                        // Migration is best effort; the entry is still served.
                        tracing::debug!("result_cache_migrate_fail path={}: {e}", path.display());
                    }
                }
                raw
            }
        };
        let Ok(entry) = serde_json::from_slice::<Entry>(&raw) else {
            // Corrupt entry: drop it so it is not served (or retried) again.
            let _ = std::fs::remove_file(&path);
            return None;
        };
        if self.ttl > Duration::ZERO {
            let age = (now_secs() - entry.stored_at).max(0.0);
            if age > self.ttl.as_secs_f64() {
                tracing::info!(
                    "result_cache_expired key={} age_secs={age:.1} ttl_secs={}",
                    key.chars().take(16).collect::<String>(),
                    self.ttl.as_secs()
                );
                let _ = std::fs::remove_file(&path);
                return None;
            }
        }
        Some((entry.status, entry.body))
    }

    /// Store (or refresh) the entry for `model_id` + `key`. The write is
    /// atomic: the JSON is written to a temp file in the same directory and
    /// renamed over the entry file, so a concurrent reader sees either the
    /// old or the new file, never a torn one.
    pub fn put(&self, model_id: &str, key: &str, status: u16, body: &Value) -> std::io::Result<()> {
        std::fs::create_dir_all(&self.dir)?;
        let entry = Entry {
            status,
            body: body.clone(),
            stored_at: now_secs(),
        };
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp = self
            .dir
            .join(format!(".{key}.tmp.{}-{}", std::process::id(), seq));
        let result = std::fs::write(
            &tmp,
            serde_json::to_vec(&entry)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?,
        );
        if let Err(e) = result.and_then(|_| std::fs::rename(&tmp, self.path_for(model_id, key))) {
            let _ = std::fs::remove_file(&tmp);
            return Err(e);
        }
        Ok(())
    }
}

/// The proxy stores fresh non-streaming backend results through this
/// trait object (obtained from `Prefilter::result_store`).
impl ResultStore for ResultCache {
    fn prepare(&self) -> Result<(), String> {
        std::fs::create_dir_all(&self.dir)
            .map_err(|e| format!("create {}: {e}", self.dir.display()))
    }

    fn store(&self, model_id: &str, key: &str, status: u16, body: &Value) -> Result<(), String> {
        self.put(model_id, key, status, body)
            .map_err(|e| format!("write {}: {e}", self.path_for(model_id, key).display()))
    }

    fn caches_streaming(&self) -> bool {
        self.cache_streaming
    }
}

/// Built-in cleanup: deletes the cached entry file after it has been
/// served (a one-shot cache — each cached result is served at most once,
/// the next request for the same key goes to the backend).
#[derive(Debug, Clone)]
pub struct RemoveAfterServe;

#[async_trait]
impl PostCleanup for RemoveAfterServe {
    fn name(&self) -> &str {
        "remove_after_serve"
    }

    async fn cleanup(&self, _key: &str, path: &Path) {
        match std::fs::remove_file(path) {
            Ok(()) => tracing::info!("post_cleanup_removed path={}", path.display()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // A concurrent request already served (and removed) it.
                tracing::debug!("post_cleanup_missing path={}", path.display());
            }
            Err(e) => tracing::warn!("post_cleanup_remove_fail path={}: {e}", path.display()),
        }
    }
}

/// Prefilter adapter that answers requests from the [`ResultCache`]: when
/// the request's KV cache key has a fresh (non-expired) cached backend
/// result, the client receives that result directly
/// ([`PrefilterDecision::Serve`]) before any slot/backend work.
///
/// - Streaming requests return [`PrefilterDecision::Accept`] unless the
///   cache has streaming support enabled (`cache_streaming`); when enabled,
///   a fresh hit is served and the proxy converts it to SSE.
/// - A cache miss returns [`PrefilterDecision::Accept`]; the normal
///   pipeline runs and stores a fresh result (see the `lpcache` app).
/// - With `cache_control` enabled, a request whose `Cache-Control` header
///   carries the `no-cache` directive is forwarded to the backend
///   ([`PrefilterDecision::Accept`]) even on a fresh cache hit.
/// - An optional [`PostCleanup`] adapter runs after a hit is read.
#[derive(Clone)]
pub struct CachedResultPrefilter {
    cache: Arc<ResultCache>,
    cleanup: Option<Arc<dyn PostCleanup>>,
    /// Honor the request's `Cache-Control` header: a `no-cache` directive
    /// bypasses the cache (the request is forwarded to the backend).
    cache_control: bool,
}

impl std::fmt::Debug for CachedResultPrefilter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CachedResultPrefilter")
            .field("cache_dir", &self.cache.dir())
            .field("ttl", &self.cache.ttl())
            .field("cleanup", &self.cleanup.as_ref().map(|c| c.name()))
            .field("cache_control", &self.cache_control)
            .finish()
    }
}

impl CachedResultPrefilter {
    /// Build the adapter over `cache` (no post-serve cleanup).
    pub fn new(cache: Arc<ResultCache>) -> Self {
        Self {
            cache,
            cleanup: None,
            cache_control: false,
        }
    }

    /// Attach the post-serve cleanup adapter (runs after a cached result
    /// is read for the client).
    pub fn with_cleanup(mut self, cleanup: Arc<dyn PostCleanup>) -> Self {
        self.cleanup = Some(cleanup);
        self
    }

    /// Enable (or disable) honoring the request's `Cache-Control` header:
    /// when enabled, a request carrying the `no-cache` directive bypasses
    /// the cache and is forwarded to the backend. See the module docs.
    pub fn with_cache_control(mut self, cache_control: bool) -> Self {
        self.cache_control = cache_control;
        self
    }

    /// Whether `Cache-Control: no-cache` requests bypass the cache.
    pub fn cache_control(&self) -> bool {
        self.cache_control
    }

    /// The backing cache (the `lpcache` app stores fresh non-streaming
    /// results here after a successful backend call).
    pub fn cache(&self) -> &Arc<ResultCache> {
        &self.cache
    }
}

/// `true` when the request headers carry a `Cache-Control` header whose
/// comma-separated directive list contains the `no-cache` directive
/// (case-insensitive; `no-cache` may appear in any position, e.g.
/// `no-cache, no-store`). Header names are matched lowercased, as the
/// proxy normalizes them in [`PrefilterRequest::headers`].
fn wants_no_cache(headers: &[(String, String)]) -> bool {
    headers.iter().any(|(name, value)| {
        name.as_str() == "cache-control"
            && value
                .split(',')
                .any(|d| d.trim().eq_ignore_ascii_case("no-cache"))
    })
}

#[async_trait]
impl Prefilter for CachedResultPrefilter {
    fn name(&self) -> &str {
        "result_cache"
    }

    async fn check(&self, req: &PrefilterRequest) -> PrefilterDecision {
        // `cache_control` enabled: a `Cache-Control` header with the
        // `no-cache` directive asks for a fresh result — forward the
        // request to the backend instead of serving the cached copy.
        if self.cache_control && wants_no_cache(&req.headers) {
            tracing::info!(
                "result_cache_bypass key={} cache_control=no-cache",
                req.key.chars().take(16).collect::<String>()
            );
            return PrefilterDecision::Accept;
        }
        // Streaming requests are served from the cache only when streaming
        // support is enabled: the proxy converts the cached completion to
        // SSE (`text/event-stream`) before sending it, so the client still
        // receives a stream. By default streaming requests always pass
        // through, because only non-streaming JSON results are cached.
        if req.stream && !self.cache.cache_streaming() {
            return PrefilterDecision::Accept;
        }
        let Some((status, body)) = self.cache.get(&req.backend_model_id, &req.key) else {
            return PrefilterDecision::Accept;
        };
        tracing::info!(
            "result_cache_hit key={} status={status} stream={} cleanup={}",
            req.key.chars().take(16).collect::<String>(),
            req.stream,
            self.cleanup.as_ref().map(|c| c.name()).unwrap_or("none")
        );
        if let Some(c) = &self.cleanup {
            c.cleanup(
                &req.key,
                &self.cache.path_for(&req.backend_model_id, &req.key),
            )
            .await;
        }
        PrefilterDecision::Serve { status, body }
    }

    /// This adapter is backed by a result store: the proxy stores fresh
    /// non-streaming backend results in the same cache it serves from.
    fn result_store(&self) -> Option<Arc<dyn ResultStore>> {
        Some(Arc::clone(&self.cache) as Arc<dyn ResultStore>)
    }
}

// ---------------------------------------------------------------------------
// Plugin factory (configurable, dynamically loadable)
// ---------------------------------------------------------------------------

const NAME: &str = "result_cache";

#[derive(Debug, Deserialize)]
struct ResultCacheParams {
    dir: String,
    #[serde(default = "default_ttl_secs")]
    ttl_secs: f64,
    #[serde(default)]
    cleanup: Option<String>,
    /// Also cache streaming results (aggregated to a non-streaming
    /// completion) and serve cached results to streaming clients.
    #[serde(default)]
    cache_streaming: bool,
    /// Honor the request's `Cache-Control` header: a `no-cache` directive
    /// bypasses the cache (the request is forwarded to the backend).
    #[serde(default)]
    cache_control: bool,
}

fn default_ttl_secs() -> f64 {
    300.0
}

/// Factory for the `result_cache` plugin (registered by
/// [`crate::builtin::register`]).
pub struct ResultCachePluginFactory;

impl PluginFactory for ResultCachePluginFactory {
    fn create_prefilter(&self, params: &Value) -> Result<Option<Arc<dyn Prefilter>>, PluginError> {
        let ResultCacheParams {
            dir,
            ttl_secs,
            cleanup,
            cache_streaming,
            cache_control,
        } = ResultCacheParams::deserialize(params).map_err(|e| PluginError::BadParams {
            name: NAME.to_string(),
            message: e.to_string(),
        })?;
        if dir.trim().is_empty() {
            return Err(PluginError::BadParams {
                name: NAME.to_string(),
                message: "`dir` must be a non-empty path".to_string(),
            });
        }
        let ttl = Duration::from_secs_f64(ttl_secs.max(0.0));
        let cache = Arc::new(
            ResultCache::new(PathBuf::from(dir), ttl).with_cache_streaming(cache_streaming),
        );
        let pf = CachedResultPrefilter::new(Arc::clone(&cache)).with_cache_control(cache_control);
        let pf = match cleanup {
            None => pf,
            Some(name) => match name.as_str() {
                "remove_after_serve" => pf.with_cleanup(Arc::new(RemoveAfterServe)),
                other => {
                    return Err(PluginError::BadParams {
                        name: NAME.to_string(),
                        message: format!(
                            "unknown cleanup adapter {other:?} (built-in: \"remove_after_serve\")"
                        ),
                    });
                }
            },
        };
        Ok(Some(Arc::new(pf)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::PluginFactory;
    use serde_json::json;

    fn preq(key: &str, stream: bool) -> PrefilterRequest {
        PrefilterRequest {
            body: json!({ "messages": [] }),
            messages: json!([]),
            model: "llama.cpp".to_string(),
            backend_model_id: "backend-model".to_string(),
            stream,
            key: key.to_string(),
            n_words: 1,
            is_big: false,
            headers: vec![],
        }
    }

    fn preq_cc(key: &str, stream: bool, headers: Vec<(String, String)>) -> PrefilterRequest {
        let mut req = preq(key, stream);
        req.headers = headers;
        req
    }

    #[test]
    fn put_get_roundtrip() {
        let td = tempfile::tempdir().unwrap();
        let cache = ResultCache::new(td.path().to_path_buf(), Duration::from_secs(60));
        assert!(cache.get("m", "nope").is_none());
        cache
            .put("m", "k1", 200, &json!({ "object": "chat.completion" }))
            .unwrap();
        // the entry file follows the KV cache naming convention
        assert!(td.path().join("m_k1.json").exists());
        assert_eq!(
            cache.get("m", "k1"),
            Some((200, json!({ "object": "chat.completion" })))
        );
        // put overwrites (refreshes) an existing entry
        cache.put("m", "k1", 200, &json!({ "n": 2 })).unwrap();
        assert_eq!(cache.get("m", "k1"), Some((200, json!({ "n": 2 }))));
        // no temp files left behind
        let leftovers: Vec<_> = std::fs::read_dir(td.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().starts_with('.'))
            .collect();
        assert!(leftovers.is_empty());
    }

    #[test]
    fn store_trait_wraps_put() {
        let td = tempfile::tempdir().unwrap();
        let cache: Arc<dyn ResultStore> = Arc::new(ResultCache::new(
            td.path().to_path_buf(),
            Duration::from_secs(60),
        ));
        cache.store("m", "k1", 200, &json!({ "n": 1 })).unwrap();
        assert_eq!(cache.store("m", "k2", 200, &json!({ "n": 2 })), Ok(()));
    }

    #[test]
    fn expired_entry_misses_and_is_removed() {
        let td = tempfile::tempdir().unwrap();
        let cache = ResultCache::new(td.path().to_path_buf(), Duration::from_millis(50));
        cache.put("m", "k", 200, &json!({})).unwrap();
        assert!(cache.get("m", "k").is_some());
        std::thread::sleep(Duration::from_millis(60));
        assert!(cache.get("m", "k").is_none());
        assert!(!cache.path_for("m", "k").exists());
    }

    #[test]
    fn zero_ttl_never_expires() {
        let td = tempfile::tempdir().unwrap();
        let cache = ResultCache::new(td.path().to_path_buf(), Duration::ZERO);
        cache.put("m", "k", 200, &json!({ "x": 1 })).unwrap();
        std::thread::sleep(Duration::from_millis(10));
        assert_eq!(cache.get("m", "k"), Some((200, json!({ "x": 1 }))));
    }

    #[test]
    fn corrupt_entry_misses_and_is_removed() {
        let td = tempfile::tempdir().unwrap();
        let cache = ResultCache::new(td.path().to_path_buf(), Duration::from_secs(60));
        std::fs::create_dir_all(td.path()).unwrap();
        std::fs::write(cache.path_for("m", "bad"), "not json").unwrap();
        assert!(cache.get("m", "bad").is_none());
        assert!(!cache.path_for("m", "bad").exists());
    }

    #[test]
    fn entry_name_follows_the_kv_convention() {
        // The KV cache file scheme (`{lowercase(model_id)}_{key}`) plus the
        // `.json` extension.
        assert_eq!(entry_name("Llama-3.2-1B", "ab12"), "llama-3.2-1b_ab12.json");
        assert_eq!(
            entry_name("Llama-3.2-1B-v2", "ab12"),
            "llama-3.2-1b-v2_ab12.json"
        );
        // The id is lowercased (case-insensitive prefix).
        assert_eq!(entry_name("ABC", "k"), entry_name("abc", "k"));
        // Different models, same key -> distinct files.
        assert_ne!(entry_name("model-a", "k"), entry_name("model-b", "k"));
        // A path-style backend model id (the default llama-server launch)
        // is sanitized so the entry stays inside the cache directory.
        assert_eq!(
            entry_name("/data/models/Llama-3.2-1B.gguf", "ab12"),
            "_data_models_llama-3.2-1b.gguf_ab12.json"
        );
    }

    #[test]
    fn legacy_bare_entry_is_served_and_migrated() {
        let td = tempfile::tempdir().unwrap();
        let cache = ResultCache::new(td.path().to_path_buf(), Duration::from_secs(60));
        // Write an entry, then rename it to the pre-rename bare name.
        cache.put("m", "k1", 200, &json!({ "n": 1 })).unwrap();
        let new_path = cache.path_for("m", "k1");
        let legacy_path = td.path().join("k1.json");
        std::fs::rename(&new_path, &legacy_path).unwrap();
        // The legacy entry is still served ...
        assert_eq!(cache.get("m", "k1"), Some((200, json!({ "n": 1 }))));
        // ... and the file now lives under the new name.
        assert!(new_path.exists());
        assert!(!legacy_path.exists());
        // Still a hit after the migration.
        assert_eq!(cache.get("m", "k1"), Some((200, json!({ "n": 1 }))));
    }

    #[test]
    fn different_models_do_not_share_entries() {
        let td = tempfile::tempdir().unwrap();
        let cache = ResultCache::new(td.path().to_path_buf(), Duration::from_secs(60));
        cache
            .put("model-a", "k", 200, &json!({ "m": "a" }))
            .unwrap();
        // The same key under another model: a miss (a different file).
        assert!(cache.get("model-b", "k").is_none());
        // The original entry is untouched under its own name.
        assert_eq!(cache.get("model-a", "k"), Some((200, json!({ "m": "a" }))));
    }

    #[tokio::test]
    async fn prefilter_serves_fresh_hit() {
        let td = tempfile::tempdir().unwrap();
        let cache = Arc::new(ResultCache::new(
            td.path().to_path_buf(),
            Duration::from_secs(60),
        ));
        let pf = CachedResultPrefilter::new(Arc::clone(&cache));
        assert_eq!(pf.name(), "result_cache");
        // miss -> Accept
        assert_eq!(
            pf.check(&preq("k1", false)).await,
            PrefilterDecision::Accept
        );
        // store a result, then hit -> Serve with status + body
        cache
            .put(
                "backend-model",
                "k1",
                200,
                &json!({ "object": "chat.completion" }),
            )
            .unwrap();
        assert_eq!(
            pf.check(&preq("k1", false)).await,
            PrefilterDecision::Serve {
                status: 200,
                body: json!({ "object": "chat.completion" })
            }
        );
        // the adapter exposes the backing cache for the write path
        assert_eq!(pf.cache().dir(), td.path());
    }

    #[test]
    fn wants_no_cache_parses_directives() {
        let cc = |v: &str| vec![("cache-control".to_string(), v.to_string())];
        assert!(!wants_no_cache(&[]));
        assert!(!wants_no_cache(&cc("max-age=60")));
        assert!(!wants_no_cache(&cc("public, max-age=300")));
        assert!(wants_no_cache(&cc("no-cache")));
        assert!(wants_no_cache(&cc("NO-CACHE")));
        assert!(wants_no_cache(&cc("no-cache, no-store")));
        assert!(wants_no_cache(&cc("  No-Cache , must-revalidate ")));
        // A differently named header is ignored.
        assert!(!wants_no_cache(&[(
            "x-cache-control".to_string(),
            "no-cache".to_string()
        )]));
    }

    #[tokio::test]
    async fn cache_control_no_cache_bypasses_the_cache() {
        let td = tempfile::tempdir().unwrap();
        let cache = Arc::new(ResultCache::new(
            td.path().to_path_buf(),
            Duration::from_secs(60),
        ));
        cache
            .put(
                "backend-model",
                "k1",
                200,
                &json!({ "object": "chat.completion" }),
            )
            .unwrap();
        let pf = CachedResultPrefilter::new(Arc::clone(&cache)).with_cache_control(true);
        let no_cache = vec![("cache-control".to_string(), "no-cache".to_string())];
        // `no-cache` on a fresh hit -> Accept (forward to the backend)
        assert_eq!(
            pf.check(&preq_cc("k1", false, no_cache.clone())).await,
            PrefilterDecision::Accept
        );
        // other directives -> still served from the cache
        let max_age = vec![("cache-control".to_string(), "max-age=60".to_string())];
        assert_eq!(
            pf.check(&preq_cc("k1", false, max_age)).await,
            PrefilterDecision::Serve {
                status: 200,
                body: json!({ "object": "chat.completion" })
            }
        );
        // no header at all -> still served from the cache
        assert_eq!(
            pf.check(&preq("k1", false)).await,
            PrefilterDecision::Serve {
                status: 200,
                body: json!({ "object": "chat.completion" })
            }
        );
    }

    #[tokio::test]
    async fn cache_control_disabled_ignores_the_header() {
        let td = tempfile::tempdir().unwrap();
        let cache = Arc::new(ResultCache::new(
            td.path().to_path_buf(),
            Duration::from_secs(60),
        ));
        cache
            .put("backend-model", "k1", 200, &json!({ "n": 1 }))
            .unwrap();
        // Flag off (the default): `no-cache` requests are still served.
        let pf = CachedResultPrefilter::new(Arc::clone(&cache));
        assert!(!pf.cache_control());
        let no_cache = vec![("cache-control".to_string(), "no-cache".to_string())];
        assert_eq!(
            pf.check(&preq_cc("k1", false, no_cache)).await,
            PrefilterDecision::Serve {
                status: 200,
                body: json!({ "n": 1 })
            }
        );
    }

    #[tokio::test]
    async fn factory_cache_control_param_bypasses() {
        let f = ResultCachePluginFactory;
        let td = tempfile::tempdir().unwrap();
        let pf = f
            .create_prefilter(&json!({
                "dir": td.path().to_string_lossy().into_owned(),
                "cache_control": true
            }))
            .unwrap()
            .expect("prefilter");
        pf.result_store()
            .expect("store")
            .store("backend-model", "k1", 200, &json!({ "n": 1 }))
            .unwrap();
        let no_cache = vec![("cache-control".to_string(), "no-cache".to_string())];
        assert_eq!(
            pf.check(&preq_cc("k1", false, no_cache)).await,
            PrefilterDecision::Accept
        );
        assert_eq!(
            pf.check(&preq("k1", false)).await,
            PrefilterDecision::Serve {
                status: 200,
                body: json!({ "n": 1 })
            }
        );
    }

    #[tokio::test]
    async fn prefilter_result_store_exposes_the_same_cache() {
        let td = tempfile::tempdir().unwrap();
        let cache = Arc::new(ResultCache::new(
            td.path().to_path_buf(),
            Duration::from_secs(60),
        ));
        let pf: Arc<dyn Prefilter> = Arc::new(CachedResultPrefilter::new(Arc::clone(&cache)));
        let store = pf
            .result_store()
            .expect("result cache plugin exposes a store");
        // The store and the prefilter share one cache instance.
        store
            .store("backend-model", "k1", 200, &json!({ "n": 1 }))
            .unwrap();
        assert_eq!(
            pf.check(&preq("k1", false)).await,
            PrefilterDecision::Serve {
                status: 200,
                body: json!({ "n": 1 })
            }
        );
    }

    #[tokio::test]
    async fn prefilter_ignores_stream_requests() {
        let td = tempfile::tempdir().unwrap();
        let cache = Arc::new(ResultCache::new(
            td.path().to_path_buf(),
            Duration::from_secs(60),
        ));
        cache.put("backend-model", "k1", 200, &json!({})).unwrap();
        let pf = CachedResultPrefilter::new(cache);
        // stream=true even with a fresh hit -> Accept (never served)
        assert_eq!(pf.check(&preq("k1", true)).await, PrefilterDecision::Accept);
    }

    #[tokio::test]
    async fn prefilter_serves_streaming_when_enabled() {
        let td = tempfile::tempdir().unwrap();
        let cache = Arc::new(
            ResultCache::new(td.path().to_path_buf(), Duration::from_secs(60))
                .with_cache_streaming(true),
        );
        cache
            .put(
                "backend-model",
                "k1",
                200,
                &json!({ "object": "chat.completion", "choices": [] }),
            )
            .unwrap();
        let pf = CachedResultPrefilter::new(cache);
        // stream=true with a fresh hit and cache_streaming on -> Serve
        assert_eq!(
            pf.check(&preq("k1", true)).await,
            PrefilterDecision::Serve {
                status: 200,
                body: json!({ "object": "chat.completion", "choices": [] })
            }
        );
    }

    #[test]
    fn factory_cache_streaming_param() {
        let f = ResultCachePluginFactory;
        let td = tempfile::tempdir().unwrap();
        // default (omitted) -> caches_streaming false
        let pf = f
            .create_prefilter(&json!({ "dir": td.path().to_string_lossy().into_owned() }))
            .unwrap()
            .expect("prefilter");
        assert!(!pf.result_store().unwrap().caches_streaming());
        // explicit true -> caches_streaming true
        let pf = f
            .create_prefilter(&json!({
                "dir": td.path().to_string_lossy().into_owned(),
                "cache_streaming": true
            }))
            .unwrap()
            .expect("prefilter");
        assert!(pf.result_store().unwrap().caches_streaming());
    }

    #[tokio::test]
    async fn prefilter_ignores_expired_entries() {
        let td = tempfile::tempdir().unwrap();
        let cache = Arc::new(ResultCache::new(
            td.path().to_path_buf(),
            Duration::from_millis(50),
        ));
        cache.put("backend-model", "k1", 200, &json!({})).unwrap();
        std::thread::sleep(Duration::from_millis(60));
        let pf = CachedResultPrefilter::new(cache);
        assert_eq!(
            pf.check(&preq("k1", false)).await,
            PrefilterDecision::Accept
        );
    }
    #[tokio::test]
    async fn remove_after_serve_deletes_the_entry() {
        let td = tempfile::tempdir().unwrap();
        let cache = Arc::new(ResultCache::new(
            td.path().to_path_buf(),
            Duration::from_secs(60),
        ));
        cache
            .put(
                "backend-model",
                "k1",
                200,
                &json!({ "object": "chat.completion" }),
            )
            .unwrap();
        let pf =
            CachedResultPrefilter::new(Arc::clone(&cache)).with_cleanup(Arc::new(RemoveAfterServe));
        let d = pf.check(&preq("k1", false)).await;
        assert!(matches!(d, PrefilterDecision::Serve { status: 200, .. }));
        // served once: the file is gone, so the next request misses
        assert!(!cache.path_for("backend-model", "k1").exists());
        assert_eq!(
            pf.check(&preq("k1", false)).await,
            PrefilterDecision::Accept
        );
    }

    #[tokio::test]
    async fn remove_after_serve_missing_file_is_noop() {
        let c = RemoveAfterServe;
        assert_eq!(c.name(), "remove_after_serve");
        c.cleanup("k", Path::new("/definitely/missing/file.json"))
            .await;
    }

    #[tokio::test]
    async fn trait_object_dispatch() {
        let td = tempfile::tempdir().unwrap();
        let pf: Arc<dyn Prefilter> = Arc::new(CachedResultPrefilter::new(Arc::new(
            ResultCache::new(td.path().to_path_buf(), Duration::from_secs(60)),
        )));
        assert_eq!(pf.name(), "result_cache");
        assert_eq!(pf.check(&preq("k", false)).await, PrefilterDecision::Accept);
    }

    #[test]
    fn factory_creates_plugin_from_json_params() {
        let f = ResultCachePluginFactory;
        let td = tempfile::tempdir().unwrap();
        let pf = f
            .create_prefilter(&json!({
                "dir": td.path().to_string_lossy().into_owned(),
                "ttl_secs": 120
            }))
            .unwrap()
            .expect("prefilter");
        assert_eq!(pf.name(), "result_cache");
        let store = pf.result_store().expect("exposes the store");
        assert_eq!(
            store.store("backend-model", "k", 200, &json!({ "n": 1 })),
            Ok(())
        );
    }

    #[test]
    fn factory_requires_dir_and_validates_cleanup() {
        let f = ResultCachePluginFactory;
        // missing dir
        assert!(matches!(
            f.create_prefilter(&json!({})),
            Err(crate::registry::PluginError::BadParams { .. })
        ));
        // unknown cleanup adapter
        let td = tempfile::tempdir().unwrap();
        assert!(matches!(
            f.create_prefilter(&json!({
                "dir": td.path().to_string_lossy().into_owned(),
                "cleanup": "nope"
            })),
            Err(crate::registry::PluginError::BadParams { .. })
        ));
        // cleanup name attaches RemoveAfterServe
        let pf = f
            .create_prefilter(&json!({
                "dir": td.path().to_string_lossy().into_owned(),
                "cleanup": "remove_after_serve"
            }))
            .unwrap()
            .expect("prefilter");
        assert!(matches!(pf, _ if pf.name() == "result_cache"));
    }
}
