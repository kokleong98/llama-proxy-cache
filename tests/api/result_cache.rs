//! Result-cache plugin e2e: cached serves, TTL expiry, the stream
//! bypass/caching paths, `Cache-Control` handling, the cleanup after
//! serve and the keyword-blocklist ordering.
//!
//! The shared harness (the `make_state*` builders, `ServedProxy`, the
//! request helpers) lives in the crate root (`tests/api.rs`); `use
//! crate::*` pulls it in.

use crate::*;

/// State with the result-cache prefilter enabled: fresh non-streaming
/// backend results are stored under the request's cache key in a temp
/// dir (returned as the 4th element) and served to the next same-key
/// request before any slot/backend work. `ttl_secs` = 0: never expire.
async fn make_state_result_cache(
    ttl_secs: f64,
) -> (AppState, MockLlama, tempfile::TempDir, tempfile::TempDir) {
    let mock = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("meta dir");
    let td_rc = tempfile::tempdir().expect("result cache dir");
    let cfg = Config::new(
        vec![BackendConf {
            url: mock.url(),
            n_slots: 2,
            slot_save_path: None,
            kv_cache: true,
            model_id: None,
            role: BackendRole::Both,
        }],
        100, // words per block
        500, // big threshold words
        0.6, // LCP threshold
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0,
    )
    .with_prefilter_result_cache_dir(Some(td_rc.path().to_path_buf()))
    .with_prefilter_result_cache_ttl_secs(ttl_secs);
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
    let sm = Arc::new(SlotManager::new(&cfg.backends, clients.clone()));
    let (prefilter, result_store) = load_prefilter(&cfg);
    let state = AppState {
        config: Arc::new(cfg),
        clients,
        sm,
        sf: Arc::new(SingleFlight::new()),
        prefilter,
        result_store,
        request_log: None,
        payload_log: None,
        dashboard: None,
        accounting: None,
        identity: None,
        meta_store: Arc::new(MetaStore::new()),
    };
    (state, mock, td, td_rc)
}

#[tokio::test]
async fn result_cache_serves_cached_result_without_backend() {
    let (state, mock, td, td_rc) = make_state_result_cache(300.0).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hello result cache" }]
    });
    // First request: reaches the backend and stores the result in the
    // cache-result path.
    let r1 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r1.status(), 200);
    let v1 = read_body(r1).await;
    assert_eq!(mock.state.chat_bodies().await.len(), 1);
    let entries: Vec<_> = std::fs::read_dir(td_rc.path())
        .expect("read cache dir")
        .filter_map(|e| e.ok())
        .collect();
    assert_eq!(entries.len(), 1);
    assert!(entries[0].file_name().to_string_lossy().ends_with(".json"));
    // Second same-key request: served from the cache — no backend call,
    // no slot work (no save/restore), no meta file.
    let r2 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r2.status(), 200);
    let v2 = read_body(r2).await;
    assert_eq!(v1, v2);
    assert_eq!(mock.state.chat_bodies().await.len(), 1);
    assert!(mock.state.saves().await.is_empty());
    assert!(mock.state.restores().await.is_empty());
    assert_eq!(
        std::fs::read_dir(td.path()).expect("read meta dir").count(),
        0
    );
    // A different key is a cache miss: reaches the backend.
    let other = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "a different prompt" }]
    });
    let r3 = app.clone().oneshot(post_json(&other)).await.expect("resp");
    assert_eq!(r3.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 2);
}

#[tokio::test]
async fn result_cache_expires_after_ttl() {
    let (state, mock, _td, td_rc) = make_state_result_cache(0.2).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "expiring prompt" }]
    });
    let r1 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r1.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 1);
    // Entry is fresh: served from the cache.
    let r2 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r2.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 1);
    // After the TTL: the entry is expired (and lazily removed) — backend
    // again, and the fresh result overwrites the expired entry.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let r3 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r3.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 2);
    let n_files = std::fs::read_dir(td_rc.path())
        .expect("read cache dir")
        .filter_map(|e| e.ok())
        .count();
    assert_eq!(n_files, 1);
}

#[tokio::test]
async fn result_cache_stream_requests_bypass_cache() {
    let (state, mock, _td, _td_rc) = make_state_result_cache(300.0).await;
    let app = router(state);
    let non_stream = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "stream bypass" }]
    });
    let r1 = app
        .clone()
        .oneshot(post_json(&non_stream))
        .await
        .expect("resp");
    assert_eq!(r1.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 1);
    // Same key, stream=true: never served from the cache (a cached JSON
    // answer would not match the SSE contract) — the backend streams.
    let stream = json!({
        "model": "m1",
        "stream": true,
        "messages": [{ "role": "user", "content": "stream bypass" }]
    });
    let r2 = app.clone().oneshot(post_json(&stream)).await.expect("resp");
    assert_eq!(r2.status(), 200);
    let ctype = r2
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .expect("content-type")
        .to_str()
        .unwrap();
    assert_eq!(ctype, "text/event-stream");
    assert_eq!(mock.state.chat_bodies().await.len(), 2);
}

/// Like [`make_state_result_cache`], but the `result_cache` plugin is loaded
/// from a `PLUGINS` spec with `cache_streaming: true`, so completed
/// streaming results are aggregated to a non-streaming completion and
/// cached, and cached entries are served to streaming clients (as SSE).
async fn make_state_result_cache_streaming(
    ttl_secs: f64,
) -> (AppState, MockLlama, tempfile::TempDir, tempfile::TempDir) {
    let mock = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("meta dir");
    let td_rc = tempfile::tempdir().expect("result cache dir");
    let plugins = json!([{
        "name": "result_cache",
        "params": {
            "dir": td_rc.path().to_string_lossy(),
            "ttl_secs": ttl_secs,
            "cache_streaming": true,
        },
    }]);
    let cfg = Config::new(
        vec![BackendConf {
            url: mock.url(),
            n_slots: 2,
            slot_save_path: None,
            kv_cache: true,
            model_id: None,
            role: BackendRole::Both,
        }],
        100, // words per block
        500, // big threshold words
        0.6, // LCP threshold
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0,
    )
    .with_plugins(Some(plugins.to_string()));
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
    let sm = Arc::new(SlotManager::new(&cfg.backends, clients.clone()));
    let (prefilter, result_store) = load_prefilter(&cfg);
    let state = AppState {
        config: Arc::new(cfg),
        clients,
        sm,
        sf: Arc::new(SingleFlight::new()),
        prefilter,
        result_store,
        request_log: None,
        payload_log: None,
        dashboard: None,
        accounting: None,
        identity: None,
        meta_store: Arc::new(MetaStore::new()),
    };
    (state, mock, td, td_rc)
}

#[tokio::test]
async fn result_cache_caches_streaming_result_and_serves_streaming_client() {
    let (state, mock, _td, td_rc) = make_state_result_cache_streaming(300.0).await;
    let app = router(state);
    let msgs = json!([{ "role": "user", "content": "stream cache" }]);
    let stream = json!({ "model": "m1", "stream": true, "messages": msgs });
    // 1) A streaming request reaches the backend and streams; when the
    //    stream completes, it is aggregated into a non-streaming completion
    //    and stored under the key.
    let r1 = app.clone().oneshot(post_json(&stream)).await.expect("resp");
    assert_eq!(r1.status(), 200);
    assert_eq!(
        r1.headers()
            .get(axum::http::header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap(),
        "text/event-stream"
    );
    let b1 = to_bytes(r1.into_body(), usize::MAX).await.expect("body");
    assert!(String::from_utf8_lossy(&b1).contains("[DONE]"));
    assert_eq!(mock.state.chat_bodies().await.len(), 1);
    let entries: Vec<_> = std::fs::read_dir(td_rc.path())
        .expect("read cache dir")
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .collect();
    assert_eq!(entries.len(), 1);
    let stored: Value =
        serde_json::from_slice(&std::fs::read(&entries[0]).expect("read entry")).expect("entry");
    // the mock streams "Hello" + " world"; the aggregated content joins them.
    assert_eq!(
        stored
            .pointer("/body/choices/0/message/content")
            .and_then(Value::as_str),
        Some("Hello world")
    );
    // 2) Same key, stream=true: served from the cache (converted to SSE) —
    //    no new backend call.
    let r2 = app.clone().oneshot(post_json(&stream)).await.expect("resp");
    assert_eq!(r2.status(), 200);
    assert_eq!(
        r2.headers()
            .get(axum::http::header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap(),
        "text/event-stream"
    );
    let b2 = to_bytes(r2.into_body(), usize::MAX).await.expect("body");
    let s2 = String::from_utf8_lossy(&b2);
    assert!(s2.contains("Hello world"));
    assert!(s2.contains("[DONE]"));
    assert_eq!(mock.state.chat_bodies().await.len(), 1); // no backend call
    // 3) Same key, stream=false: also served from the cache (as JSON) — the
    //    aggregated result is usable for non-streaming clients too.
    let non_stream = json!({ "model": "m1", "stream": false, "messages": msgs });
    let r3 = app
        .clone()
        .oneshot(post_json(&non_stream))
        .await
        .expect("resp");
    assert_eq!(r3.status(), 200);
    let v3 = read_body(r3).await;
    assert_eq!(
        v3.pointer("/choices/0/message/content")
            .and_then(Value::as_str),
        Some("Hello world")
    );
    assert_eq!(mock.state.chat_bodies().await.len(), 1); // no backend call
}

/// Like [`make_state_result_cache_streaming`], but the `result_cache` plugin
/// is loaded from a `PLUGINS` spec with `cache_control: true`, so requests
/// with a `Cache-Control` header carrying the `no-cache` directive bypass
/// the cache and go to the backend.
async fn make_state_result_cache_cache_control(
    ttl_secs: f64,
) -> (AppState, MockLlama, tempfile::TempDir, tempfile::TempDir) {
    let mock = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("meta dir");
    let td_rc = tempfile::tempdir().expect("result cache dir");
    let plugins = json!([
        {
            "name": "result_cache",
            "params": {
                "dir": td_rc.path().to_string_lossy(),
                "ttl_secs": ttl_secs,
                "cache_control": true,
            },
        }
    ]);
    let cfg = Config::new(
        vec![BackendConf {
            url: mock.url(),
            n_slots: 2,
            slot_save_path: None,
            kv_cache: true,
            model_id: None,
            role: BackendRole::Both,
        }],
        100, // words per block
        500, // big threshold words
        0.6, // LCP threshold
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0,
    )
    .with_plugins(Some(plugins.to_string()));
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
    let sm = Arc::new(SlotManager::new(&cfg.backends, clients.clone()));
    let (prefilter, result_store) = load_prefilter(&cfg);
    let state = AppState {
        config: Arc::new(cfg),
        clients,
        sm,
        sf: Arc::new(SingleFlight::new()),
        prefilter,
        result_store,
        request_log: None,
        payload_log: None,
        dashboard: None,
        accounting: None,
        identity: None,
        meta_store: Arc::new(MetaStore::new()),
    };
    (state, mock, td, td_rc)
}

/// A chat-completions POST with an explicit `Cache-Control` header.
fn post_json_cache_control(body: &Value, cache_control: &str) -> axum::http::Request<Body> {
    axum::http::Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("content-type", "application/json")
        .header("cache-control", cache_control)
        .body(Body::from(body.to_string()))
        .expect("request")
}

#[tokio::test]
async fn result_cache_no_cache_header_bypasses_the_cache() {
    let (state, mock, _td, _td_rc) = make_state_result_cache_cache_control(300.0).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "no-cache bypass" }]
    });
    // 1) First request reaches the backend and stores the result in the
    //    cache.
    let r1 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r1.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 1);
    // 2) Same key, `Cache-Control: no-cache`: the cache is bypassed and the
    //    request goes to the backend again.
    let r2 = app
        .clone()
        .oneshot(post_json_cache_control(&body, "no-cache"))
        .await
        .expect("resp");
    assert_eq!(r2.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 2);
    // 3) `no-cache` inside a longer directive list also bypasses.
    let r3 = app
        .clone()
        .oneshot(post_json_cache_control(&body, "no-cache, no-store"))
        .await
        .expect("resp");
    assert_eq!(r3.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 3);
    // 4) Other directives, and requests without the header, are still
    //    served from the cache — no new backend call.
    let r4 = app
        .clone()
        .oneshot(post_json_cache_control(&body, "max-age=60"))
        .await
        .expect("resp");
    assert_eq!(r4.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 3);
    let r5 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r5.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 3);
}

#[tokio::test]
async fn result_cache_remove_after_serve_cleanup() {
    let (mut state, mock, _td, td_rc) = make_state_result_cache(300.0).await;
    // Attach the result-cache plugin (loaded from a spec, exactly like the
    // binary does) with the built-in post-serve cleanup adapter: the entry
    // file is removed after a cached result is served (one-shot cache).
    let factory = lpcache::plugins::builtin::result_cache::ResultCachePluginFactory;
    state.prefilter = Some(
        factory
            .create_prefilter(&json!({
                "dir": td_rc.path().to_string_lossy().into_owned(),
                "ttl_secs": 300.0,
                "cleanup": "remove_after_serve",
            }))
            .expect("result_cache plugin")
            .expect("prefilter"),
    );
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "one-shot prompt" }]
    });
    // 1st: backend (1 call), entry stored.
    let r1 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r1.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 1);
    let n_files = || {
        std::fs::read_dir(td_rc.path())
            .expect("read cache dir")
            .filter_map(|e| e.ok())
            .count()
    };
    assert_eq!(n_files(), 1);
    // 2nd: served from the cache, then the post-cleanup removes the file.
    let r2 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r2.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 1);
    assert_eq!(n_files(), 0);
    // 3rd: the one-shot entry is gone — backend again.
    let r3 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r3.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 2);
}

#[tokio::test]
async fn keyword_blocklist_rejects_before_result_cache_serves() {
    // Both adapters enabled (chained): a blocked request is rejected with
    // 400 by the blocklist even when a cached result exists for its key —
    // the blocklist runs first and a reject beats a serve.
    let mock = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("meta dir");
    let td_rc = tempfile::tempdir().expect("result cache dir");
    let cfg = Config::new(
        vec![BackendConf {
            url: mock.url(),
            n_slots: 2,
            slot_save_path: None,
            kv_cache: true,
            model_id: None,
            role: BackendRole::Both,
        }],
        100,
        500,
        0.6,
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0,
    )
    .with_prefilter_blocklist(vec!["banned".to_string()])
    .with_prefilter_result_cache_dir(Some(td_rc.path().to_path_buf()))
    .with_prefilter_result_cache_ttl_secs(300.0);
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
    let sm = Arc::new(SlotManager::new(&cfg.backends, clients.clone()));
    let (prefilter, result_store) = load_prefilter(&cfg);
    let state = AppState {
        config: Arc::new(cfg),
        clients,
        sm,
        sf: Arc::new(SingleFlight::new()),
        prefilter,
        result_store,
        request_log: None,
        payload_log: None,
        dashboard: None,
        accounting: None,
        identity: None,
        meta_store: Arc::new(MetaStore::new()),
    };
    // Pre-populate the cache for the blocked prompt's key (a blocked
    // request can never store a result itself).
    let key = expected_key("this is banned");
    state
        .result_store
        .as_ref()
        .expect("result store")
        .store(
            BACKEND_MODEL,
            &key,
            200,
            &json!({ "object": "chat.completion" }),
        )
        .unwrap();
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "this is banned" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 400);
    let v = read_body(resp).await;
    assert!(
        v["error"]
            .as_str()
            .unwrap_or("")
            .contains("keyword prefilter")
    );
    assert!(mock.state.chat_bodies().await.is_empty());
}
