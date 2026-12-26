//! Payload-log plugin e2e (`REQUEST_PAYLOAD_DIR`): one file per
//! request (malformed and rejected requests included) with the
//! captured headers.
//!
//! The shared harness (the `make_state*` builders, `ServedProxy`, the
//! request helpers) lives in the crate root (`tests/api.rs`); `use
//! crate::*` pulls it in.

use crate::*;

/// An `AppState` with the built-in payload log enabled (loaded through
/// the same plugin-spec path the `lpcache` binary uses, via
/// `REQUEST_PAYLOAD_DIR`).
async fn make_state_payload_log() -> (AppState, MockLlama, tempfile::TempDir, std::path::PathBuf) {
    let mock = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("tempdir");
    let dir = td.path().join("payloads");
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
    .with_request_payload_dir(Some(dir.clone()));
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
    let sm = Arc::new(SlotManager::new(&cfg.backends, clients.clone()));
    let (prefilter, result_store) = load_prefilter(&cfg);
    let specs = cfg.plugin_specs().expect("plugin specs");
    let payload_log = lpcache::plugins::load_payload_loggers(
        &lpcache::plugins::Registry::with_builtins(),
        &specs,
    )
    .expect("load payload log")
    .expect("payload log spec present");
    payload_log.prepare().expect("prepare payload log");
    let state = AppState {
        config: Arc::new(cfg),
        clients,
        sm,
        sf: Arc::new(SingleFlight::new()),
        prefilter,
        result_store,
        request_log: None,
        payload_log: Some(payload_log),
        dashboard: None,
        accounting: None,
        identity: None,
        meta_store: Arc::new(MetaStore::new()),
    };
    (state, mock, td, dir)
}

/// Wait up to ~5 s for at least `n` files to appear in `dir` (payload
/// writes run on the blocking pool, so they may lag the response).
async fn wait_for_files(dir: &std::path::Path, n: usize) -> Vec<std::path::PathBuf> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let files = std::fs::read_dir(dir)
            .expect("read_dir")
            .flatten()
            .map(|e| e.path())
            .collect::<Vec<_>>();
        if files.len() >= n || tokio::time::Instant::now() >= deadline {
            return files;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn payload_log_writes_one_file_per_request() {
    let (state, _mock, _td, dir) = make_state_payload_log().await;
    let app = router(state);
    // A valid request: a payload file with the exact body bytes plus a
    // paired headers file, both named with the request's KV cache key.
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hello world" }]
    });
    let raw = body.to_string();
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    read_body(resp).await;
    let files = wait_for_files(&dir, 2).await;
    assert_eq!(files.len(), 2, "payload + headers file: {files:?}");
    let payload = files
        .iter()
        .find(|f| f.extension().is_some_and(|e| e == "json"))
        .expect("payload file");
    let headers = files
        .iter()
        .find(|f| f.extension().is_some_and(|e| e == "headers"))
        .expect("headers file");
    let name = payload.file_name().unwrap().to_string_lossy().to_string();
    assert!(name.starts_with("000001-"), "{name}");
    assert!(
        name.contains(&expected_key("hello world")[..16]),
        "key16 in {name}"
    );
    // Same base name (the headers file is the payload name with the
    // extension swapped).
    let headers_name = headers.file_name().unwrap().to_string_lossy().to_string();
    assert!(
        headers_name.starts_with(&name[..name.len() - ".json".len()]),
        "paired base names: {name} / {headers_name}"
    );
    assert_eq!(
        std::fs::read(payload).expect("payload file"),
        raw.as_bytes()
    );
    // The headers file holds the request's headers, one `name: value`
    // line each, names lowercased (post_json sends content-type).
    let headers_text = std::fs::read_to_string(headers).expect("headers file");
    assert!(
        headers_text.lines().all(|l| l.contains(':')),
        "name: value lines: {headers_text:?}"
    );
    assert!(
        headers_text.contains("content-type: application/json"),
        "content-type in {headers_text:?}"
    );

    // A malformed body is captured too (with `nokey`: the payload failed
    // to parse, so the key was never computed) — payload and headers
    // file.
    let req = axum::http::Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("content-type", "application/json")
        .body(Body::from("not json"))
        .expect("request");
    let resp = app.clone().oneshot(req).await.expect("resp");
    assert_eq!(resp.status(), 422);
    read_body(resp).await;
    let files = wait_for_files(&dir, 4).await;
    assert_eq!(files.len(), 4, "both requests captured: {files:?}");
    let bad = files
        .iter()
        .find(|f| {
            f.file_name()
                .unwrap()
                .to_string_lossy()
                .contains("-nokey.json")
        })
        .expect("nokey payload file");
    assert_eq!(std::fs::read(bad).expect("payload file"), b"not json");
    let bad_headers = files
        .iter()
        .find(|f| {
            f.file_name()
                .unwrap()
                .to_string_lossy()
                .contains("-nokey.headers")
        })
        .expect("nokey headers file");
    assert!(
        std::fs::read_to_string(bad_headers)
            .expect("read")
            .contains("content-type: application/json"),
        "headers captured for the malformed request too"
    );
}
