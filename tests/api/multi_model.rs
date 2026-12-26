//! Model-aware routing e2e: the per-backend `model_id`s, the
//! request-model routing, the 404 for an unknown model and the
//! per-model cache isolation.
//!
//! The shared harness (the `make_state*` builders, `ServedProxy`, the
//! request helpers) lives in the crate root (`tests/api.rs`); `use
//! crate::*` pulls it in.

use crate::*;

/// Two backends with model-aware routing enabled (a `model_id` on both):
/// requests for `m1` may only run on backend 0, `m2` only on backend 1.
async fn make_state_multi_model() -> (
    AppState,
    MockLlama,
    MockLlama,
    tempfile::TempDir,
    tempfile::TempDir,
    tempfile::TempDir,
) {
    let kv0 = tempfile::tempdir().expect("kv0");
    let kv1 = tempfile::tempdir().expect("kv1");
    let mock0 = MockLlama::start_with_save_dir(BACKEND_MODEL, kv0.path()).await;
    let mock1 = MockLlama::start_with_save_dir(BACKEND_MODEL, kv1.path()).await;
    let td = tempfile::tempdir().expect("meta dir");
    let cfg = Config::new(
        vec![
            BackendConf {
                url: mock0.url(),
                n_slots: 1,
                slot_save_path: Some(kv0.path().to_string_lossy().into_owned()),
                kv_cache: true,
                model_id: Some("m1".into()),
                role: BackendRole::Both,
            },
            BackendConf {
                url: mock1.url(),
                n_slots: 1,
                slot_save_path: Some(kv1.path().to_string_lossy().into_owned()),
                kv_cache: true,
                model_id: Some("m2".into()),
                role: BackendRole::Both,
            },
        ],
        100, // words per block
        500, // big threshold words
        0.6, // LCP threshold
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0, // meta_max = unlimited
    );
    let c0 = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client 0"),
    );
    let c1 = Arc::new(
        LlamaClient::new(&cfg.backends[1].url, cfg.request_timeout, None).expect("client 1"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![
        Arc::clone(&c0) as Arc<dyn LlamaBackend>,
        Arc::clone(&c1) as Arc<dyn LlamaBackend>,
    ];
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
    (state, mock0, mock1, td, kv0, kv1)
}

/// Cache key the proxy computes for a routed request: the (lowercased)
/// requested model is part of the hash, unlike the legacy mode where the
/// backend-reported model is.
fn routed_key(model: &str, prefix: &str) -> String {
    lpcache::hashing::prefix_key_sha256(&format!("{model}\n{prefix}"))
}

#[tokio::test]
async fn multi_model_routes_by_request_model() {
    let (state, mock0, mock1, _td, _kv0, _kv1) = make_state_multi_model().await;
    let app = router(state);
    let content = words(600);
    // m1 -> backend 0 only
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": content }]
    });
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v["model"], "m1");
    assert_eq!(mock0.state.chat_bodies().await.len(), 1);
    assert!(mock1.state.chat_bodies().await.is_empty());
    // m2 -> backend 1 only
    let body = json!({
        "model": "m2",
        "stream": false,
        "messages": [{ "role": "user", "content": "small hi" }]
    });
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    assert_eq!(mock1.state.chat_bodies().await.len(), 1);
    assert_eq!(
        mock0.state.chat_bodies().await.len(),
        1,
        "backend 0 only saw its own model"
    );
    // matching is case-insensitive: M1 still routes to backend 0
    let body = json!({
        "model": "M1",
        "stream": false,
        "messages": [{ "role": "user", "content": "small hi 2" }]
    });
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    assert_eq!(mock0.state.chat_bodies().await.len(), 2);
    assert_eq!(mock1.state.chat_bodies().await.len(), 1);
}

#[tokio::test]
async fn multi_model_unknown_model_is_404() {
    let (state, mock0, mock1, td, _kv0, _kv1) = make_state_multi_model().await;
    let app = router(state);
    let body = json!({
        "model": "m9",
        "stream": false,
        "messages": [{ "role": "user", "content": "hi" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 404);
    let v = read_body(resp).await;
    let msg = v["error"].as_str().expect("error string");
    assert!(msg.contains("model not found: m9"), "{msg}");
    assert!(
        msg.contains("m1") && msg.contains("m2"),
        "lists the available models: {msg}"
    );
    // the request never reached a backend
    assert!(mock0.state.chat_bodies().await.is_empty());
    assert!(mock1.state.chat_bodies().await.is_empty());
    // and left no meta behind
    assert!(
        std::fs::read_dir(td.path()).unwrap().next().is_none(),
        "no meta file for a 404"
    );
}

#[tokio::test]
async fn multi_model_lists_configured_ids() {
    let (state, _mock0, _mock1, _td, _kv0, _kv1) = make_state_multi_model().await;
    let app = router(state);
    let resp = app.oneshot(get_req("/v1/models")).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    let ids: Vec<&str> = v["data"]
        .as_array()
        .expect("data array")
        .iter()
        .map(|m| m["id"].as_str().expect("id"))
        .collect();
    assert_eq!(ids, vec!["m1", "m2"]);
}

#[tokio::test]
async fn multi_model_cache_isolated_per_model() {
    let (state, mock0, mock1, td, kv0, kv1) = make_state_multi_model().await;
    let app = router(state);
    let content = words(600);
    let body1 = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": content.clone() }]
    });
    // 1) m1 + content: full prefill, saved on backend 0 as m1_{key1}
    let resp = app.clone().oneshot(post_json(&body1)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    let key1 = routed_key("m1", &content);
    assert!(
        kv0.path().join(format!("m1_{key1}")).exists(),
        "m1 KV file on backend 0's save dir"
    );
    assert!(
        td.path()
            .join(lpcache::hashing::meta_basename("m1", &key1))
            .exists(),
        "m1 meta file under its model-prefixed name"
    );

    // 2) the SAME prompt as m2: different key (the model is in the hash),
    // no restore of m1's cache, its own prefixed file on backend 1
    let body2 = json!({
        "model": "m2",
        "stream": false,
        "messages": [{ "role": "user", "content": content.clone() }]
    });
    let resp = app.clone().oneshot(post_json(&body2)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    let key2 = routed_key("m2", &content);
    assert_ne!(key1, key2, "the model id is part of the cache key");
    assert!(
        kv1.path().join(format!("m2_{key2}")).exists(),
        "m2 KV file on backend 1's save dir"
    );
    assert!(
        mock1.state.restores().await.is_empty(),
        "m2 never restores m1's cache"
    );
    assert_eq!(
        mock0.state.saves().await,
        vec![(0usize, format!("m1_{key1}"))]
    );
    assert_eq!(
        mock1.state.saves().await,
        vec![(0usize, format!("m2_{key2}"))]
    );

    // 3) rotate backend 0's slot off key1 (a near-identical m1 prompt: the
    // candidate key1 restore is a warm self-skip, then the new key is saved)
    let rot = format!("rotated {}", words(599));
    let body3 = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": rot.clone() }]
    });
    let resp = app.clone().oneshot(post_json(&body3)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    let key_rot = routed_key("m1", &rot);

    // 4) m1 + content again: the only m1 slot now runs key_rot, so the
    // restore of m1's own prefixed file is actually issued — on backend 0
    let resp = app.clone().oneshot(post_json(&body1)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    assert_eq!(
        mock0.state.restores().await,
        vec![(0usize, format!("m1_{key1}"))],
        "the restore carries the model-prefixed filename"
    );
    assert!(
        mock1.state.restores().await.is_empty(),
        "backend 1 is never touched by an m1 request"
    );
    // (no 3rd save: step 4 restored its own key, so the post-chat save is
    // skipped — the slot already runs key1)
    assert_eq!(
        mock0.state.saves().await,
        vec![
            (0usize, format!("m1_{key1}")),
            (0usize, format!("m1_{key_rot}")),
        ]
    );
    // all three m1 entries plus the m2 one are in META_DIR, each under its
    // own model-prefixed KV file
    for (m, k) in [("m1", &key1), ("m2", &key2), ("m1", &key_rot)] {
        assert!(
            td.path()
                .join(lpcache::hashing::meta_basename(m, k))
                .exists()
        );
    }
}
