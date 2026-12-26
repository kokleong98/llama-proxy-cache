//! KV-cache lifecycle e2e: `META_MAX` pruning, the startup corrupt-meta
//! scan, the per-backend `kv_cache` flag, restore-candidate preference,
//! key affinity, the restore LRU touch, the stale-meta cleanup on
//! rejected restores and the legacy bare-meta migration.
//!
//! The shared harness (the `make_state*` builders, `ServedProxy`, the
//! request helpers) lives in the crate root (`tests/api.rs`); `use
//! crate::*` pulls it in.

use crate::*;

#[tokio::test]
async fn prune_removes_oldest_meta_and_kv_files() {
    // mock emulates --slot-save-path: each successful save creates a KV file
    let kv = tempfile::tempdir().expect("kv dir");
    let mock = MockLlama::start_with_save_dir(BACKEND_MODEL, kv.path()).await;
    let td = tempfile::tempdir().expect("meta dir");
    let cfg = Config::new(
        vec![BackendConf {
            url: mock.url(),
            n_slots: 2,
            slot_save_path: Some(kv.path().to_string_lossy().into_owned()),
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
    .with_meta_max(2);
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
    let app = router(state);

    // three distinct "big" requests (each > 500 words, first block differs
    // so none of them restores a previous one)
    let mut keys = Vec::new();
    for i in 0..3 {
        let prefix = format!("prompt{i} {}", words(518));
        keys.push(expected_key(&prefix));
        let body = json!({
            "model": "m1",
            "stream": false,
            "messages": [{ "role": "user", "content": prefix }]
        });
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        assert_eq!(resp.status(), 200);
        // make the LRU order deterministic (write order)
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(mock.state.saves().await.len(), 3);

    // META_MAX=2: the oldest entry (request 0) is pruned, meta AND KV file
    assert!(
        !td.path().join(meta_name(&keys[0])).exists(),
        "oldest meta file should be pruned"
    );
    assert!(
        !kv.path().join(kv_name(&keys[0])).exists(),
        "oldest KV file should be pruned"
    );
    // the two newer entries survive in both places
    for key in &keys[1..] {
        assert!(td.path().join(meta_name(key)).exists());
        assert!(kv.path().join(kv_name(key)).exists());
    }
}

#[tokio::test]
async fn startup_scan_removes_corrupt_meta_keeps_orphan_kv_by_default() {
    // The startup meta scan (main.rs runs it before the listener binds)
    // removes corrupt .meta.json files; by default (STARTUP_CLEANUP_KV
    // unset) the orphan KV files are left in place.
    let kv = tempfile::tempdir().expect("kv dir");
    let td = tempfile::tempdir().expect("meta dir");
    let good = "g000000000000000000000000000000000000000000000000000000000000000";
    let corrupt = "c00000000000000000000000000000000000000000000000000000000000000";
    let other = "o000000000000000000000000000000000000000000000000000000000000000";
    lpcache::hashing::write_meta(td.path(), good, "p", &["b".into()], 100, BACKEND_MODEL).unwrap();
    std::fs::write(td.path().join(format!("{corrupt}.meta.json")), "not json").unwrap();
    std::fs::write(
        td.path().join(format!("{other}.meta.json")),
        r#"{"key": "oops"}"#,
    )
    .unwrap();
    for k in [good, corrupt, other] {
        std::fs::write(kv.path().join(format!("{BACKEND_MODEL}_{k}")), b"kv").unwrap();
    }
    std::fs::write(kv.path().join(good), b"kv").unwrap(); // legacy bare name
    let cfg = Config::new(
        vec![BackendConf {
            url: "http://127.0.0.1:1".to_string(),
            n_slots: 1,
            slot_save_path: Some(kv.path().to_string_lossy().into_owned()),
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
    );
    let (meta_removed, kv_removed) = startup_meta_cleanup(&cfg);
    assert_eq!((meta_removed, kv_removed), (2, 0));
    // corrupt metas gone, the good one (and its KV files) intact
    assert!(!td.path().join(format!("{corrupt}.meta.json")).exists());
    assert!(!td.path().join(format!("{other}.meta.json")).exists());
    assert!(td.path().join(meta_name(good)).exists());
    // orphan KV files left in place (flag unset)
    assert!(
        kv.path()
            .join(format!("{BACKEND_MODEL}_{corrupt}"))
            .exists()
    );
    assert!(kv.path().join(format!("{BACKEND_MODEL}_{other}")).exists());
    assert!(kv.path().join(format!("{BACKEND_MODEL}_{good}")).exists());
    assert!(kv.path().join(good).exists());
}

#[tokio::test]
async fn startup_scan_with_cleanup_flag_removes_orphan_kv() {
    // With STARTUP_CLEANUP_KV=true the startup scan also removes the
    // orphan KV files of the corrupt metas (bare and model-prefixed
    // names), leaving the healthy entry's files intact.
    let kv = tempfile::tempdir().expect("kv dir");
    let td = tempfile::tempdir().expect("meta dir");
    let good = "g000000000000000000000000000000000000000000000000000000000000000";
    let corrupt = "c00000000000000000000000000000000000000000000000000000000000000";
    let other = "o000000000000000000000000000000000000000000000000000000000000000";
    lpcache::hashing::write_meta(td.path(), good, "p", &["b".into()], 100, BACKEND_MODEL).unwrap();
    std::fs::write(td.path().join(format!("{corrupt}.meta.json")), "not json").unwrap();
    std::fs::write(
        td.path().join(format!("{other}.meta.json")),
        r#"{"key": "oops"}"#,
    )
    .unwrap();
    for k in [good, corrupt, other] {
        std::fs::write(kv.path().join(format!("{BACKEND_MODEL}_{k}")), b"kv").unwrap();
    }
    std::fs::write(kv.path().join(corrupt), b"kv").unwrap(); // legacy bare name
    let cfg = Config::new(
        vec![BackendConf {
            url: "http://127.0.0.1:1".to_string(),
            n_slots: 1,
            slot_save_path: Some(kv.path().to_string_lossy().into_owned()),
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
    .with_startup_cleanup_kv(true);
    let (meta_removed, kv_removed) = startup_meta_cleanup(&cfg);
    assert_eq!((meta_removed, kv_removed), (2, 3));
    // corrupt metas and their orphan KV files (prefixed + legacy bare) gone
    assert!(!td.path().join(format!("{corrupt}.meta.json")).exists());
    assert!(!td.path().join(format!("{other}.meta.json")).exists());
    assert!(
        !kv.path()
            .join(format!("{BACKEND_MODEL}_{corrupt}"))
            .exists()
    );
    assert!(!kv.path().join(corrupt).exists());
    assert!(!kv.path().join(format!("{BACKEND_MODEL}_{other}")).exists());
    // healthy entry untouched
    assert!(td.path().join(meta_name(good)).exists());
    assert!(kv.path().join(format!("{BACKEND_MODEL}_{good}")).exists());
}

#[tokio::test]
async fn kv_cache_disabled_backend_never_saves_or_restores() {
    // A backend with kv_cache=false must never be asked to save or restore
    // the KV cache, and no meta file is written for requests it serves.
    let kv = tempfile::tempdir().expect("kv dir");
    let mock = MockLlama::start_with_save_dir(BACKEND_MODEL, kv.path()).await;
    let td = tempfile::tempdir().expect("meta dir");
    let cfg = Config::new(
        vec![BackendConf {
            url: mock.url(),
            n_slots: 2,
            slot_save_path: Some(kv.path().to_string_lossy().into_owned()),
            kv_cache: false,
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
    );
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
    let app = router(state);

    let prefix = format!("promptA {}", words(518));
    let key = expected_key(&prefix);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": prefix }]
    });

    // a "big" request: served fine, but nothing is saved or written
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    assert!(
        mock.state.saves().await.is_empty(),
        "no KV save on a kv_cache=false backend"
    );
    assert!(
        !td.path().join(meta_name(&key)).exists(),
        "no meta file written for a kv_cache=false backend"
    );

    // identical request again: no restore is attempted either
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    assert!(
        mock.state.restores().await.is_empty(),
        "no restore on a kv_cache=false backend"
    );
    assert!(mock.state.saves().await.is_empty());
}

#[tokio::test]
async fn kv_cache_disabled_backend_skips_stream_save() {
    // The streaming reader's cleanup must honor the per-backend `kv_cache`
    // flag exactly like the non-streaming save sites: no save call, no meta
    // file, no restore — even though the streaming path historically saved
    // unconditionally (regression: the gate was first added only to the
    // JSON save sites).
    let kv = tempfile::tempdir().expect("kv dir");
    let mock = MockLlama::start_with_save_dir(BACKEND_MODEL, kv.path()).await;
    let td = tempfile::tempdir().expect("meta dir");
    let cfg = Config::new(
        vec![BackendConf {
            url: mock.url(),
            n_slots: 2,
            slot_save_path: Some(kv.path().to_string_lossy().into_owned()),
            kv_cache: false,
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
    );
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
    let app = router(state);

    let prefix = format!("promptA {}", words(518));
    let key = expected_key(&prefix);
    let body = json!({
        "model": "m1",
        "stream": true,
        "messages": [{ "role": "user", "content": prefix }]
    });

    // Stream a "big" request through the kv-disabled backend.
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let ctype = resp
        .headers()
        .get("content-type")
        .expect("content-type")
        .to_str()
        .expect("str")
        .to_string();
    assert!(
        ctype.starts_with("text/event-stream"),
        "content-type: {ctype}"
    );
    let bytes = to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("stream body");
    let text = String::from_utf8_lossy(&bytes).to_string();
    assert!(text.contains("[DONE]"), "body: {text}");

    // The reader task ran its cleanup before ending the body: it must not
    // have saved or written a meta file.
    assert!(
        mock.state.saves().await.is_empty(),
        "no KV save on a kv_cache=false backend (stream)"
    );
    assert!(
        !td.path().join(meta_name(&key)).exists(),
        "no meta file written for a kv_cache=false backend (stream)"
    );

    // And a repeat must not attempt a restore either.
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    assert!(
        mock.state.restores().await.is_empty(),
        "no restore on a kv_cache=false backend (stream)"
    );
    assert!(mock.state.saves().await.is_empty());
}

#[tokio::test]
async fn kv_restore_prefers_kv_enabled_backend() {
    // backend 0: kv_cache=true, backend 1: kv_cache=false. KV saves and
    // restores must only ever hit backend 0.
    let kv0 = tempfile::tempdir().expect("kv dir 0");
    let kv1 = tempfile::tempdir().expect("kv dir 1");
    let mock0 = MockLlama::start_with_save_dir(BACKEND_MODEL, kv0.path()).await;
    let mock1 = MockLlama::start_with_save_dir(BACKEND_MODEL, kv1.path()).await;
    let td = tempfile::tempdir().expect("meta dir");
    let cfg = Config::new(
        vec![
            BackendConf {
                // two slots: request 2's restore lands on the fresh (0,1)
                // (the single free slot of a kv-enabled backend) instead of
                // (0,0), which already runs the key after request 1's save
                url: mock0.url(),
                n_slots: 2,
                slot_save_path: Some(kv0.path().to_string_lossy().into_owned()),
                kv_cache: true,
                model_id: None,
                role: BackendRole::Both,
            },
            BackendConf {
                url: mock1.url(),
                n_slots: 1,
                slot_save_path: Some(kv1.path().to_string_lossy().into_owned()),
                kv_cache: false,
                model_id: None,
                role: BackendRole::Both,
            },
        ],
        100, // words per block
        500, // big threshold words
        0.6, // LCP threshold
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0,
    );
    let c0 = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let c1 = Arc::new(
        LlamaClient::new(&cfg.backends[1].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![
        Arc::clone(&c0) as Arc<dyn LlamaBackend>,
        Arc::clone(&c1) as Arc<dyn LlamaBackend>,
    ];
    let sm = Arc::new(
        SlotManager::new(&cfg.backends, clients.clone()).with_routing_policy(RoutingPolicy::Lru),
    );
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
    let app = router(state);

    let prefix = format!("promptA {}", words(518));
    let key = expected_key(&prefix);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": prefix }]
    });

    // request 1: free-slot pick lands on backend 0 (insertion order); the
    // KV save + meta write happen there, never on backend 1
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    assert_eq!(mock0.state.saves().await.len(), 1);
    assert!(mock1.state.saves().await.is_empty());
    assert!(td.path().join(meta_name(&key)).exists());

    // request 2 (same key): the restore lookup finds the candidate and the
    // restore must be issued on the kv-enabled backend only
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    assert_eq!(mock0.state.restores().await.len(), 1);
    assert!(
        mock1.state.restores().await.is_empty(),
        "restore never targets a kv_cache=false backend"
    );
    assert!(mock1.state.saves().await.is_empty());
    assert!(
        !kv1.path().join(kv_name(&key)).exists(),
        "no KV file on the disabled backend"
    );
}

#[tokio::test]
async fn restore_works_after_prune_and_pruned_key_falls_back() {
    // META_MAX=2: after three distinct saves the oldest entry (A) is
    // pruned (meta AND KV file). Then verify that:
    //   (a) a request matching a *surviving* entry (B) is still restored
    //       (restore keeps working after a prune operation), and
    //   (b) a request matching the *pruned* entry (A) is not restored
    //       (its meta is gone -> full prefill) but is re-saved afterwards.
    let kv = tempfile::tempdir().expect("kv dir");
    let mock = MockLlama::start_with_save_dir(BACKEND_MODEL, kv.path()).await;
    let td = tempfile::tempdir().expect("meta dir");
    let cfg = Config::new(
        vec![BackendConf {
            url: mock.url(),
            n_slots: 2,
            slot_save_path: Some(kv.path().to_string_lossy().into_owned()),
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
    .with_meta_max(2);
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
    let app = router(state);

    // three distinct "big" requests (first blocks differ -> no restores);
    // after the 3rd save META_MAX=2 prunes the oldest entry (A)
    let pa = format!("promptA {}", words(518));
    let pb = format!("promptB {}", words(518));
    let pc = format!("promptC {}", words(518));
    for p in [&pa, &pb, &pc] {
        let body = json!({
            "model": "m1",
            "stream": false,
            "messages": [{ "role": "user", "content": p }]
        });
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        assert_eq!(resp.status(), 200);
        let _ = to_bytes(resp.into_body(), usize::MAX).await;
        // keep the LRU order deterministic (same pattern as
        // prune_removes_oldest_meta_and_kv_files)
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let key_a = expected_key(&pa);
    let key_b = expected_key(&pb);
    assert!(
        !td.path().join(meta_name(&key_a)).exists(),
        "A must be pruned after the 3rd save"
    );
    assert!(td.path().join(meta_name(&key_b)).exists());
    assert!(!kv.path().join(kv_name(&key_a)).exists());
    assert!(kv.path().join(kv_name(&key_b)).exists());

    // (a) the surviving entry B is still matched after the prune: B + a
    // short tail -> LCP ratio 5/6 >= 0.6 -> restore candidate key_b. The
    // LRU pick lands on the slot that already runs key_b (B's own save),
    // so the restore is skipped — no backend restore call is made.
    let pb_tail = format!("{pb} tail x y z");
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": pb_tail }]
    });
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    let calls = mock.state.calls.lock().await;
    assert!(
        calls.restores.is_empty(),
        "restore skipped: slot already runs key_b"
    );
    drop(calls);
    // the post-save prune kept the bound at META_MAX
    let n_meta = std::fs::read_dir(td.path())
        .expect("read meta dir")
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().ends_with(".meta.json"))
        .count();
    assert!(n_meta <= 2, "meta bound exceeded: {n_meta}");

    // (a2) the exact prompt B again: candidate key_b at ratio 1.0 (the
    // highest, so uniquely best). The LRU pick is the *other* slot (still
    // running C's key), so the restore is actually issued there — restore
    // keeps working after the prune.
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": pb }]
    });
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    let calls = mock.state.calls.lock().await;
    assert_eq!(calls.restores, vec![(0usize, kv_name(&key_b))]);
    drop(calls);

    // (b) the pruned entry A: no meta -> no restore candidate -> full
    // prefill; the response is still 200 and A is re-saved (meta + KV
    // come back, and the prune keeps the bound at META_MAX)
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": pa }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    let calls = mock.state.calls.lock().await;
    // no new restore happened for the pruned key A
    assert_eq!(calls.restores, vec![(0usize, kv_name(&key_b))]);
    drop(calls);
    assert!(
        td.path().join(meta_name(&key_a)).exists(),
        "A must be re-saved after the fallback prefill"
    );
    assert!(kv.path().join(kv_name(&key_a)).exists());
    let n_meta = std::fs::read_dir(td.path())
        .expect("read meta dir")
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().ends_with(".meta.json"))
        .count();
    assert_eq!(n_meta, 2, "bound must hold after the re-save");
}

#[tokio::test]
async fn key_affinity_avoids_redundant_restore() {
    // A, B, A traffic on 3 slots. Under the default `lru` policy the
    // repeat of A is picked on the free slot 2 (running nothing) and
    // issues a redundant restore call; under `key_affinity` it is picked
    // on the idle slot that already runs A's key, so the restore becomes
    // a zero-wire-call skip.
    async fn build(
        policy: lpcache::config::RoutingPolicy,
    ) -> (AppState, MockLlama, tempfile::TempDir, tempfile::TempDir) {
        let kv = tempfile::tempdir().expect("kv dir");
        let mock = MockLlama::start_with_save_dir(BACKEND_MODEL, kv.path()).await;
        let td = tempfile::tempdir().expect("meta dir");
        let cfg = Config::new(
            vec![BackendConf {
                url: mock.url(),
                n_slots: 3,
                slot_save_path: Some(kv.path().to_string_lossy().into_owned()),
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
        .with_slot_routing_policy(policy);
        let client = Arc::new(
            LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
        );
        let clients: Vec<Arc<dyn LlamaBackend>> =
            vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
        let sm =
            Arc::new(SlotManager::new(&cfg.backends, clients.clone()).with_routing_policy(policy));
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
        (state, mock, kv, td)
    }

    async fn chat(app: &axum::Router, prompt: &str) {
        let body = json!({
            "model": "m1",
            "stream": false,
            "messages": [{ "role": "user", "content": prompt }]
        });
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        assert_eq!(resp.status(), 200);
        let _ = to_bytes(resp.into_body(), usize::MAX).await;
    }

    let pa = format!("promptA {}", words(518));
    let pb = format!("promptB {}", words(518));

    // under `lru`: the repeat of A lands on free slot 2 -> one restore
    let (state, mock, kv, td) = build(lpcache::config::RoutingPolicy::Lru).await;
    let app = router(state);
    chat(&app, &pa).await; // saved on slot 0
    chat(&app, &pb).await; // saved on slot 1 (first free slot)
    chat(&app, &pa).await; // picked on free slot 2 -> redundant restore
    let calls = mock.state.calls.lock().await;
    assert_eq!(
        calls.restores.len(),
        1,
        "lru: the repeat of A needs a restore wire call"
    );
    drop(calls);
    drop((kv, td));

    // `key_affinity`: the repeat of A lands on the idle slot running A
    // -> the restore is skipped, no wire call at all
    let (state, mock, kv, td) = build(lpcache::config::RoutingPolicy::KeyAffinity).await;
    let app = router(state);
    chat(&app, &pa).await;
    chat(&app, &pb).await;
    chat(&app, &pa).await;
    let calls = mock.state.calls.lock().await;
    assert!(
        calls.restores.is_empty(),
        "key_affinity: the repeat of A must not issue a restore"
    );
    drop(calls);
    drop((kv, td));
}

#[tokio::test]
async fn restore_touches_lru_timestamp_so_prune_keeps_hot_entry() {
    // META_MAX=2: saves A, B, C prune A. Then B+tail matches B and saves the
    // new key B'. The LRU pick is the slot that already runs B (B's own
    // save), so the restore is skipped — but the acquire still counts as
    // restored and must bump B's LRU meta timestamp (README: pruning is by
    // last save/restore time), so B's own post-save prune evicts C — the
    // true oldest — and NOT the just-restored B. (Without the touch, B —
    // the oldest by last *save* — would be evicted by the very request that
    // just used it.)
    let kv = tempfile::tempdir().expect("kv dir");
    let mock = MockLlama::start_with_save_dir(BACKEND_MODEL, kv.path()).await;
    let td = tempfile::tempdir().expect("meta dir");
    let cfg = Config::new(
        vec![BackendConf {
            url: mock.url(),
            n_slots: 2,
            slot_save_path: Some(kv.path().to_string_lossy().into_owned()),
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
    .with_meta_max(2);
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
    let app = router(state);

    // three distinct "big" requests; after the 3rd save A is pruned
    let pa = format!("promptA {}", words(518));
    let pb = format!("promptB {}", words(518));
    let pc = format!("promptC {}", words(518));
    for p in [&pa, &pb, &pc] {
        let body = json!({
            "model": "m1",
            "stream": false,
            "messages": [{ "role": "user", "content": p }]
        });
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        assert_eq!(resp.status(), 200);
        let _ = to_bytes(resp.into_body(), usize::MAX).await;
        // keep the LRU order deterministic (same pattern as
        // prune_removes_oldest_meta_and_kv_files)
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let key_a = expected_key(&pa);
    let key_b = expected_key(&pb);
    let key_c = expected_key(&pc);
    assert!(!td.path().join(meta_name(&key_a)).exists());

    // B + a short tail -> candidate key_b; the LRU pick is the slot that
    // already runs key_b (B's own save) -> the restore is skipped (no
    // backend restore call), and B' is saved
    let pb_tail = format!("{pb} tail x y z");
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": pb_tail }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    assert!(
        mock.state.calls.lock().await.restores.is_empty(),
        "restore skipped: the picked slot already runs key_b"
    );

    // the restore bumped B's timestamp -> the post-save prune evicts C
    // (the true oldest) and the just-restored B survives
    assert!(
        td.path().join(meta_name(&key_b)).exists(),
        "a just-restored entry must survive its own post-save prune"
    );
    assert!(
        !td.path().join(meta_name(&key_c)).exists(),
        "the true oldest entry (C) must be pruned instead"
    );
    let n_meta = std::fs::read_dir(td.path())
        .expect("read meta dir")
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().ends_with(".meta.json"))
        .count();
    assert_eq!(n_meta, 2, "bound must hold");
}

/// State with a mock that emulates `--slot-save-path` (successful saves
/// create a KV file) and an explicit META_MAX. Pinned to the `lru` routing
/// policy: its callers exercise the LRU pick's restore wire calls (under
/// the `key_affinity` default the restore would be skipped on a slot
/// already running the key).
async fn make_state_with_save_dir(
    kv: &std::path::Path,
    meta_max: usize,
) -> (AppState, MockLlama, tempfile::TempDir) {
    let mock = MockLlama::start_with_save_dir(BACKEND_MODEL, kv).await;
    let td = tempfile::tempdir().expect("meta dir");
    let cfg = Config::new(
        vec![BackendConf {
            url: mock.url(),
            n_slots: 2,
            slot_save_path: Some(kv.to_string_lossy().into_owned()),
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
    .with_meta_max(meta_max);
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
    let sm = Arc::new(
        SlotManager::new(&cfg.backends, clients.clone()).with_routing_policy(RoutingPolicy::Lru),
    );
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
    (state, mock, td)
}

#[tokio::test]
async fn restore_rejected_cleans_up_stale_meta() {
    // Orphaned meta: the KV file is gone from `--slot-save-path` but the
    // meta entry survived (e.g. manual cleanup). A matching request gets a
    // *rejected* restore (400) and falls back to full prefill. The proxy
    // must then remove the stale meta so later requests stop retrying a
    // doomed restore — but only when the KV file is verifiably absent
    // from every configured slot-save dir (a 400 with the file still
    // present may be transient, e.g. "no available space in KV cache").
    let kv = tempfile::tempdir().expect("kv dir");
    let (state, mock, td) = make_state_with_save_dir(kv.path(), 0).await; // 0 = unlimited
    let app = router(state);

    let prefix = format!("prompt {}", words(518));
    let key1 = expected_key(&prefix);
    let tail = format!("{prefix} tail words");
    let key2 = expected_key(&tail);

    // 1) save key1 (the mock creates its KV file)
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": prefix }]
    });
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    assert!(td.path().join(meta_name(&key1)).exists());
    assert!(kv.path().join(kv_name(&key1)).exists());

    // 2) orphan key1's meta and make the backend reject restores
    std::fs::remove_file(kv.path().join(kv_name(&key1))).expect("rm kv");
    mock.state.restore_status.store(400, Ordering::SeqCst);

    // 3) matching request: rejected restore -> full prefill -> key2 saved;
    //    the cleanup must remove key1's stale meta (KV absent everywhere)
    let body2 = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": tail }]
    });
    let resp = app.clone().oneshot(post_json(&body2)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    assert!(
        !td.path().join(meta_name(&key1)).exists(),
        "stale meta must be removed after a rejected restore"
    );
    assert!(td.path().join(meta_name(&key2)).exists());
    assert!(kv.path().join(kv_name(&key2)).exists());

    // 4) same request again: key2's restore is rejected too, but its KV
    //    file still exists -> the meta must be KEPT
    let resp = app.clone().oneshot(post_json(&body2)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    assert!(
        td.path().join(meta_name(&key2)).exists(),
        "meta with a present KV file must be kept on a rejected restore"
    );

    // 5) orphan key2 as well. Both slots run key2 right now (their saves
    //    recorded it), so a restore of key2 would be skipped and the
    //    cleanup (which needs a *rejected* restore) could not fire: first
    //    rotate both slots off key2 with two unrelated big prompts, then a
    //    key2-matching request hits a slot that does not run key2 ->
    //    rejected restore -> the cleanup removes key2's stale meta (the
    //    request itself then saves a fresh entry, key3)
    std::fs::remove_file(kv.path().join(kv_name(&key2))).expect("rm kv");
    for p in ["promptU", "promptV"] {
        let filler = format!("{p} {}", words(518));
        let body = json!({
            "model": "m1",
            "stream": false,
            "messages": [{ "role": "user", "content": filler }]
        });
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        assert_eq!(resp.status(), 200);
        let _ = to_bytes(resp.into_body(), usize::MAX).await;
    }
    let tail3 = format!("{tail} more words");
    let key3 = expected_key(&tail3);
    let body3 = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": tail3 }]
    });
    let resp = app.clone().oneshot(post_json(&body3)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    assert!(!td.path().join(meta_name(&key2)).exists());
    assert!(td.path().join(meta_name(&key3)).exists());
}

#[tokio::test]
async fn restore_rejected_keeps_meta_when_save_dir_unvisible() {
    // When the configured slot-save dir is not visible from the proxy's
    // host (e.g. a remote backend), a rejected restore can't be verified
    // as "file gone" -> the meta must be kept (status quo).
    let mock = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("meta dir");
    let cfg = Config::new(
        vec![BackendConf {
            url: mock.url(),
            n_slots: 2,
            slot_save_path: Some("/nonexistent/lpcache-unvisible-dir".to_string()),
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
    .with_meta_max(0); // 0 = unlimited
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
    let app = router(state);

    let prefix = format!("prompt {}", words(518));
    let key1 = expected_key(&prefix);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": prefix }]
    });
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    assert!(td.path().join(meta_name(&key1)).exists());

    mock.state.restore_status.store(400, Ordering::SeqCst);
    let tail = format!("{prefix} tail words");
    let body2 = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": tail }]
    });
    let resp = app.clone().oneshot(post_json(&body2)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    assert!(
        td.path().join(meta_name(&key1)).exists(),
        "meta must be kept when the slot-save dir is not visible locally"
    );
}

#[tokio::test]
async fn legacy_bare_meta_file_is_migrated_to_prefixed_name_on_next_save() {
    // A meta file written by a pre-model-prefix build (`{key}.meta.json`)
    // must be migrated to `{lowercase(model_id)}_{key}.meta.json` by the
    // next save of that key — the key exists under exactly one name.
    let (app, _mock, td) = make_app().await;
    let content = words(600); // > 500 -> "big" -> saves + writes meta
    let key = expected_key(&content);
    let bare = format!("{key}.meta.json");
    let prefixed = meta_name(&key);
    // a legacy bare meta file for this key
    std::fs::write(
        td.path().join(&bare),
        r#"{"key":"x","model_id":"m","prefix_len":1,"wpb":100,"blocks":[],"timestamp":1.0}"#,
    )
    .unwrap();
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": content }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    assert!(
        td.path().join(&prefixed).exists(),
        "meta file must be written under the model-prefixed name ({prefixed})"
    );
    assert!(
        !td.path().join(&bare).exists(),
        "the legacy bare file must be migrated away"
    );
}
