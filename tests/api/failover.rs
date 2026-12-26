//! Failover and circuit-breaker e2e: dead-backend traffic failover,
//! connection-failure retry on another backend, probe recovery of a
//! cooled-down backend and slot distribution under failing backends.
//!
//! The shared harness (the `make_state*` builders, `ServedProxy`, the
//! request helpers) lives in the crate root (`tests/api.rs`); `use
//! crate::*` pulls it in.

use crate::*;

#[tokio::test]
async fn dead_backend_traffic_fails_over_to_live_backend() {
    // backend 0 = live mock, backend 1 = closed port (connection refused).
    // Big requests so saves stamp `last_used` and the free/LRU paths rotate.
    let mock = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("tempdir");
    let cfg = Config::new(
        vec![
            BackendConf {
                url: mock.url(),
                n_slots: 1,
                slot_save_path: None,
                kv_cache: true,
                model_id: None,
                role: BackendRole::Both,
            },
            BackendConf {
                url: "http://127.0.0.1:9".to_string(),
                n_slots: 1,
                slot_save_path: None,
                kv_cache: true,
                model_id: None,
                role: BackendRole::Both,
            },
        ],
        100,
        500,
        0.6,
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0,
    );
    let c0 =
        Arc::new(LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("c0"));
    let c1 =
        Arc::new(LlamaClient::new(&cfg.backends[1].url, cfg.request_timeout, None).expect("c1"));
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![
        Arc::clone(&c0) as Arc<dyn LlamaBackend>,
        Arc::clone(&c1) as Arc<dyn LlamaBackend>,
    ];
    let sm = Arc::new(
        SlotManager::new(&cfg.backends, clients.clone())
            .with_backend_cooldown(Duration::from_secs(60)),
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

    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": words(600) }]
    });
    let mut statuses = Vec::new();
    for _ in 0..4 {
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        statuses.push(resp.status().as_u16());
        let _ = to_bytes(resp.into_body(), usize::MAX).await;
    }
    // req1 -> (0,0) live -> 200 (the save stamps slot (0,0) used and records
    //        the key as running there)
    // req2 -> (1,0) free -> restore fails (backend dead) -> chat: connection
    //        refused -> breaker(be1) -> retried on (0,0) live -> 200
    //        (transparent failover; the retry's restore is skipped — the
    //        slot is already running the key from req1's save)
    // req3/4 -> be1 in cooldown -> (0,0) -> restore skipped (already running)
    assert_eq!(statuses, vec![200, 200, 200, 200]);
    // all chats (including the retry) landed on the live backend. Only req1
    // saved: req2's retry and req3/4 are warm self-restores (the slot was
    // already running the key, no backend call) and their meta file is still
    // on disk, so SKIP_SAVE_ON_SELF_RESTORE skips their redundant saves.
    let saves = mock.state.saves().await;
    assert_eq!(saves.len(), 1);
    // the only restore attempt was req2's doomed one on the dead backend
    // (unrecorded); the live backend's slot was already running the key, so
    // every restore targeting it was skipped
    let restores = mock.state.restores().await;
    assert!(restores.is_empty(), "restores: {restores:?}");
}

#[tokio::test]
async fn connection_failure_retries_on_other_backend() {
    // backend 0 = dead (its port is released -> connection refused),
    // backend 1 = live mock. A connection-level failure must be retried
    // once on the live backend, so the client sees 200 instead of 500.
    let port = free_port();
    let dead_url = format!("http://127.0.0.1:{port}");
    let live = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("tempdir");
    let cfg = Config::new(
        vec![
            BackendConf {
                url: dead_url,
                n_slots: 1,
                slot_save_path: None,
                kv_cache: true,
                model_id: None,
                role: BackendRole::Both,
            },
            BackendConf {
                url: live.url(),
                n_slots: 1,
                slot_save_path: None,
                kv_cache: true,
                model_id: None,
                role: BackendRole::Both,
            },
        ],
        100,
        500,
        0.6,
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0,
    );
    let c0 =
        Arc::new(LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("c0"));
    let c1 =
        Arc::new(LlamaClient::new(&cfg.backends[1].url, cfg.request_timeout, None).expect("c1"));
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
    let app = router(state);

    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hello" }]
    });
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(
        resp.status(),
        200,
        "the retry on the live backend must succeed"
    );
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    // exactly one chat reached a backend (the retry on the live one)
    assert_eq!(live.state.chat_bodies().await.len(), 1);
}

#[tokio::test]
async fn probe_recovers_cooled_down_backend() {
    // backend 0 = closed port, backend 1 = live mock. A failed request
    // trips backend 0's breaker (and transparently retries on backend 1);
    // probes report it as still down; once a server appears on its port,
    // one probe round recovers it and traffic returns to it.
    let port = free_port();
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().expect("addr");
    let dead_url = format!("http://{addr}");
    let live = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("tempdir");
    let cfg = Config::new(
        vec![
            BackendConf {
                url: dead_url,
                n_slots: 1,
                slot_save_path: None,
                kv_cache: true,
                model_id: None,
                role: BackendRole::Both,
            },
            BackendConf {
                url: live.url(),
                n_slots: 1,
                slot_save_path: None,
                kv_cache: true,
                model_id: None,
                role: BackendRole::Both,
            },
        ],
        100,
        500,
        0.6,
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0,
    );
    let c0 =
        Arc::new(LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("c0"));
    let c1 =
        Arc::new(LlamaClient::new(&cfg.backends[1].url, cfg.request_timeout, None).expect("c1"));
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![
        Arc::clone(&c0) as Arc<dyn LlamaBackend>,
        Arc::clone(&c1) as Arc<dyn LlamaBackend>,
    ];
    let sm = Arc::new(
        SlotManager::new(&cfg.backends, clients.clone())
            .with_backend_cooldown(Duration::from_secs(60)),
    );
    let (prefilter, result_store) = load_prefilter(&cfg);
    let state = AppState {
        config: Arc::new(cfg),
        clients,
        sm: Arc::clone(&sm),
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

    // same big prompt for all requests (one cache key; saves stamp slots)
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": words(600) }]
    });
    // req1: (0,0) dead -> breaker + transparent retry on (1,0) -> 200
    for i in 0..3 {
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        assert_eq!(resp.status(), 200, "request {i}");
        let _ = to_bytes(resp.into_body(), usize::MAX).await;
    }
    // only req1 saved on the live backend: req2/3 are warm self-restores
    // (slot (1,0) already running the key, no backend call) and their meta
    // file is still on disk, so SKIP_SAVE_ON_SELF_RESTORE skips their saves.
    assert_eq!(live.state.saves().await.len(), 1);

    // probe round 1: backend 0 is still down
    assert_eq!(sm.probe_down_backends().await, 0);

    // backend 0 comes back on the same port
    let recovered = MockLlama::start_on(BACKEND_MODEL, addr).await;
    assert_eq!(sm.probe_down_backends().await, 1, "probe must recover it");

    // req4: both slots are stamped now, so LRU picks the least recently
    // used one — (0,0), i.e. the just-recovered backend 0
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    assert_eq!(recovered.state.chat_bodies().await.len(), 1);
}

#[tokio::test]
async fn failing_backend_slots_do_not_pin_all_traffic() {
    // backend 0 = healthy mock, backend 1 = mock whose chats return HTTP 500.
    // A provider error does not trip the circuit breaker (the backend is
    // reachable), but the failed slot must be marked used so selection moves
    // on instead of pinning every request to the failing slot.
    let mock0 = MockLlama::start(BACKEND_MODEL).await;
    let mock1 = MockLlama::start(BACKEND_MODEL).await;
    mock1
        .state
        .chat_status
        .store(500, std::sync::atomic::Ordering::SeqCst);
    let td = tempfile::tempdir().expect("tempdir");
    let cfg = Config::new(
        vec![
            BackendConf {
                url: mock0.url(),
                n_slots: 2,
                slot_save_path: None,
                kv_cache: true,
                model_id: None,
                role: BackendRole::Both,
            },
            BackendConf {
                url: mock1.url(),
                n_slots: 2,
                slot_save_path: None,
                kv_cache: true,
                model_id: None,
                role: BackendRole::Both,
            },
        ],
        100,
        500,
        0.6,
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0,
    );
    let c0 =
        Arc::new(LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("c0"));
    let c1 =
        Arc::new(LlamaClient::new(&cfg.backends[1].url, cfg.request_timeout, None).expect("c1"));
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

    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": words(600) }]
    });
    let mut statuses = Vec::new();
    for _ in 0..5 {
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        statuses.push(resp.status().as_u16());
        let _ = to_bytes(resp.into_body(), usize::MAX).await;
    }
    // req1 -> (0,0) 200 (the save stamps it)
    // req2 -> (0,1) 200 (a successful self-restore stamps (0,1) running the
    //        key; its save is skipped by the default SKIP_SAVE_ON_SELF_RESTORE)
    // req3 -> (1,0) free -> provider 500 -> slot marked used
    // req4 -> (1,1) free -> provider 500 -> slot marked used
    // req5 -> no free slots -> LRU -> (0,0) -> 200
    // (without mark_used, req5 would have re-picked the still-"free" (1,0))
    assert_eq!(statuses, vec![200, 200, 500, 500, 200]);
    // req2's save was skipped (a cold self-restore whose 200 verified the
    // file) and req5's warm self-restore (the slot already running the key,
    // meta still on disk) skips too — mock0 saved for req1 only.
    assert_eq!(mock0.state.saves().await.len(), 1);
    assert_eq!(mock1.state.saves().await.len(), 0);
}
