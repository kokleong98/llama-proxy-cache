//! Operator control-plane e2e: the runtime backend drain/resume
//! endpoints and the caller-identity middleware (gating, bulk add,
//! revocation without a restart).
//!
//! The shared harness (the `make_state*` builders, `ServedProxy`, the
//! request helpers) lives in the crate root (`tests/api.rs`); `use
//! crate::*` pulls it in.

use crate::*;

/// `POST` with an empty body (the operator drain-control endpoints take no
/// body).
fn control_post(uri: &str) -> axum::http::Request<Body> {
    axum::http::Request::builder()
        .method("POST")
        .uri(uri)
        .body(Body::empty())
        .expect("request")
}

/// Two live mock backends behind the proxy (one slot each). Returns the
/// state plus the two mocks and the `SlotManager` handle (so a test can
/// run probe rounds directly — the 1 s background loop only runs in
/// `main`, not in the harness).
async fn make_two_backend_state() -> (
    AppState,
    MockLlama,
    MockLlama,
    Arc<SlotManager>,
    tempfile::TempDir,
) {
    let mock0 = MockLlama::start(BACKEND_MODEL).await;
    let mock1 = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("tempdir");
    let cfg = Config::new(
        vec![
            BackendConf {
                url: mock0.url(),
                n_slots: 1,
                slot_save_path: None,
                kv_cache: true,
                model_id: None,
                role: BackendRole::Both,
            },
            BackendConf {
                url: mock1.url(),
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
    let sm_keep = Arc::clone(&sm);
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
    (state, mock0, mock1, sm_keep, td)
}

#[tokio::test]
async fn backend_drain_resume_keeps_in_flight_and_reroutes() {
    let (state, mock0, mock1, _sm, _td) = make_two_backend_state().await;
    let app = router(state);

    let body = |marker: &str| {
        json!({
            "model": "m1",
            "stream": false,
            "messages": [{ "role": "user", "content": marker }]
        })
    };

    // req A: free tier -> be0's slot (first in insertion order)
    let r = app
        .clone()
        .oneshot(post_json(&body("marker-a")))
        .await
        .expect("resp");
    assert_eq!(r.status(), 200);
    let _ = to_bytes(r.into_body(), usize::MAX).await;
    assert_eq!(mock0.state.chat_bodies().await.len(), 1);

    // req B: be0's slot is used -> free tier -> be1's slot; the mock takes
    // 800 ms to produce the body, so the request stays in flight on be1
    mock1.state.set_chat_body_delay(Duration::from_millis(800));
    let fb = post_json(&body("marker-b"));
    let app_b = app.clone();
    let fut = tokio::spawn(async move {
        let r = app_b.oneshot(fb).await.expect("resp");
        (
            r.status().as_u16(),
            to_bytes(r.into_body(), usize::MAX).await.unwrap(),
        )
    });
    // wait until the request has actually reached backend 1
    for _ in 0..400 {
        if !mock1.state.chat_bodies().await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        !mock1.state.chat_bodies().await.is_empty(),
        "req B must reach be1"
    );

    // drain backend 1 while req B is in flight
    let r = app
        .clone()
        .oneshot(control_post("/_control/backends/1/drain"))
        .await
        .expect("resp");
    assert_eq!(r.status(), 200);
    let v: Value =
        serde_json::from_slice(&to_bytes(r.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(v["drained"], true);
    assert_eq!(v["down"], true);

    // the in-flight request finishes normally on the drained backend
    let (st, _) = fut.await.expect("join");
    assert_eq!(st, 200);
    mock1.state.set_chat_body_delay(Duration::ZERO);

    // new requests never land on the drained backend
    for marker in ["marker-c", "marker-d"] {
        let r = app
            .clone()
            .oneshot(post_json(&body(marker)))
            .await
            .expect("resp");
        assert_eq!(r.status(), 200);
        let _ = to_bytes(r.into_body(), usize::MAX).await;
    }
    let b1 = mock1.state.chat_bodies().await;
    assert_eq!(b1.len(), 1, "no new request may reach the drained backend");
    assert_eq!(b1[0]["messages"][0]["content"].as_str(), Some("marker-b"));

    // resume: the mock is healthy, so the inline probe re-joins it at once
    let r = app
        .clone()
        .oneshot(control_post("/_control/backends/1/resume"))
        .await
        .expect("resp");
    assert_eq!(r.status(), 200);
    let v: Value =
        serde_json::from_slice(&to_bytes(r.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(v["drained"], false);
    assert_eq!(v["rejoined"], true);

    // req E: both slots are used and be1's is the oldest (LRU) -> be1 again
    let r = app
        .clone()
        .oneshot(post_json(&body("marker-e")))
        .await
        .expect("resp");
    assert_eq!(r.status(), 200);
    let _ = to_bytes(r.into_body(), usize::MAX).await;
    let b1 = mock1.state.chat_bodies().await;
    assert_eq!(b1.len(), 2, "the resumed backend receives traffic again");
    assert_eq!(b1[1]["messages"][0]["content"].as_str(), Some("marker-e"));
}

#[tokio::test]
async fn drain_all_backends_503s_fast_then_resume_recovers() {
    let (state, _mock0, _mock1, _sm, _td) = make_two_backend_state().await;
    let app = router(state);

    for i in [0usize, 1] {
        let r = app
            .clone()
            .oneshot(control_post(&format!("/_control/backends/{i}/drain")))
            .await
            .expect("resp");
        assert_eq!(r.status(), 200);
        let _ = to_bytes(r.into_body(), usize::MAX).await;
    }

    // every backend drained -> no slot is eligible -> the request fails
    // fast with 503 (no 300 s acquire wait)
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "marker-x" }]
    });
    let t0 = std::time::Instant::now();
    let r = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r.status(), 503);
    let _ = to_bytes(r.into_body(), usize::MAX).await;
    assert!(t0.elapsed() < Duration::from_secs(5), "must fail fast");

    // resume both -> traffic flows again
    for i in [0usize, 1] {
        let r = app
            .clone()
            .oneshot(control_post(&format!("/_control/backends/{i}/resume")))
            .await
            .expect("resp");
        assert_eq!(r.status(), 200);
        let _ = to_bytes(r.into_body(), usize::MAX).await;
    }
    let r = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r.status(), 200);
    let _ = to_bytes(r.into_body(), usize::MAX).await;
}

#[tokio::test]
async fn resume_of_down_backend_stays_out_until_the_probe_sees_it() {
    let (state, _mock0, mock1, sm, _td) = make_two_backend_state().await;
    let app = router(state);

    let r = app
        .clone()
        .oneshot(control_post("/_control/backends/1/drain"))
        .await
        .expect("resp");
    assert_eq!(r.status(), 200);
    let _ = to_bytes(r.into_body(), usize::MAX).await;

    // the backend is still starting up when it is resumed
    mock1.state.set_models_down(true);
    let r = app
        .clone()
        .oneshot(control_post("/_control/backends/1/resume"))
        .await
        .expect("resp");
    assert_eq!(r.status(), 200);
    let v: Value =
        serde_json::from_slice(&to_bytes(r.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(v["drained"], false);
    assert_eq!(v["rejoined"], false, "unhealthy probe: not re-joined yet");

    // it stays out of rotation until it answers /v1/models
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "marker-y" }]
    });
    let r = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r.status(), 200);
    let _ = to_bytes(r.into_body(), usize::MAX).await;
    assert!(
        mock1.state.chat_bodies().await.is_empty(),
        "no request may reach the not-yet-healthy backend"
    );

    // the backend comes up; the next probe round (the 1 s background loop)
    // re-joins it
    mock1.state.set_models_down(false);
    assert_eq!(sm.probe_down_backends().await, 1);
    let r = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r.status(), 200);
    let _ = to_bytes(r.into_body(), usize::MAX).await;
    assert!(!mock1.state.chat_bodies().await.is_empty(), "re-joined");
}

#[tokio::test]
async fn control_endpoints_reject_bad_index_and_resume_is_idempotent() {
    let (state, _mock0, _mock1, _sm, _td) = make_two_backend_state().await;
    let app = router(state);

    for uri in ["/_control/backends/9/drain", "/_control/backends/9/resume"] {
        let r = app.clone().oneshot(control_post(uri)).await.expect("resp");
        assert_eq!(r.status(), 404, "{uri}");
        let _ = to_bytes(r.into_body(), usize::MAX).await;
    }

    // resuming a backend that was never drained is a harmless no-op (it
    // probes and reports it healthy)
    let r = app
        .clone()
        .oneshot(control_post("/_control/backends/0/resume"))
        .await
        .expect("resp");
    assert_eq!(r.status(), 200);
    let v: Value =
        serde_json::from_slice(&to_bytes(r.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(v["drained"], false);
    assert_eq!(v["rejoined"], true);
}

/// A GET request, optionally carrying an `Authorization` credential.
fn get_req_auth(uri: &str, auth: &str) -> axum::http::Request<Body> {
    axum::http::Request::builder()
        .method("GET")
        .uri(uri)
        .header(axum::http::header::AUTHORIZATION, auth)
        .body(Body::empty())
        .unwrap()
}

#[tokio::test]
async fn identity_middleware_gates_requests_and_revokes_without_restart() {
    let td = tempfile::TempDir::new().unwrap();
    let id_path = td.path().join("identities.json");
    std::fs::write(
        &id_path,
        serde_json::json!({ "identities": [
            { "id": "team-a", "key_sha256": lpcache::identity::key_hash_hex("sk-secret") }
        ] })
        .to_string(),
    )
    .unwrap();
    let reg = lpcache::identity::IdentityRegistry::load(&id_path).unwrap();
    let (mut state, _mock, _td) = make_state(1, None).await;
    state.identity = Some(Arc::new(reg));
    let app = router(state);

    // No credential / wrong credential: 401 before any backend work.
    let resp = app.clone().oneshot(get_req("/v1/models")).await.unwrap();
    assert_eq!(resp.status(), 401);
    let resp = app
        .clone()
        .oneshot(get_req_auth("/v1/models", "Bearer sk-wrong"))
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
    // A non-bearer scheme is not a credential either.
    let resp = app
        .clone()
        .oneshot(get_req_auth("/v1/models", "Basic sk-secret"))
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
    // Valid key: 200.
    let resp = app
        .clone()
        .oneshot(get_req_auth("/v1/models", "Bearer sk-secret"))
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // The control plane is not gated (trusted-network posture like the
    // other `/_control` routes) and the listing never exposes the raw
    // key — hashes only.
    let resp = app
        .clone()
        .oneshot(get_req("/_control/identity/list"))
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = read_body(resp).await;
    assert_eq!(body["identities"][0]["id"], "team-a");
    assert_eq!(
        body["identities"][0]["key_sha256"].as_str().unwrap().len(),
        64
    );
    assert!(!body.to_string().contains("sk-secret"));

    // Bulk import: a list of identities with raw keys in one call.
    let resp = app
        .clone()
        .oneshot(post_req(
            "/_control/identity/add",
            &serde_json::json!({ "identities": [
                { "id": "team-bulk-1", "key": "sk-bulk-1" },
                { "id": "team-bulk-2", "key": "sk-bulk-2" }
            ] }),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = read_body(resp).await;
    assert_eq!(body["ok"], true);
    assert_eq!(body["added"], 2);
    let resp = app
        .clone()
        .oneshot(get_req_auth("/v1/models", "Bearer sk-bulk-1"))
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    // A bad entry in the list rejects the whole call; nothing lands.
    let resp = app
        .clone()
        .oneshot(post_req(
            "/_control/identity/add",
            &serde_json::json!({ "identities": [
                { "id": "team-bulk-3", "key": "sk-bulk-3" },
                { "id": "team-bulk-4" }
            ] }),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);
    let resp = app
        .clone()
        .oneshot(get_req_auth("/v1/models", "Bearer sk-bulk-3"))
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);

    // Revocation without a restart: empty the file, reload, key dies.
    std::fs::write(
        &id_path,
        serde_json::json!({ "identities": [] }).to_string(),
    )
    .unwrap();
    let resp = app
        .clone()
        .oneshot(
            axum::http::Request::post("/_control/identity/reload")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let resp = app
        .oneshot(get_req_auth("/v1/models", "Bearer sk-secret"))
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}
