//! Core request-pipeline e2e: `/v1/models`, the non-streaming and
//! streaming chat flows (small + big requests, KV save/restore), the
//! PD-disaggregation handoff, the client-cancel aborts and the provider
//! error mapping.
//!
//! The shared harness (the `make_state*` builders, `ServedProxy`, the
//! request helpers) lives in the crate root (`tests/api.rs`); `use
//! crate::*` pulls it in.

use crate::*;

#[tokio::test]
async fn models_endpoint_returns_configured_id() {
    let (app, _mock, _td) = make_app().await;
    let resp = app.oneshot(get_req("/v1/models")).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v, json!({ "data": [{ "id": "llama.cpp" }] }));
}

#[tokio::test]
async fn nonstream_small_request_no_save_no_meta() {
    let (app, mock, td) = make_app().await;
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hello world" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v["choices"][0]["message"]["content"], "mock reply");

    let calls = mock.state.calls.lock().await;
    assert_eq!(calls.chat_bodies.len(), 1);
    let sent = &calls.chat_bodies[0];
    // root fields (as set by app.py + the client's slot pin)
    assert_eq!(sent["model"], "m1");
    assert_eq!(sent["cache_prompt"], false);
    assert_eq!(sent["n_keep"], -1);
    assert_eq!(sent["_slot_id"], 0);
    assert_eq!(sent["slot_id"], 0);
    assert_eq!(sent["id_slot"], 0);
    // options
    assert_eq!(sent["options"]["slot_id"], 0);
    assert_eq!(sent["options"]["id_slot"], 0);
    assert_eq!(sent["options"]["n_keep"], -1);
    assert_eq!(sent["options"]["cache_prompt"], false);
    // query
    let q = &calls.chat_queries[0];
    assert!(q.contains(&("slot_id".to_string(), "0".to_string())));
    assert!(q.contains(&("id_slot".to_string(), "0".to_string())));
    // small request: no save, no restore, no meta files
    assert!(calls.saves.is_empty());
    assert!(calls.restores.is_empty());
    assert_eq!(std::fs::read_dir(td.path()).expect("read dir").count(), 0);
}

#[tokio::test]
async fn small_requests_move_on_to_the_next_free_slot() {
    // Regression: a successful small JSON request never saves, so without an
    // explicit `mark_used` on the success path the first slot stayed in the
    // "never used" free tier forever (the tier scans in insertion order) and
    // intercepted every small request — all other slots sat idle.
    let (app, mock, _td) = make_app().await; // 1 backend, 2 slots
    for i in 0..3 {
        let body = json!({
            "model": "m1",
            "stream": false,
            "messages": [{ "role": "user", "content": format!("small prompt {i}") }]
        });
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        assert_eq!(resp.status(), 200);
        let _ = to_bytes(resp.into_body(), usize::MAX).await.expect("body");
    }
    let calls = mock.state.calls.lock().await;
    assert_eq!(calls.chat_bodies.len(), 3);
    // free tier: the never-used slots in insertion order, then LRU rotation
    assert_eq!(calls.chat_bodies[0]["options"]["slot_id"], 0);
    assert_eq!(calls.chat_bodies[1]["options"]["slot_id"], 1);
    assert_eq!(calls.chat_bodies[2]["options"]["slot_id"], 0); // LRU: slot 0 is oldest
    assert!(calls.saves.is_empty(), "small requests never save");
}

#[tokio::test]
async fn nonstream_big_request_saves_and_writes_meta() {
    let (app, mock, td) = make_app().await;
    let content = words(600); // > 500 -> "big"
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": content.clone() }]
    });
    let key = expected_key(&content);

    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v["choices"][0]["message"]["content"], "mock reply");

    let calls = mock.state.calls.lock().await;
    assert_eq!(calls.saves, vec![(0usize, kv_name(&key))]);
    assert_eq!(calls.chat_bodies[0]["cache_prompt"], true);
    assert!(calls.restores.is_empty());

    let meta_path = td.path().join(meta_name(&key));
    assert!(meta_path.exists(), "meta file missing: {meta_path:?}");
    let meta: Value =
        serde_json::from_str(&std::fs::read_to_string(&meta_path).expect("read meta"))
            .expect("meta json");
    assert_eq!(meta["key"], key);
    assert_eq!(meta["model_id"], BACKEND_MODEL);
    assert_eq!(meta["wpb"], 100);
    assert_eq!(meta["blocks"].as_array().expect("blocks").len(), 6);
    assert_eq!(meta["prefix_len"], content.chars().count());
    assert!(meta["timestamp"].as_f64().expect("ts") > 0.0);
}
#[tokio::test]
async fn second_big_request_restores_saved_cache() {
    let (app, mock, _td) = make_app_lru().await;
    let a = words(600);
    // 1st request: no meta exists yet -> no restore, saves key_a
    let body1 = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": a.clone() }]
    });
    let resp = app.clone().oneshot(post_json(&body1)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await.expect("body");

    let key_a = expected_key(&a);
    assert_eq!(
        mock.state.calls.lock().await.saves.clone(),
        vec![(0usize, kv_name(&key_a))]
    );

    // 2nd request: same prefix + extra tail -> LCP ratio 1.0 >= 0.6
    // -> restore key_a into the next free slot (0,1)
    let b = format!("{a} tail x y z");
    let body2 = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": b.clone() }]
    });
    let resp = app.clone().oneshot(post_json(&body2)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await.expect("body");

    let calls = mock.state.calls.lock().await;
    // request 1 had no candidate, so this restore belongs to request 2
    assert_eq!(calls.restores, vec![(1usize, kv_name(&key_a))]);
    assert_eq!(calls.chat_bodies.len(), 2);
    assert_eq!(calls.chat_bodies[1]["options"]["slot_id"], 1);
    assert_eq!(calls.chat_bodies[1]["cache_prompt"], true);
    // and the new key was saved after the 2nd chat
    let key_b = expected_key(&b);
    assert_eq!(
        calls.saves,
        vec![(0usize, kv_name(&key_a)), (1usize, kv_name(&key_b))]
    );
}

#[tokio::test]
async fn pd_disagg_prefills_then_decodes_with_kv_transfer() {
    let (state, prefill_mock, decode_mock, _td) = make_state_pd(1, PdDecodeMode::Disagg).await;
    let app = router(state);
    let content = words(600); // > 500 -> "big"
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": content.clone() }]
    });
    let key = expected_key(&content);
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v["choices"][0]["message"]["content"], "mock reply");
    // Prefill ran on the prefill backend and saved the KV there (and never
    // restored — the prefill starts from a clean slot).
    let pcalls = prefill_mock.state.calls.lock().await;
    assert_eq!(pcalls.saves, vec![(0usize, kv_name(&key))]);
    assert!(
        pcalls.restores.is_empty(),
        "prefill restores: {:?}",
        pcalls.restores
    );
    // The prefill's chat was bounded to max_tokens=0 (the new default).
    assert_eq!(pcalls.chat_bodies[0]["max_tokens"], json!(0));
    // The decode backend restored that KV before decoding (the PD transfer),
    // and the response came from it.
    let dcalls = decode_mock.state.calls.lock().await;
    assert_eq!(dcalls.restores, vec![(0usize, kv_name(&key))]);
    assert!(!dcalls.chat_bodies.is_empty(), "decode never chatted");
}

#[tokio::test]
async fn pd_fused_mode_matches_legacy_big_request() {
    // `fused` mode must behave exactly like the legacy single big request:
    // no PD pre-step, no KV transfer between backends, one save.
    let (state, prefill_mock, decode_mock, _td) = make_state_pd(1, PdDecodeMode::Fused).await;
    let app = router(state);
    let content = words(600); // > 500 -> "big"
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": content.clone() }]
    });
    let key = expected_key(&content);
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = read_body(resp).await;
    // Fused: one save, no restore, and it all lands on the (role-agnostic)
    // first backend — the decode backend is never touched.
    let pcalls = prefill_mock.state.calls.lock().await;
    assert_eq!(pcalls.saves, vec![(0usize, kv_name(&key))]);
    assert!(pcalls.restores.is_empty());
    let dcalls = decode_mock.state.calls.lock().await;
    assert!(dcalls.saves.is_empty());
    assert!(dcalls.restores.is_empty());
}

#[tokio::test]
async fn stream_request_passes_sse_and_saves_afterwards() {
    let (app, mock, td) = make_app().await;
    let body = json!({
        "model": "m1",
        "stream": true,
        "messages": [{ "role": "user", "content": "hi there" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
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
    assert!(text.contains("Hello"), "body: {text}");
    assert!(text.contains("world"), "body: {text}");
    assert!(text.contains("[DONE]"), "body: {text}");

    // The reader task saves + writes meta after the stream ends — always,
    // even for small requests (same as the Python reader task).
    let key = expected_key("hi there");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if !mock.state.saves().await.is_empty() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for save"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(mock.state.saves().await, vec![(0usize, kv_name(&key))]);
    assert!(td.path().join(meta_name(&key)).exists());
}

#[tokio::test]
async fn nonstream_client_cancel_aborts_upstream() {
    // Single slot + short acquire timeout: if the cancelled handler leaked
    // its slot, the follow-up request would 503 instead of 200.
    let (state, mock, _td) = make_state(1, Some(Duration::from_secs(2))).await;
    let proxy = ServedProxy::serve(router(state)).await;

    // The mock takes 1 s to produce the JSON body: the proxy's request to
    // the backend stays in flight for that whole second.
    mock.state.set_chat_body_delay(Duration::from_millis(1000));
    mock.state.reset_json_bodies_produced();

    let client = reqwest::Client::new();
    let url = format!("http://{}/v1/chat/completions", proxy.addr);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hi there" }]
    });

    // Start the request, let it reach the backend, then cancel it (dropping
    // the in-flight reqwest future = the client going away).
    let send = client.post(&url).json(&body).send();
    let handle = tokio::spawn(send);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        mock.state.chat_bodies().await.len(),
        1,
        "request must reach the backend before the cancel"
    );
    handle.abort();

    // The proxy must abort its request to the backend: the mock must never
    // produce the JSON body.
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(
        mock.state.json_bodies_produced(),
        0,
        "upstream request must be aborted when the client cancels"
    );

    // The slot must have been released by the cancelled handler (its guard
    // is dropped with the future), so the follow-up succeeds on the single
    // slot instead of timing out (-> 503).
    mock.state.set_chat_body_delay(Duration::ZERO);
    let follow = client
        .post(&url)
        .json(&body)
        .send()
        .await
        .expect("follow-up request");
    assert_eq!(follow.status(), 200);
    let _ = follow.bytes().await.expect("follow-up body");
}

#[tokio::test]
async fn stream_client_cancel_aborts_upstream_over_tcp() {
    use futures::StreamExt;

    let (app, mock, td) = make_app().await;
    let proxy = ServedProxy::serve(app).await;

    // 3 chunks, 500 ms apart: without cancellation the mock would produce
    // all of them even after the client is gone.
    mock.state
        .set_stream_chunk_delay(Duration::from_millis(500));
    mock.state.reset_chunks_produced();

    let client = reqwest::Client::new();
    let url = format!("http://{}/v1/chat/completions", proxy.addr);
    let body = json!({
        "model": "m1",
        "stream": true,
        "messages": [{ "role": "user", "content": "hi there" }]
    });

    // Client: open the stream, read the first chunk, then disconnect (drop
    // the response = close the connection).
    let send = client.post(&url).json(&body).send();
    let handle = tokio::spawn(async move {
        let resp = send.await.expect("response");
        let mut data = resp.bytes_stream();
        let first = data.next().await.expect("first chunk").expect("bytes");
        assert!(!first.is_empty());
        // dropping the response closes the connection
    });
    // Wait for the first chunk (~500 ms) and the task to drop the response.
    tokio::time::sleep(Duration::from_millis(800)).await;
    handle.await.expect("client task");

    // The proxy must abort the upstream stream right away: the mock never
    // produces chunk 2 (which would appear ~500 ms after chunk 1).
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(
        mock.state.chunks_produced(),
        1,
        "upstream stream must be aborted when the client disconnects"
    );
    // ...and it stays aborted (not merely paused).
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(mock.state.chunks_produced(), 1);

    // The reader's cleanup still ran: KV save + meta, same as a normal
    // stream end.
    let key = expected_key("hi there");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if !mock.state.saves().await.is_empty() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for save after client disconnect"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(mock.state.saves().await, vec![(0usize, kv_name(&key))]);
    assert!(td.path().join(meta_name(&key)).exists());
}

#[tokio::test]
async fn stream_provider_error_is_passed_through() {
    let (app, mock, _td) = make_app().await;
    mock.state
        .chat_status
        .store(500, std::sync::atomic::Ordering::SeqCst);
    let body = json!({
        "model": "m1",
        "stream": true,
        "messages": [{ "role": "user", "content": "hi" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 500);
    let v = read_body(resp).await;
    assert!(
        v["error"]
            .as_str()
            .expect("error")
            .contains("mock chat failure")
    );
    assert!(mock.state.saves().await.is_empty());
}

#[tokio::test]
async fn nonstream_provider_error_becomes_500() {
    let (app, mock, _td) = make_app().await;
    mock.state
        .chat_status
        .store(500, std::sync::atomic::Ordering::SeqCst);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hi" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 500);
    let v = read_body(resp).await;
    assert!(v["error"].as_str().expect("error").contains("500"));
    assert!(mock.state.saves().await.is_empty());
}

#[tokio::test]
async fn nonstream_json_array_provider_returns_502() {
    let (app, mock, _td) = make_app().await;
    mock.state
        .set_raw_response("application/json", "[1,2,3]")
        .await;
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hi" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 502);
    let v = read_body(resp).await;
    assert_eq!(v["error"], "provider non-JSON body");
    assert!(mock.state.saves().await.is_empty());
}

#[tokio::test]
async fn invalid_json_body_rejected() {
    let (app, _mock, _td) = make_app().await;
    let req = axum::http::Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("content-type", "application/json")
        .body(Body::from("not json"))
        .expect("request");
    let resp = app.oneshot(req).await.expect("resp");
    assert_eq!(resp.status(), 422);
}

#[tokio::test]
async fn model_defaults_to_configured_id_when_missing() {
    let (app, mock, _td) = make_app().await;
    let body = json!({
        "stream": false,
        "messages": [{ "role": "user", "content": "hi" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v["choices"][0]["message"]["content"], "mock reply");
    // and the configured MODEL_ID is forwarded to the backend
    let sent = &mock.state.chat_bodies().await[0];
    assert_eq!(sent["model"], "llama.cpp");
}
