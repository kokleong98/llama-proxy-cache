//! Request-coalescing e2e (`COALESCE_REQUESTS`): the leader/follower
//! groups, mixed stream/JSON sharing, group reuse after completion and
//! the `STREAM_QUEUE_SIZE=1` backpressure path.
//!
//! The shared harness (the `make_state*` builders, `ServedProxy`, the
//! request helpers) lives in the crate root (`tests/api.rs`); `use
//! crate::*` pulls it in.

use crate::*;

#[tokio::test]
async fn coalesce_concurrent_identical_requests_single_backend_call() {
    let (state, mock, _td) = make_state_coalesce(2).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "coalesce please" }]
    });
    // slow the backend so all 5 requests overlap in time
    mock.state.set_chat_body_delay(Duration::from_millis(400));
    let mut futs = Vec::new();
    for _ in 0..5 {
        let app = app.clone();
        let body = body.clone();
        futs.push(tokio::spawn(async move {
            app.oneshot(post_json(&body)).await.expect("resp")
        }));
    }
    let mut bodies = Vec::new();
    for f in futs {
        let r = f.await.expect("join");
        assert_eq!(r.status().as_u16(), 200);
        bodies.push(to_bytes(r.into_body(), usize::MAX).await.expect("body"));
    }
    // the whole group is ONE backend call
    assert_eq!(mock.state.calls.lock().await.chat_bodies.len(), 1);
    // every follower got the exact result the leader got
    for b in &bodies[1..] {
        assert_eq!(&bodies[0], b);
    }
    let v: Value = serde_json::from_slice(&bodies[0]).expect("json");
    assert_eq!(v["choices"][0]["message"]["content"], "mock reply");
    assert_eq!(v["model"], "m1");
}

#[tokio::test]
async fn coalesce_different_generation_params_still_merge() {
    let (state, mock, _td) = make_state_coalesce(2).await;
    let app = router(state);
    let body1 = json!({
        "model": "m1",
        "stream": false,
        "temperature": 0.1,
        "messages": [{ "role": "user", "content": "coalesce please" }]
    });
    let body2 = json!({
        "model": "m1",
        "stream": false,
        "temperature": 0.9,
        "max_tokens": 7,
        "messages": [{ "role": "user", "content": "coalesce please" }]
    });
    mock.state.set_chat_body_delay(Duration::from_millis(400));
    let (r1, r2) = tokio::join!(
        app.clone().oneshot(post_json(&body1)),
        app.clone().oneshot(post_json(&body2))
    );
    let r1 = r1.expect("resp");
    let r2 = r2.expect("resp");
    assert_eq!(r1.status().as_u16(), 200);
    assert_eq!(r2.status().as_u16(), 200);
    // grouping is cache-key based: different params do NOT break the group
    assert_eq!(mock.state.calls.lock().await.chat_bodies.len(), 1);
    // both callers get the leader's result
    let v1: Value =
        serde_json::from_slice(&to_bytes(r1.into_body(), usize::MAX).await.expect("b")).expect("j");
    let v2: Value =
        serde_json::from_slice(&to_bytes(r2.into_body(), usize::MAX).await.expect("b")).expect("j");
    assert_eq!(v1["choices"][0]["message"]["content"], "mock reply");
    assert_eq!(v2["choices"][0]["message"]["content"], "mock reply");
    assert_eq!(v1["model"], "m1");
    assert_eq!(v2["model"], "m1");
}

#[tokio::test]
async fn coalesce_mixed_stream_and_json_share_one_backend_call() {
    let (state, mock, _td) = make_state_coalesce(2).await;
    let app = router(state);
    let stream_body = json!({
        "model": "m1",
        "stream": true,
        "messages": [{ "role": "user", "content": "mixed group" }]
    });
    let json_body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "mixed group" }]
    });
    // stretch the mock stream so both requests overlap in time
    mock.state.set_stream_chunk_delay(Duration::from_millis(30));
    mock.state.set_chat_body_delay(Duration::from_millis(200));
    let (r_stream, r_json) = tokio::join!(
        app.clone().oneshot(post_json(&stream_body)),
        app.clone().oneshot(post_json(&json_body))
    );
    let r_stream = r_stream.expect("resp");
    let r_json = r_json.expect("resp");
    assert_eq!(r_stream.status().as_u16(), 200);
    assert_eq!(r_json.status().as_u16(), 200);
    // one backend call for the whole (mixed) group
    assert_eq!(mock.state.calls.lock().await.chat_bodies.len(), 1);
    // the JSON caller gets a completion with the shared content
    let v: Value =
        serde_json::from_slice(&to_bytes(r_json.into_body(), usize::MAX).await.expect("b"))
            .expect("j");
    let content = v["choices"][0]["message"]["content"]
        .as_str()
        .expect("content");
    assert!(!content.is_empty(), "empty shared content");
    assert_eq!(v["model"], "m1");
    // the stream caller gets a full SSE ending with [DONE]
    let s = String::from_utf8(
        to_bytes(r_stream.into_body(), usize::MAX)
            .await
            .expect("b")
            .to_vec(),
    )
    .expect("utf8");
    assert!(s.contains("data:"), "stream: {s}");
    assert!(s.ends_with("data: [DONE]\n\n"), "stream: {s}");
}

#[tokio::test]
async fn coalesce_stream_groups_share_one_backend_stream() {
    let (state, mock, _td) = make_state_coalesce(2).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": true,
        "messages": [{ "role": "user", "content": "stream coalesce" }]
    });
    // stretch the mock stream so all requests overlap in time
    mock.state.set_stream_chunk_delay(Duration::from_millis(30));
    let mut futs = Vec::new();
    for _ in 0..3 {
        let app = app.clone();
        let body = body.clone();
        futs.push(tokio::spawn(async move {
            app.oneshot(post_json(&body)).await.expect("resp")
        }));
    }
    let mut streams = Vec::new();
    for f in futs {
        let r = f.await.expect("join");
        assert_eq!(r.status().as_u16(), 200);
        streams.push(to_bytes(r.into_body(), usize::MAX).await.expect("body"));
    }
    // one backend stream for the whole group
    assert_eq!(mock.state.calls.lock().await.chat_bodies.len(), 1);
    // every follower received the same full stream, ending with [DONE]
    for s in &streams[1..] {
        assert_eq!(&streams[0], s);
    }
    let s = String::from_utf8(streams[0].to_vec()).expect("utf8");
    assert!(s.contains("Hello"), "stream: {s}");
    assert!(s.ends_with("data: [DONE]\n\n"), "stream: {s}");
}

#[tokio::test]
async fn coalesce_flag_off_preserves_per_request_backend_calls() {
    let (state, mock, _td) = make_state(2, None).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "no coalesce" }]
    });
    mock.state.set_chat_body_delay(Duration::from_millis(300));
    let mut futs = Vec::new();
    for _ in 0..5 {
        let app = app.clone();
        let body = body.clone();
        futs.push(tokio::spawn(async move {
            app.oneshot(post_json(&body)).await.expect("resp")
        }));
    }
    for f in futs {
        assert_eq!(f.await.expect("join").status().as_u16(), 200);
    }
    // coalescing disabled -> one backend call per request
    assert_eq!(mock.state.calls.lock().await.chat_bodies.len(), 5);
}

#[tokio::test]
async fn coalesce_new_group_after_completion() {
    let (state, mock, _td) = make_state_coalesce(2).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "sequential" }]
    });
    // first request: leader of group 1
    let r1 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r1.status().as_u16(), 200);
    // second request (after group 1 finished): a new group, a new call
    let r2 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r2.status().as_u16(), 200);
    assert_eq!(mock.state.calls.lock().await.chat_bodies.len(), 2);
}

#[tokio::test]
async fn stream_queue_size_one_delivers_full_stream() {
    // STREAM_QUEUE_SIZE=1: the per-request channel the background reader
    // pumps SSE bytes through holds a single item, so every send after the
    // first waits for the consumer (backpressure). The stream must still be
    // delivered fully, byte-for-byte, and the reader cleanup (save + meta)
    // must still run.
    let (state, mock, td) = make_state_stream_queue(2, 1).await;
    let app = router(state);
    // stretch the mock stream so the reader keeps the (capacity-1) channel
    // full while the consumer reads
    mock.state.set_stream_chunk_delay(Duration::from_millis(30));
    mock.state.reset_chunks_produced();
    let body = json!({
        "model": "m1",
        "stream": true,
        "messages": [{ "role": "user", "content": "queue size one" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status().as_u16(), 200);
    let text = String::from_utf8(
        to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("stream body")
            .to_vec(),
    )
    .expect("utf8");
    assert!(text.contains("Hello"), "stream: {text}");
    assert!(text.contains("world"), "stream: {text}");
    assert!(text.ends_with("data: [DONE]\n\n"), "stream: {text}");
    // all four mock chunks were generated exactly once
    assert_eq!(mock.state.chunks_produced(), 4);
    // the reader task ran its cleanup despite the backpressure
    let key = expected_key("queue size one");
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
async fn coalesce_stream_queue_size_one_follower_receives_full_stream() {
    // The stream-follower path also bridges the leader's bytes through a
    // channel of STREAM_QUEUE_SIZE capacity. With 1 and a stretched leader
    // stream, every follower send is backpressured, yet each follower must
    // still receive the identical full SSE stream and the backend must be
    // called once for the whole group.
    let (state, mock, _td) = make_state_coalesce_stream_queue(2, 1).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": true,
        "messages": [{ "role": "user", "content": "stream queue coalesce" }]
    });
    // stretch the mock stream so all requests overlap in time
    mock.state.set_stream_chunk_delay(Duration::from_millis(30));
    let mut futs = Vec::new();
    for _ in 0..3 {
        let app = app.clone();
        let body = body.clone();
        futs.push(tokio::spawn(async move {
            app.oneshot(post_json(&body)).await.expect("resp")
        }));
    }
    let mut streams = Vec::new();
    for f in futs {
        let r = f.await.expect("join");
        assert_eq!(r.status().as_u16(), 200);
        streams.push(to_bytes(r.into_body(), usize::MAX).await.expect("body"));
    }
    // one backend stream for the whole group
    assert_eq!(mock.state.calls.lock().await.chat_bodies.len(), 1);
    // every follower received the same full stream, ending with [DONE]
    for s in &streams[1..] {
        assert_eq!(&streams[0], s);
    }
    let s = String::from_utf8(streams[0].to_vec()).expect("utf8");
    assert!(s.contains("Hello"), "stream: {s}");
    assert!(s.ends_with("data: [DONE]\n\n"), "stream: {s}");
}
