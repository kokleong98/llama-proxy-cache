//! Prefilter-adapter e2e: the keyword blocklist (rejection, case
//! insensitivity, content-part arrays, stream/big-request handling,
//! ordering before coalescing) and a custom adapter.
//!
//! The shared harness (the `make_state*` builders, `ServedProxy`, the
//! request helpers) lives in the crate root (`tests/api.rs`); `use
//! crate::*` pulls it in.

use crate::*;

#[tokio::test]
async fn prefilter_rejects_keyword_request_before_backend() {
    let (state, mock, td) = make_state_prefilter(2, &["forbidden"]).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "this is forbidden content" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 400);
    let v = read_body(resp).await;
    assert!(
        v["error"].as_str().unwrap_or("").contains("forbidden"),
        "body: {v}"
    );

    // The request never reached the backend: no chat, no save, no
    // restore, no meta files.
    let calls = mock.state.calls.lock().await;
    assert!(calls.chat_bodies.is_empty());
    assert!(calls.saves.is_empty());
    assert!(calls.restores.is_empty());
    assert_eq!(std::fs::read_dir(td.path()).expect("read dir").count(), 0);
}

#[tokio::test]
async fn prefilter_accepts_clean_request() {
    let (state, mock, _td) = make_state_prefilter(2, &["forbidden"]).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hello world" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v["choices"][0]["message"]["content"], "mock reply");
    assert_eq!(mock.state.chat_bodies().await.len(), 1);
}

#[tokio::test]
async fn prefilter_is_case_insensitive_by_default() {
    let (state, mock, _td) = make_state_prefilter(2, &["ForBIDDEN"]).await;
    let app = router(state);
    let body = json!({
        "messages": [{ "role": "user", "content": "say FORBIDDEN please" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 400);
    let calls = mock.state.calls.lock().await;
    assert!(calls.chat_bodies.is_empty());
}

#[tokio::test]
async fn prefilter_inspects_content_part_arrays() {
    let (state, mock, _td) = make_state_prefilter(2, &["forbidden"]).await;
    let app = router(state);
    let body = json!({
        "messages": [{
            "role": "user",
            "content": [
                { "type": "text", "text": "part one" },
                { "type": "image_url", "image_url": "http://x" },
                { "type": "text", "text": "part two FORBIDDEN" }
            ]
        }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 400);
    let calls = mock.state.calls.lock().await;
    assert!(calls.chat_bodies.is_empty());
}

#[tokio::test]
async fn prefilter_rejects_stream_request_with_json_error() {
    let (state, mock, _td) = make_state_prefilter(2, &["forbidden"]).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": true,
        "messages": [{ "role": "user", "content": "forbidden" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 400);
    // JSON error, not an SSE stream.
    let ctype = resp
        .headers()
        .get("content-type")
        .expect("content-type")
        .to_str()
        .expect("str")
        .to_string();
    assert!(
        ctype.starts_with("application/json"),
        "content-type: {ctype}"
    );
    let v = read_body(resp).await;
    assert!(v["error"].as_str().unwrap_or("").contains("forbidden"));
    let calls = mock.state.calls.lock().await;
    assert!(calls.chat_bodies.is_empty());
}

#[tokio::test]
async fn prefilter_rejects_big_request_without_save_or_meta() {
    let (state, mock, td) = make_state_prefilter(2, &["forbidden"]).await;
    let app = router(state);
    // > 500 words -> would be "big" (cache_prompt, save, meta) if accepted.
    let content = format!("{} forbidden {}", words(300), words(300));
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": content }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 400);
    let calls = mock.state.calls.lock().await;
    assert!(calls.chat_bodies.is_empty());
    assert!(calls.saves.is_empty());
    assert!(calls.restores.is_empty());
    assert_eq!(std::fs::read_dir(td.path()).expect("read dir").count(), 0);
}

#[tokio::test]
async fn prefilter_rejects_before_coalescing() {
    // Coalescing enabled + keyword prefilter: two concurrent same-key
    // requests are both rejected at the prefilter — no group forms (a
    // rejected request never leads or joins one) and the backend is
    // never called.
    let (state, mock, _td) = make_state_prefilter_coalesce(&["forbidden"]).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "forbidden thing" }]
    });
    let (r1, r2) = tokio::join!(
        app.clone().oneshot(post_json(&body)),
        app.clone().oneshot(post_json(&body)),
    );
    assert_eq!(r1.expect("resp").status(), 400);
    assert_eq!(r2.expect("resp").status(), 400);
    let calls = mock.state.calls.lock().await;
    assert!(calls.chat_bodies.is_empty());
}

/// A custom prefilter adapter: rejects prompts longer than `max_words`.
/// Proves the `Prefilter` trait is a working extension point beyond the
/// built-in keyword filter.
struct LongPromptFilter {
    max_words: usize,
}

#[async_trait::async_trait]
impl lpcache::plugins::Prefilter for LongPromptFilter {
    fn name(&self) -> &str {
        "long_prompt"
    }

    async fn check(
        &self,
        req: &lpcache::plugins::PrefilterRequest,
    ) -> lpcache::plugins::PrefilterDecision {
        if req.n_words > self.max_words {
            lpcache::plugins::PrefilterDecision::Reject {
                status: 413,
                message: format!(
                    "prompt too long: {} words (max {})",
                    req.n_words, self.max_words
                ),
            }
        } else {
            lpcache::plugins::PrefilterDecision::Accept
        }
    }
}

#[tokio::test]
async fn custom_prefilter_adapter_accepts_and_rejects() {
    let (mut state, mock, _td) = make_state(2, None).await;
    state.prefilter = Some(Arc::new(LongPromptFilter { max_words: 5 }));
    let app = router(state);

    // short prompt -> accepted, reaches the backend
    let short = json!({
        "model": "m1",
        "messages": [{ "role": "user", "content": "hi there" }]
    });
    let resp = app.clone().oneshot(post_json(&short)).await.expect("resp");
    assert_eq!(resp.status(), 200);

    // long prompt -> rejected with the adapter's own status/message
    let long = json!({
        "model": "m1",
        "messages": [{ "role": "user", "content": words(50) }]
    });
    let resp = app.clone().oneshot(post_json(&long)).await.expect("resp");
    assert_eq!(resp.status(), 413);
    let v = read_body(resp).await;
    assert!(v["error"].as_str().unwrap_or("").contains("too long"));

    // only the accepted (short) request reached the backend
    assert_eq!(mock.state.chat_bodies().await.len(), 1);
}
