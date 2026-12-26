//! SSE rendering helpers: the coalesced-follower responses (live tail
//! channel and recorded replay), the SSE response builders, and the
//! completion <-> SSE conversions (defensive paths for cached and
//! coalesced results).

use axum::body::Body;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use serde_json::{Value, json};
use tokio::sync::mpsc;

use super::respond::raw_response;
use crate::coalesce::SharedOutcome;

/// Render the leader's result for a non-streaming follower.
pub(super) fn render_follower_json(outcome: &SharedOutcome, client_model: &str) -> Response {
    match outcome {
        SharedOutcome::Json(status, value) => {
            let mut v = value.clone();
            if *status == 200 {
                // Echo the model name the follower asked for.
                if let Some(o) = v.as_object_mut() {
                    o.insert("model".into(), json!(client_model));
                }
            }
            (
                StatusCode::from_u16(*status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                axum::Json(v),
            )
                .into_response()
        }
        SharedOutcome::Sse(bytes) => {
            // Unreachable in practice (the stream flag is part of the group
            // key): assemble a completion from the stream defensively.
            (
                StatusCode::OK,
                axum::Json(sse_to_completion(bytes, client_model)),
            )
                .into_response()
        }
        SharedOutcome::Raw(status, _mime, bytes) => raw_response(*status, bytes),
    }
}

/// Render the leader's terminal result for a streaming follower (the leader
/// finished, or failed, before this follower started tailing).
pub(super) fn render_stream_follower_terminal(
    outcome: &SharedOutcome,
    client_model: &str,
) -> Response {
    match outcome {
        // The leader already finished: replay the recorded stream.
        SharedOutcome::Sse(bytes) => sse_response_bytes(bytes),
        SharedOutcome::Json(status, value) => {
            if *status == 200 {
                // Defensive: a stream group normally ends with `Sse`.
                sse_response_bytes(&sse_from_completion(value, client_model))
            } else {
                // The leader failed before streaming: mirror the error.
                (
                    StatusCode::from_u16(*status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                    axum::Json(value.clone()),
                )
                    .into_response()
            }
        }
        SharedOutcome::Raw(status, _mime, bytes) => raw_response(*status, bytes),
    }
}

/// SSE response for a follower's live tail channel.
pub(super) fn sse_response_simple(rx: mpsc::Receiver<Result<Bytes, std::io::Error>>) -> Response {
    let headers = [
        (header::CONTENT_TYPE, "text/event-stream"),
        (header::CACHE_CONTROL, "no-cache"),
        (header::CONNECTION, "keep-alive"),
    ];
    let stream = futures::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    (headers, Body::from_stream(stream)).into_response()
}

/// SSE response replaying already-recorded stream bytes.
pub(super) fn sse_response_bytes(bytes: &[u8]) -> Response {
    let headers = [
        (header::CONTENT_TYPE, "text/event-stream"),
        (header::CACHE_CONTROL, "no-cache"),
        (header::CONNECTION, "keep-alive"),
    ];
    let b = Bytes::copy_from_slice(bytes);
    let stream = futures::stream::once(async move { Ok::<Bytes, std::io::Error>(b) });
    (headers, Body::from_stream(stream)).into_response()
}

/// Assemble a non-streaming completion object from raw SSE bytes (defensive
/// path: only used if a non-streaming follower ever sees a stream outcome).
pub(super) fn sse_to_completion(bytes: &[u8], client_model: &str) -> Value {
    let mut content = String::new();
    let mut meta: Option<(String, u64)> = None;
    let mut finish: Option<String> = None;
    let mut usage: Option<Value> = None;
    for line in String::from_utf8_lossy(bytes).lines() {
        let data = match line.trim().strip_prefix("data:") {
            Some(d) => d.trim(),
            None => continue,
        };
        if data == "[DONE]" {
            continue;
        }
        let Ok(v) = serde_json::from_str::<Value>(data) else {
            continue;
        };
        if meta.is_none()
            && let (Some(id), Some(created)) = (
                v.get("id").and_then(Value::as_str),
                v.get("created").and_then(Value::as_u64),
            )
        {
            meta = Some((id.to_string(), created));
        }
        if let Some(choice) = v
            .get("choices")
            .and_then(Value::as_array)
            .and_then(|a| a.first())
        {
            if let Some(delta) = choice
                .get("delta")
                .and_then(|d| d.get("content"))
                .and_then(Value::as_str)
            {
                content.push_str(delta);
            }
            if let Some(fr) = choice.get("finish_reason").and_then(Value::as_str) {
                finish = Some(fr.to_string());
            }
        }
        if let Some(u) = v.get("usage")
            && !u.is_null()
        {
            usage = Some(u.clone());
        }
    }
    let (id, created) = meta.unwrap_or_else(|| ("chatcmpl-coalesced".to_string(), 0));
    json!({
        "id": id,
        "object": "chat.completion",
        "created": created,
        "model": client_model,
        "choices": [{
            "index": 0,
            "message": { "role": "assistant", "content": content },
            "finish_reason": finish.unwrap_or_else(|| "stop".to_string()),
        }],
        "usage": usage.unwrap_or_else(|| json!({
            "prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0
        })),
    })
}

/// Synthesize a minimal SSE stream (one chunk + `[DONE]`) from a
/// non-streaming completion (defensive path).
pub(super) fn sse_from_completion(value: &Value, client_model: &str) -> Vec<u8> {
    let content = value
        .pointer("/choices/0/message/content")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let finish = value
        .pointer("/choices/0/finish_reason")
        .and_then(Value::as_str)
        .unwrap_or("stop");
    let id = value
        .get("id")
        .cloned()
        .unwrap_or_else(|| json!("chatcmpl-coalesced"));
    let created = value.get("created").cloned().unwrap_or_else(|| json!(0));
    let usage = value.get("usage").cloned().unwrap_or(Value::Null);
    let chunk = json!({
        "id": id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": client_model,
        "choices": [{
            "index": 0,
            "delta": { "role": "assistant", "content": content },
            "finish_reason": finish,
        }],
        "usage": usage,
    });
    format!("data: {chunk}\n\ndata: [DONE]\n\n").into_bytes()
}
