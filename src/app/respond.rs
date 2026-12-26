//! Shared response helpers for the HTTP API: the JSON error body, the
//! raw-bytes response, the short (16-hex) cache-key rendering used
//! across the log lines, and the coalescing error outcome (a JSON error
//! plus the shared outcome handed to the group's followers).

use axum::body::Body;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde_json::json;

use crate::coalesce::SharedOutcome;

/// A JSON error response plus the shared outcome for the group's followers.
pub(super) fn err_outcome(status: u16, msg: impl std::fmt::Display) -> (Response, SharedOutcome) {
    let msg = msg.to_string();
    (
        json_error(status, msg.clone()),
        SharedOutcome::Json(status, json!({ "error": msg })),
    )
}

pub(super) fn json_error(status: u16, msg: impl Into<String>) -> Response {
    let status = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    (status, axum::Json(json!({ "error": msg.into() }))).into_response()
}

pub(super) fn short16(s: &str) -> String {
    s.chars().take(16).collect()
}

pub(super) fn raw_response(status: u16, bytes: &[u8]) -> Response {
    let mut resp = Response::new(Body::from(bytes.to_vec()));
    *resp.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    resp
}
