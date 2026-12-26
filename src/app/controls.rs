//! Operator control endpoints (`/_control/...`, always mounted; a
//! trusted-network posture like the rest of the surface): runtime
//! per-backend drain/resume, KV cache pin/unpin, and caller identity
//! management (list / reload / add / remove). Excluded from the request
//! log and the dashboard aggregates — operator traffic, not proxy
//! traffic (see the middlewares in [`super::logging`]).

use super::AppState;
use super::respond::json_error;
use crate::identity::{IdentityEntry, IdentityRegistry, key_hash_hex};
use axum::extract::{Path as AxumPath, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};
use std::sync::Arc;

/// `POST /_control/backends/{index}/drain` — take backend `index` out of
/// rotation at runtime (idempotent). From now on no new request is
/// assigned to it (the pick excludes it unconditionally, even via the
/// all-down fail-open path), while requests already in flight on its
/// slots finish normally. Only the matching resume re-joins it.
///
/// 404 when `index` is out of range. Not logged in the request log (like
/// the dashboard's own routes): this is operator traffic, not proxied
/// traffic.
pub(super) async fn control_drain(
    AxumPath(index): AxumPath<usize>,
    State(state): State<AppState>,
) -> Response {
    if index >= state.config.backends.len() {
        return (
            StatusCode::NOT_FOUND,
            axum::Json(json!({ "error": "backend index out of range" })),
        )
            .into_response();
    }
    state.sm.drain(index);
    let br = state.sm.breaker_state()[index].clone();
    axum::Json(json!({
        "index": index,
        "drained": br.drained,
        "down": br.down,
        "cooldown_secs": br.cooldown_secs,
        "failure_streak": br.failure_streak,
    }))
    .into_response()
}

/// `POST /_control/backends/{index}/resume` — clear backend `index`'s
/// drain and re-join it with the same health check the background probe
/// loop uses (one `GET /v1/models`): when it answers, the backend is
/// eligible immediately (`rejoined: true`); when it does not, the backend
/// stays out of the pool and the 1 s probe loop keeps checking until it
/// answers (`rejoined: false`). Idempotent.
///
/// 404 when `index` is out of range. Not logged in the request log (like
/// the dashboard's own routes): this is operator traffic, not proxied
/// traffic.
pub(super) async fn control_resume(
    AxumPath(index): AxumPath<usize>,
    State(state): State<AppState>,
) -> Response {
    if index >= state.config.backends.len() {
        return (
            StatusCode::NOT_FOUND,
            axum::Json(json!({ "error": "backend index out of range" })),
        )
            .into_response();
    }
    let rejoined = state.sm.resume(index).await;
    let br = state.sm.breaker_state()[index].clone();
    axum::Json(json!({
        "index": index,
        "drained": br.drained,
        "down": br.down,
        "cooldown_secs": br.cooldown_secs,
        "failure_streak": br.failure_streak,
        "rejoined": rejoined,
    }))
    .into_response()
}

/// `POST /_control/meta/pin` — pin a cached KV entry: body
/// `{"key": "<64-hex sha256>"}` sets `pinned: true` on its meta file,
/// excluding it from every cleanup path (the per-save `META_MAX` LRU
/// prune and the periodic `kv_cleanup` chain-depth + LRU re-enforcement
/// — see `hashing::Meta::pinned`). The pin is persisted in the meta file
/// first (it survives a proxy restart), then mirrored in the in-memory
/// store, so the change is effective immediately; no cleanup round is
/// needed. Idempotent.
///
/// 404 when the key has no meta file; 400 when the body is not
/// `{"key": "<non-empty string>"}` or the file is corrupt/unreadable.
/// Not logged in the request log (like the other `/_control/` routes):
/// this is operator traffic, not proxied traffic.
pub(super) async fn control_meta_pin(
    State(state): State<AppState>,
    body: Result<axum::Json<serde_json::Value>, axum::extract::rejection::JsonRejection>,
) -> Response {
    control_meta_set_pin(state, body, true).await
}

/// `POST /_control/meta/unpin` — release a pin (see [`control_meta_pin`])
/// and let the entry take part in cleanup again from the next round.
pub(super) async fn control_meta_unpin(
    State(state): State<AppState>,
    body: Result<axum::Json<serde_json::Value>, axum::extract::rejection::JsonRejection>,
) -> Response {
    control_meta_set_pin(state, body, false).await
}

/// `GET /_control/identity/list` — the configured tenants (ids, key
/// hashes, tags; never raw keys).
pub(super) async fn control_identity_list(State(state): State<AppState>) -> Response {
    let Some(reg) = state.identity.as_deref() else {
        return json_error(503, "identity management disabled (--identity-file)");
    };
    axum::Json(json!({ "identities": reg.list() })).into_response()
}

/// `POST /_control/identity/reload` — re-read the identity file and swap
/// the snapshot (the read runs on `spawn_blocking`: identity file I/O
/// never sits on the request path).
pub(super) async fn control_identity_reload(State(state): State<AppState>) -> Response {
    let Some(reg) = state.identity.clone() else {
        return json_error(503, "identity management disabled (--identity-file)");
    };
    match tokio::task::spawn_blocking(move || reg.reload()).await {
        Ok(Ok(())) => axum::Json(json!({ "ok": true })).into_response(),
        Ok(Err(e)) => json_error(500, format!("identity reload failed: {e}")),
        Err(e) => json_error(500, format!("identity reload task failed: {e}")),
    }
}

/// One identity entry from a control-plane JSON object: trimmed non-empty
/// `id`, exactly one key form — raw `key` (hashed here, never stored) or
/// `key_sha256` (validated by the registry) — and optional `tags`.
fn entry_from_value(v: &serde_json::Value) -> Result<IdentityEntry, String> {
    let id = v
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    if id.is_empty() {
        return Err("empty tenant id".to_string());
    }
    let tags = v
        .get("tags")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    let key_hash = match (
        v.get("key").and_then(Value::as_str),
        v.get("key_sha256").and_then(Value::as_str),
    ) {
        (Some(k), None) => key_hash_hex(k),
        (None, Some(h)) => h.trim().to_string(),
        (Some(_), Some(_)) => return Err("give \"key\" or \"key_sha256\", not both".to_string()),
        (None, None) => return Err("needs \"key\" or \"key_sha256\"".to_string()),
    };
    Ok(IdentityEntry { id, key_hash, tags })
}

/// `POST /_control/identity/add` — add (or replace by id) a tenant:
/// body `{"id": "<tenant>", "key": "<raw api key>"}` or
/// `{"id": "<tenant>", "key_sha256": "<64-hex>"}`, plus optional
/// `"tags": ["..."]`. A raw key is hashed here and never stored or
/// logged; the snapshot mutation is in-memory and the file write runs on
/// `spawn_blocking`.
pub(super) async fn control_identity_add(
    State(state): State<AppState>,
    body: Result<axum::Json<serde_json::Value>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let Some(reg) = state.identity.clone() else {
        return json_error(503, "identity management disabled (--identity-file)");
    };
    let Ok(axum::Json(v)) = body else {
        return json_error(
            400,
            "body must be {\"id\": \"<tenant>\", \"key\" | \"key_sha256\": ...}",
        );
    };
    // A single entry object, or a list (`{"identities": [...]}`) for bulk
    // imports: every entry goes through `entry_from_value` and lands in
    // the snapshot in one all-or-nothing `add_all`.
    let entries: Vec<IdentityEntry> = match v.get("identities").and_then(Value::as_array) {
        Some(list) => {
            let mut out = Vec::with_capacity(list.len());
            for (i, e) in list.iter().enumerate() {
                match entry_from_value(e) {
                    Ok(entry) => out.push(entry),
                    Err(msg) => return json_error(400, format!("identities[{i}]: {msg}")),
                }
            }
            if out.is_empty() {
                return json_error(400, "\"identities\" must be a non-empty list");
            }
            out
        }
        None => match entry_from_value(&v) {
            Ok(entry) => vec![entry],
            Err(msg) => {
                return json_error(
                    400,
                    format!("body needs \"key\" (raw) or \"key_sha256\": {msg}"),
                );
            }
        },
    };
    let added = entries.len();
    if let Err(e) = reg.add_all(entries) {
        return json_error(400, format!("identity add failed: {e}"));
    }
    match persist_identity(Arc::clone(&reg)).await {
        Ok(()) => axum::Json(json!({ "ok": true, "added": added })).into_response(),
        Err(r) => r,
    }
}

/// `POST /_control/identity/remove` — remove a tenant: body
/// `{"id": "<tenant>"}`.
pub(super) async fn control_identity_remove(
    State(state): State<AppState>,
    body: Result<axum::Json<serde_json::Value>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let Some(reg) = state.identity.clone() else {
        return json_error(503, "identity management disabled (--identity-file)");
    };
    let Ok(axum::Json(v)) = body else {
        return json_error(400, "body must be {\"id\": \"<tenant>\"}");
    };
    let id = v
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    if id.is_empty() {
        return json_error(400, "body must be {\"id\": \"<tenant>\"}");
    }
    let removed = reg.remove(&id);
    match persist_identity(Arc::clone(&reg)).await {
        Ok(()) => axum::Json(json!({ "ok": true, "removed": removed })).into_response(),
        Err(r) => r,
    }
}

/// Persist the snapshot to the identity file off the async workers
/// (blocking write); `Ok(())` = persisted, `Err(resp)` = the error
/// response to return.
// axum's `Response` is inherently larger than 128 bytes; boxing the Err
// variant would only add indirection at the two call sites for no gain.
#[allow(clippy::result_large_err)]
async fn persist_identity(reg: Arc<IdentityRegistry>) -> Result<(), Response> {
    match tokio::task::spawn_blocking(move || reg.persist()).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => {
            tracing::error!("identity_persist_fail: {e}");
            Err(json_error(500, format!("identity persist failed: {e}")))
        }
        Err(e) => Err(json_error(
            500,
            format!("identity persist task failed: {e}"),
        )),
    }
}

/// The shared pin/unpin implementation: parse `{"key": ...}`, flip the
/// flag on disk (write-through, then store), and report the result.
async fn control_meta_set_pin(
    state: AppState,
    body: Result<axum::Json<serde_json::Value>, axum::extract::rejection::JsonRejection>,
    pinned: bool,
) -> Response {
    let key = match body {
        Ok(axum::Json(v)) => match v.get("key").and_then(|k| k.as_str()) {
            Some(k) if !k.trim().is_empty() => k.trim().to_string(),
            _ => {
                return (
                    StatusCode::BAD_REQUEST,
                    axum::Json(json!({ "error": "body must be {\"key\": \"<64-hex sha256>\"}" })),
                )
                    .into_response();
            }
        },
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                axum::Json(json!({ "error": "body must be {\"key\": \"<64-hex sha256>\"}" })),
            )
                .into_response();
        }
    };
    // The key names the meta file (`locate_meta` joins it into a path
    // under META_DIR): enforce the documented shape — a 64-char
    // **lowercase** hex sha256 — before it touches disk. Anything else is
    // rejected: a path-style key (`../..`, an absolute path) would
    // otherwise escape META_DIR, and an uppercase key (no code path ever
    // produces one — hashes are lowercase hex) would otherwise slip past
    // the shape check and reach the disk lookup as a 404 instead of the
    // documented 400. Same class as the KV basename sanitization
    // (`hashing::sanitize_model_prefix`).
    if key.len() != 64
        || !key.bytes().all(|b| b.is_ascii_hexdigit())
        || key.bytes().any(|b| b.is_ascii_uppercase())
    {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({ "error": "body must be {\"key\": \"<64-hex sha256>\"}" })),
        )
            .into_response();
    }
    // Blocking disk I/O (read + atomic rewrite of one small file) — keep
    // it off the async worker threads, like the rest of the meta I/O.
    let store = state.meta_store.clone();
    let meta_dir = state.config.meta_dir.clone();
    let model_id = state.config.model_id.clone();
    let pin_key = key.clone();
    let res =
        tokio::task::spawn_blocking(move || store.pin(&meta_dir, &model_id, &pin_key, pinned))
            .await;
    match res {
        Ok(Ok(_)) => {
            tracing::info!("meta_{} key={}", if pinned { "pinned" } else { "unpinned" }, &key[..key.len().min(16)]);
            axum::Json(json!({ "key": key, "pinned": pinned })).into_response()
        }
        Ok(Err(e)) if e.kind() == std::io::ErrorKind::NotFound => (
            StatusCode::NOT_FOUND,
            axum::Json(json!({
                "error": "no meta file for this key — the entry has been cleaned up (META_MAX LRU / chain-depth eviction); pinning only works while its meta file exists"
            })),
        )
            .into_response(),
        Ok(Err(e)) => (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({ "error": format!("meta file unreadable: {e}") })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({ "error": format!("pin task failed: {e}") })),
        )
            .into_response(),
    }
}
