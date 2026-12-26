//! Dashboard routes and live-state capture (mounted only when a
//! dashboard plugin is loaded): the statistics web page, the stats API
//! (`{path}/api/stats`, time- and backend-scoped) and the
//! [`ProxyStatus`](lpcache_plugins::ProxyStatus) snapshot of the
//! proxy's live state (slots, breakers, coalesced groups, KV meta) the
//! plugin merges its per-request aggregates into.

use super::AppState;
use axum::extract::{Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use lpcache_plugins::{BackendScope, BackendStatus, LiveKv, ProxyStatus};
use serde_json::{Value, json};
use std::time::Instant;

/// Process start (for the dashboard's `uptime_secs`).
fn process_start() -> &'static Instant {
    static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    START.get_or_init(Instant::now)
}

/// The dashboard page route (mounted only when a dashboard plugin is
/// loaded).
pub(super) async fn dashboard_page(State(state): State<AppState>) -> Response {
    let d = state
        .dashboard
        .as_ref()
        .expect("dashboard page route only mounted when a dashboard is loaded");
    (
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        d.html(),
    )
        .into_response()
}

/// The dashboard stats API query: the page's time filter polls with
/// `?since=<unix seconds>` to scope the plugin's aggregates to
/// `[since, now]` (absent = the plugin's default aggregation) and its
/// backend filter polls with `?backend=<index>` to restrict them to one
/// backend, or with `?backend=cached` to restrict them to the records
/// served from the result cache, `?backend=coalesced` to the coalesced
/// followers and `?backend=coalesced_groups` to the leaders and
/// followers of the coalesced groups (absent = all backends — every
/// statistic, the default). A bad `backend` value is a 400 (a bad
/// `since` value is rejected by axum's `Query` extractor).
#[derive(serde::Deserialize)]
pub(super) struct StatsQuery {
    since: Option<u64>,
    backend: Option<String>,
}

/// Parse the `?backend` query value: a backend index, or the reserved
/// words `cached` (the records served from the result cache — they
/// never touch a backend), `coalesced` (the coalesced followers — they
/// joined an in-flight group and never touch a backend) and
/// `coalesced_groups` (the leaders and followers of the coalesced
/// groups). Anything else is bad.
fn parse_backend_filter(v: &str) -> Option<BackendScope> {
    match v {
        "cached" => Some(BackendScope::Cached),
        "coalesced" => Some(BackendScope::Coalesced),
        "coalesced_groups" => Some(BackendScope::CoalescedGroups),
        _ => v
            .parse::<u64>()
            .ok()
            .map(|b| BackendScope::Backend(b as usize)),
    }
}

/// The dashboard stats API route (`{path}/api/stats`): the proxy's live
/// [`ProxyStatus`] merged with the plugin's per-request aggregates,
/// range-scoped by the optional `?since` query parameter and
/// backend-scoped by the optional `?backend` query parameter
/// (an index, `cached`, `coalesced` or `coalesced_groups`).
pub(super) async fn dashboard_stats(
    State(state): State<AppState>,
    Query(q): Query<StatsQuery>,
) -> Result<axum::Json<Value>, (StatusCode, axum::Json<Value>)> {
    let scope = match &q.backend {
        None => BackendScope::All,
        Some(v) => match parse_backend_filter(v) {
            Some(s) => s,
            None => {
                return Err((
                    StatusCode::BAD_REQUEST,
                    axum::Json(json!({
                        "error": format!(
                            "bad backend filter {v:?}: use a backend index or \"cached\"/\"coalesced\"/\"coalesced_groups\""
                        )
                    })),
                ));
            }
        },
    };
    let d = state
        .dashboard
        .as_ref()
        .expect("dashboard stats route only mounted when a dashboard is loaded");
    Ok(axum::Json(d.stats(&capture_status(&state), q.since, scope)))
}

/// Snapshot of the proxy's live state for a dashboard stats poll: slot
/// occupancy, backend circuit breakers, coalesced groups and the KV meta
/// cache size (the plugin adds its own request aggregates on top).
pub(crate) fn capture_status(state: &AppState) -> ProxyStatus {
    let cfg = &state.config;
    let slots = state.sm.slot_snapshot();
    let in_flight = slots.iter().filter(|s| s.busy).count();
    let breaker = state.sm.breaker_state();
    let backends: Vec<BackendStatus> = cfg
        .backends
        .iter()
        .enumerate()
        .map(|(be, b)| {
            let br = breaker.get(be).cloned().unwrap_or_default();
            let busy = slots.iter().filter(|s| s.be == be && s.busy).count();
            BackendStatus {
                url: b.url.clone(),
                n_slots: b.n_slots,
                busy_slots: busy,
                down: br.down,
                cooldown_secs: br.cooldown_secs,
                failure_streak: br.failure_streak,
                drained: br.drained,
                model_id: b.model_id.clone(),
                // PD role + the KV gate: the dashboard's backends tab
                // shows the role and the PD pool membership it implies
                // (a `kv_cache: false` backend is excluded from both
                // pools — fused/fallback only).
                role: b.role.as_str().to_string(),
                kv_cache: b.kv_cache,
            }
        })
        .collect();
    let meta_files = std::fs::read_dir(&cfg.meta_dir)
        .map(|d| d.filter(|e| e.is_ok()).count())
        .unwrap_or(0);
    // The per-slot "live KV key" tags (the in-memory mirror of the
    // slot manager's `last_kv` beliefs) — the dashboard's KV Cache tab
    // shows which key each slot is currently believed to run.
    let live_kv: Vec<LiveKv> = state
        .meta_store
        .live()
        .into_iter()
        .map(|(key, g)| LiveKv {
            key,
            backend: g.be,
            slot: g.slot,
        })
        .collect();
    // The operator-pinned KV keys (the dashboard's KV Cache tab shows a
    // pin marker on their rows): pinned entries are excluded from every
    // cleanup path — see `hashing::Meta::pinned`.
    let pinned_keys = state.meta_store.pinned_keys();
    // Every key the meta store mirrors (the dashboard's KV Cache tab
    // prechecks pinability against it — a row whose key is absent has
    // been cleaned up, so its pin button renders disabled).
    let meta_keys = state.meta_store.keys();
    ProxyStatus {
        version: crate::config::VERSION.to_string(),
        uptime_secs: process_start().elapsed().as_secs_f64(),
        model_id: cfg.model_id.clone(),
        port: cfg.port,
        coalesce_requests: cfg.coalesce_requests,
        slot_routing_policy: cfg.slot_routing_policy.as_str().to_string(),
        big_threshold_words: cfg.big_threshold_words,
        words_per_block: cfg.words_per_block,
        skip_save_similarity_th: cfg.skip_save_similarity_th,
        meta_max: cfg.meta_max,
        meta_files,
        in_flight,
        total_slots: slots.len(),
        active_groups: state.sf.len(),
        backends,
        slots,
        live_kv,
        pinned_keys,
        meta_keys,
    }
}
