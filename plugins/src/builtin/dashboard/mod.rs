//! `dashboard` plugin — real-time proxy cache statistics web dashboard.
//!
//! The plugin is loaded from the `PLUGINS` configuration like any other
//! plugin; when a dashboard is loaded the proxy serves
//!
//! - `GET {path}` — a self-contained HTML page (inline CSS + JS, no
//!   external assets),
//! - `GET {path}/api/stats` — the current JSON payload: the proxy's live
//!   state (slots, backends, circuit breakers, coalesced groups, meta
//!   files — a [`crate::api::ProxyStatus`] snapshot filled in by the
//!   proxy on every poll) merged with the aggregates below. The endpoint
//!   accepts two optional query parameters: `?since=<unix seconds>`
//!   scopes the aggregates to `[since, now]` and `?backend=<index>`
//!   restricts them to the records that ran on one backend, while
//!   `?backend=cached` restricts them to the records served from the
//!   result cache (they never touch a backend), `?backend=coalesced` to
//!   the coalesced followers (they joined an in-flight group and never
//!   touch a backend) and `?backend=coalesced_groups` to every request
//!   of the coalesced groups (leader and followers); absent = all
//!   backends — no filtering, every statistic includes all of them;
//!   without
//!   `?since` the payload is the lifetime counters plus
//!   the trailing `window_secs` series.
//!
//! The proxy feeds the plugin one [`RequestLogRecord`] per finished
//! request (success, error, rejection or disconnect — the same records
//! the request logger receives). The dashboard's own routes (the page
//! and the stats API) are excluded: they are neither logged nor fed
//! into the aggregates. From those it keeps, in memory:
//!
//! - **counters** — total requests by status class, cache hits, KV
//!   restores, big/streamed requests, coalesced followers, token totals,
//!   process resource totals (CPU ms and disk bytes read/written — the
//!   proxy's own per-request deltas — plus peak resident memory, a gauge
//!   that is maxed rather than summed), average duration /
//!   time-to-first-token / generation rate — kept for all backends and
//!   per backend index (the `?backend` filter),
//! - **time series** — one bucket of `bucket_secs` (full request
//!   counters per bucket, plus per-backend sub-counters for the
//!   `?backend` filter) covering the whole process lifetime, bounded by
//!   `MAX_BUCKETS` (oldest dropped first); a range query over many
//!   buckets is coarsened to at most `MAX_SERIES_POINTS` points before
//!   it is served, so the payload stays small for long ranges. Each
//!   bucket also keeps a bounded log-histogram of the per-request
//!   resource and token values (CPU ms, disk bytes read/written,
//!   resident RAM, completion tokens, cached prompt tokens)
//!   per scope (all backends, each backend index, cached, coalesced,
//!   coalesced groups — only the occupied bins are stored, so the
//!   per-bucket memory stays small), from which the series points
//!   carry approximate `p50`/`p95` fields per metric that the page
//!   overlays on the resource and token charts as per-bucket
//!   percentile ticks (correct for every `?backend` filter value); the
//!   series also carries `pct_overall` — the window/range-wide
//!   per-request p50/p95 of each metric for the selected scope — and
//!   `pct_overall_agg`, the same percentiles of the drawn per-bucket
//!   aggregate values (the bars themselves), and the page draws both
//!   as full-width line pairs on the resource and token charts;
//! - **recent requests** — a ring buffer of the last `max_recent`
//!   finished requests (status, backend index, duration, key, the PD
//!   disaggregation fields — how the request was served (`pd` / `sticky` /
//!   `fallback`), the slot that ran the prefill task and the KV save
//!   handoff duration, present when PD served the request — the
//!   save-skip similarity of the best restore candidate — the shared
//!   prefix's share of the request's own blocks, the metric
//!   `SKIP_SAVE_SIMILARITY_TH` compares against — with the candidate key
//!   when it differs from the request's own key — the total duration of
//!   the request's KV-cache restore API call when one was made, the
//!   KV-cache API-call badges — whether the `action=restore` call was made and how
//!   it turned out, and whether the `action=save` call was made, was
//!   skipped by the skip rules, or was not applicable — flags, tokens,
//!   timings); each
//!   backend scope (all backends, each backend
//!   index, the `cached` scope, the `coalesced` scope and the
//!   `coalesced_groups` scope) keeps its own ring, so selecting a
//!   filter keeps showing that scope's recent rows even after they have
//!   rotated out of the all-backends ring.
//!
//! The page polls the stats endpoint every `refresh_ms` and renders
//! stat cards, then a tabbed panel whose "General" tab stacks the
//! throughput bar-chart panel (its three charts — requests, completion
//! tokens and cached tokens per bucket — laid out in one row of three
//! columns) above the resources bar-chart panel (one row of four
//! columns of the proxy's own CPU ms, peak RAM, disk bytes read and disk
//! bytes written per bucket — the additive cpu/disk charts also draw the
//! window total next to the max); the remaining tabs hold the backend table
//! (with the backend's PD role and the PD pool membership it implies — a
//! `kv_cache: false` backend is excluded from both pools, fused/fallback
//! path only — and a per-backend Drain/Resume control button that POSTs to
//! the proxy's own /_control operator endpoint — a drained backend shows a
//! DRAINED badge and no new request is assigned to it until resumed), the
//! per-backend slot occupancy grid (each backend's slots grouped under
//! its label), the recent-requests table (with the backend index and slot
//! of each request, the PD column — serving mode, prefill slot and KV
//! transfer duration when PD served it — the duration of its KV-cache
//! restore / save API calls when made, and a badge per call for whether it
//! was made, skipped or not applicable) and the KV-cache table (each
//! distinct restored request
//! key with its lifetime restore count — and how many of those restores
//! were warm, i.e. the picked slot already ran the KV, so the restore API
//! call was skipped — the total duration of the restore API calls for the
//! key, its created time, the last-restore time, and the backend/slot that
//! served it, sorted by the highest count; its pin column holds a per-row
//! Pin / Unpin button that POSTs the key's full 64-hex form to the proxy's
//! own `/_control/meta/pin|unpin` operator endpoints — a pinned entry is
//! excluded from every cleanup path and the pin survives proxy restarts —
//! with a star marker on pinned rows). A
//! time-filter dropdown, grouped into presets (30 seconds, 1 minute, 5
//! minutes, 15 minutes) and other (custom time, or all time), and a
//! backend-filter dropdown (default: all backends — no filtering; an
//! index, the `cached` option for the records served from the result
//! cache, the `coalesced` option for the coalesced followers or the
//! `coalesced_groups` option for the whole coalesced groups) scope
//! the cards, charts and recent table to the selected range and backend
//! by polling with
//! `?since=<unix seconds>&backend=<index|cached|coalesced|coalesced_groups>`.
//! The page's own URL takes the same `?backend` param to deep-link the
//! backend filter (the dropdown's selection, applied on the first render
//! once its options exist).
//! All
//! aggregates reset on proxy restart; nothing is persisted.
//!
//! Params:
//! - `path` (default `/dashboard`): page URL path (must start with `/`;
//!   the stats API is mounted at `{path}/api/stats`),
//! - `refresh_ms` (default `2000`, range 100..=3600000): the page's
//!   polling interval,
//! - `window_secs` (default `300`, range 10..=86400): trailing window
//!   for the series of a stats poll without `?since`,
//! - `bucket_secs` (default `5`, range 1..=3600): time-series bucket
//!   size,
//! - `max_recent` (default `100`, range 0..=10000; `0` = no recent
//!   list): ring buffer size.

mod json;
mod params;
mod percentiles;
mod stats;

#[cfg(test)]
mod tests;

pub use params::{DashboardParams, KvEntry, validate};
pub use percentiles::{PCT_BINS, PCT_FLOOR, Pct, PctSet};
pub use stats::{Bucket, Counters, Inner, RecentRow};

use crate::api::{BackendScope, Dashboard, ProxyStatus, RequestLogRecord};
use crate::registry::{PluginError, PluginFactory};
use json::{
    bucket_counters, bucket_pct, counters_json, counters_point, pct_overall_json,
    point_agg_percentiles, scope_pct_overall,
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

/// Plugin name (registry key).
pub const NAME: &str = "dashboard";
/// Default page URL path.
pub const DEFAULT_PATH: &str = "/dashboard";
/// Default page polling interval in milliseconds.
pub const DEFAULT_REFRESH_MS: u64 = 2000;
/// Default trailing window (seconds) for stats polls without `?since`.
pub const DEFAULT_WINDOW_SECS: u64 = 300;
/// Default time-series bucket size in seconds.
pub const DEFAULT_BUCKET_SECS: u64 = 5;
/// Default recent-requests ring size (per backend scope).
pub const DEFAULT_MAX_RECENT: usize = 100;
/// The caller-identity tenant id the dashboard shows for requests that
/// carry no authenticated identity: the proxy runs without an identity
/// registry (identity disabled), or the request was rejected before
/// authentication (e.g. a 401).
pub const ANONYMOUS_TENANT: &str = "anonymous";
/// Hard cap on the retained time-series buckets (oldest dropped first):
/// bounds the memory of the lifetime series that backs the "all time"
/// filter. At the default 5 s bucket this is ~69 days of history.
pub const MAX_BUCKETS: usize = 50_000;
/// Maximum number of points a range query serves for the time series:
/// longer ranges are coarsened (merged into a multiple of `bucket_secs`)
/// down to this many points, keeping the payload small.
pub const MAX_SERIES_POINTS: usize = 360;
/// Hard cap on the distinct keys retained in the per-key KV tally (the
/// "KV Cache" tab): on overflow the lowest-count key is dropped, so the
/// most-restored keys are always shown (never-restored, save-only keys go
/// first).
pub const MAX_KV_KEYS: usize = 512;
/// The built-in dashboard adapter (see the module docs).
pub struct DashboardPlugin {
    path: String,
    refresh_ms: u64,
    window_secs: u64,
    bucket_secs: u64,
    max_recent: usize,
    inner: Mutex<Inner>,
}

/// Unix time (whole seconds) for the aggregates.
pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

impl DashboardPlugin {
    /// Create a plugin from a params set (validates it first).
    pub fn new(params: DashboardParams) -> Result<Arc<Self>, String> {
        validate(&params)?;
        Ok(Arc::new(Self {
            path: params.path,
            refresh_ms: params.refresh_ms,
            window_secs: params.window_secs,
            bucket_secs: params.bucket_secs,
            max_recent: params.max_recent,
            inner: Mutex::new(Inner::default()),
        }))
    }

    /// Record one finished request, timestamped with the current time.
    pub fn record_now(&self, record: &RequestLogRecord) -> Result<(), String> {
        self.record_at(now_secs() as f64, record)
    }

    /// Record one finished request at an explicit finish time (unix
    /// seconds) — test hook for deterministic series/pruning.
    pub fn record_at(&self, now: f64, record: &RequestLogRecord) -> Result<(), String> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|e| format!("dashboard lock poisoned: {e}"))?;
        inner.add_event(now as u64, record, self.bucket_secs, self.max_recent);
        Ok(())
    }

    /// Coarsen `buckets` to at most [`MAX_SERIES_POINTS`] chart points:
    /// beyond the cap, consecutive buckets are merged into a step aligned
    /// to a multiple of `bucket_secs` (raw buckets are already aligned,
    /// so every merged point keeps an exact start time). `scope` selects
    /// the per-scope sub-counters (`All` = the bucket totals) and the
    /// matching percentile sub-histograms (every scope keeps its own,
    /// so every view's points carry the `p50`/`p95` fields — `null`
    /// where the scope has no values in the bucket).
    /// Returns the effective step and the slim points.
    fn series_points(
        buckets: &[Bucket],
        bucket_secs: u64,
        scope: BackendScope,
    ) -> (u64, Vec<Value>) {
        if buckets.len() <= MAX_SERIES_POINTS {
            let zeros = Counters::default();
            return (
                bucket_secs,
                buckets
                    .iter()
                    .map(|b| {
                        counters_point(
                            b.t,
                            bucket_counters(b, scope).unwrap_or(&zeros),
                            bucket_pct(b, scope),
                        )
                    })
                    .collect(),
            );
        }
        let step = bucket_secs * buckets.len().div_ceil(MAX_SERIES_POINTS) as u64;
        let mut merged: Vec<(u64, Counters, PctSet)> = Vec::with_capacity(MAX_SERIES_POINTS);
        for b in buckets {
            let t = (b.t / step) * step;
            let zeros = Counters::default();
            let c = bucket_counters(b, scope).unwrap_or(&zeros).clone();
            let p = bucket_pct(b, scope).cloned().unwrap_or_default();
            match merged.last_mut() {
                Some((mt, mc, mp)) if *mt == t => {
                    mc.merge(&c);
                    mp.merge(&p);
                }
                _ => merged.push((t, c, p)),
            }
        }
        (
            step,
            merged
                .iter()
                .map(|(t, c, p)| counters_point(*t, c, Some(p)))
                .collect(),
        )
    }

    /// The stats payload: the proxy's live [`ProxyStatus`] merged with
    /// the plugin's aggregates, range-scoped by `since` (unix seconds,
    /// from the `?since` query parameter) and backend-scoped by
    /// `backend` (a backend index, from the `?backend` query parameter;
    /// `None` = all backends — every statistic includes everything):
    ///
    /// - `Some(s)` — `counters` holds the lifetime counters of the
    ///   selected backend scope; `range` carries the counters of
    ///   `[s, now]` (the lifetime counters themselves when `s` is at
    ///   or before the oldest retained bucket — exact while nothing has
    ///   been dropped past [`MAX_BUCKETS`]) and `series` holds the
    ///   range's buckets, coarsened to at most [`MAX_SERIES_POINTS`]
    ///   points. The page's time filter uses this.
    /// - `None` — the legacy shape: lifetime counters of the selected
    ///   backend scope plus the trailing `window_secs` of the series
    ///   (as of now) and its rates.
    ///
    /// In both shapes, the series also carries `pct_overall` for the
    /// selected scope — the window/range-wide per-request `p50`/`p95`
    /// of each metric (the merge of the scope's buckets'
    /// sub-histograms, `null` per metric without data) that the page
    /// draws as full-width lines on the resource and token charts (a
    /// backend index that never served a request in the window has no
    /// `pct_overall`) — and `pct_overall_agg`, the same percentiles of
    /// the drawn per-bucket aggregate values (the bars themselves; the
    /// page's second full-width line pair, "bars p50/p95").
    pub fn stats_inner(
        &self,
        proxy: &ProxyStatus,
        since: Option<u64>,
        scope: BackendScope,
    ) -> Value {
        let inner = self.inner.lock().expect("dashboard lock poisoned");
        // The lifetime counters of the selected scope: a selected backend
        // that never got traffic yields zero counters (records with no
        // backend index count only into the all-backends total).
        let lifetime = match scope {
            BackendScope::All => inner.counters.clone(),
            BackendScope::Backend(b) => inner.by_be.get(b).cloned().unwrap_or_default(),
            BackendScope::Cached => inner.cached.clone(),
            BackendScope::Coalesced => inner.coalesced.clone(),
            BackendScope::CoalescedGroups => inner.coalesced_groups.clone(),
        };
        let payload = json!({
            "version": proxy.version,
            "uptime_secs": proxy.uptime_secs,
            "model": proxy.model_id,
            "window_secs": self.window_secs,
            "refresh_ms": self.refresh_ms,
            "proxy": serde_json::to_value(proxy).unwrap_or(Value::Null),
            "counters": counters_json(&lifetime),
        });
        let mut payload = payload;
        match since {
            Some(s) => {
                // The range `[s, now]` at bucket granularity: the buckets
                // that start at or after `s` (a bucket covers
                // `[t, t + bucket_secs)`).
                let start = inner.buckets.partition_point(|b| b.t < s);
                let range_buckets = &inner.buckets[start..];
                let range_counters = if start == 0 {
                    lifetime.clone()
                } else {
                    match scope {
                        BackendScope::All => Counters::sum(range_buckets.iter()),
                        BackendScope::Backend(b) => Counters::sum_for(range_buckets.iter(), b),
                        BackendScope::Cached => Counters::sum_cached(range_buckets.iter()),
                        BackendScope::Coalesced => Counters::sum_coalesced(range_buckets.iter()),
                        BackendScope::CoalescedGroups => {
                            Counters::sum_coalesced_groups(range_buckets.iter())
                        }
                    }
                };
                let (step, points) = Self::series_points(range_buckets, self.bucket_secs, scope);
                // The range-wide p50/p95 of the drawn per-bucket
                // aggregate values (the bars themselves) — the page's
                // second full-width line pair ("bars p50/p95").
                let pct_overall_agg = point_agg_percentiles(&points);
                payload["range"] = json!({
                    "since": s,
                    "counters": counters_json(&range_counters),
                });
                let mut series = json!({
                    "bucket_secs": step,
                    "buckets": points,
                });
                // The range-wide p50/p95 of the scope (per-bucket
                // ticks and full-width lines both come from these
                // histograms) — the merge of the scope's buckets'
                // sub-histograms is the exact union of their
                // per-request samples.
                if let Some(overall) = scope_pct_overall(range_buckets.iter(), scope) {
                    series["pct_overall"] = pct_overall_json(&overall);
                }
                if let Some(agg) = pct_overall_agg {
                    series["pct_overall_agg"] = agg;
                }
                payload["series"] = series;
            }
            None => {
                // Legacy shape: the trailing `window_secs` of the series
                // (as of now) and its rates.
                let now = now_secs();
                let window: Vec<&Bucket> = inner
                    .buckets
                    .iter()
                    .filter(|b| now.saturating_sub(b.t) < self.window_secs)
                    .collect();
                let zeros = Counters::default();
                let reqs_window: u64 = window
                    .iter()
                    .map(|b| bucket_counters(b, scope).unwrap_or(&zeros).total)
                    .sum();
                let toks_window: u64 = window
                    .iter()
                    .map(|b| {
                        bucket_counters(b, scope)
                            .unwrap_or(&zeros)
                            .completion_tokens
                    })
                    .sum();
                let w = self.window_secs as f64;
                let points: Vec<Value> = window
                    .iter()
                    .map(|b| {
                        counters_point(
                            b.t,
                            bucket_counters(b, scope).unwrap_or(&zeros),
                            bucket_pct(b, scope),
                        )
                    })
                    .collect();
                // The window-wide p50/p95 of the drawn per-bucket
                // aggregate values (the bars themselves) — the page's
                // second full-width line pair ("bars p50/p95").
                let pct_overall_agg = point_agg_percentiles(&points);
                let mut series = json!({
                    "bucket_secs": self.bucket_secs,
                    "window_reqs": reqs_window,
                    "window_completions": toks_window,
                    "req_per_sec": reqs_window as f64 / w,
                    "tok_per_sec": toks_window as f64 / w,
                    "buckets": points,
                });
                // The window-wide p50/p95 of the scope — the merge of
                // the scope's buckets' sub-histograms is the exact
                // union of their per-request samples.
                if let Some(overall) = scope_pct_overall(window.iter().copied(), scope) {
                    series["pct_overall"] = pct_overall_json(&overall);
                }
                if let Some(agg) = pct_overall_agg {
                    series["pct_overall_agg"] = agg;
                }
                payload["series"] = series;
            }
        }
        // The recent ring for the selected scope — each scope keeps its
        // own ring, so a filter shows that scope's recent rows rather
        // than filtering the all-backends ring (the page also re-applies
        // the time filter client-side).
        let recent: &[RecentRow] = match scope {
            BackendScope::Backend(b) => inner.recent_by_be.get(b).map_or(&[], Vec::as_slice),
            BackendScope::Cached => &inner.recent_cached,
            BackendScope::Coalesced => &inner.recent_coalesced,
            BackendScope::CoalescedGroups => &inner.recent_coalesced_groups,
            BackendScope::All => &inner.recent,
        };
        payload["recent"] = serde_json::to_value(recent).unwrap_or(Value::Null);
        // The per-key KV tally (the "KV Cache" tab): each distinct key
        // with a successful restore or a completed KV save, with how often
        // it was restored (and how many of those restores were warm — the
        // slot already ran the KV, so the restore API call was skipped)
        // and the totals of its restore/save API call durations, sorted by
        // the highest restored count (ties broken by key for a stable
        // order). Lifetime — not scoped by `since`/`scope`, since the KV
        // cache is a live state like the meta files.
        let mut kv: Vec<(&String, &KvEntry)> = inner.restore_counts.iter().collect();
        kv.sort_by(|a, b| b.1.count.cmp(&a.1.count).then_with(|| a.0.cmp(b.0)));
        // The proxy's per-slot "live KV key" tags (see `ProxyStatus::live_kv`
        // and the `lpcache` crate's `meta_store`): which backend/slot each
        // key is *currently believed* to be running on — merged into the
        // per-key rows below as `live_backend` / `live_slot`. The tags
        // carry the full (64-hex) key while this tally's key is the request
        // log's 16-char form, so the match is by prefix; the tag list is
        // oldest-first, so the first hit from the end is the newest tag.
        let kv_json: Vec<Value> = kv
            .iter()
            .map(|(k, e)| {
                let (live_backend, live_slot) = proxy
                    .live_kv
                    .iter()
                    .rev()
                    .find(|l| l.key.starts_with(k.as_str()))
                    .map(|l| (Some(l.backend), Some(l.slot)))
                    .unwrap_or((None, None));
                // Operator pin state (the `pinned` flag in the key's meta
                // file — the entry is excluded from every cleanup path):
                // same 16-char prefix match as the live-slot merge.
                let pinned = proxy.pinned_keys.iter().any(|p| p.starts_with(k.as_str()));
                // Pin precheck: does the key's meta file still exist (the
                // proxy's mirror of META_DIR, exact full-key match)? A row
                // whose entry was already cleaned up (META_MAX LRU / chain
                // depth) renders a DISABLED pin button instead of POSTing
                // a pin that would 404 — the row stays pinnable again if
                // the key is cached later.
                let meta_exists = e
                    .key_full
                    .as_deref()
                    .is_some_and(|kf| proxy.meta_keys.iter().any(|m| m == kf));
                json!({
                    "key": k,
                    "key_full": e.key_full,
                    "count": e.count,
                    "warm": e.warm,
                    "restore_ms": e.restore_ms_total,
                    "save_ms": e.save_ms_total,
                    "created_ts": e.created_ts,
                    "last_ts": e.last_ts,
                    "backend": e.backend,
                    "slot": e.slot,
                    "live_backend": live_backend,
                    "live_slot": live_slot,
                    "pinned": pinned,
                    "meta_exists": meta_exists,
                })
            })
            .collect();
        payload["kv_cache"] = serde_json::to_value(kv_json).unwrap_or(Value::Null);
        payload
    }
}

impl Dashboard for DashboardPlugin {
    fn name(&self) -> &str {
        NAME
    }

    fn path(&self) -> &str {
        &self.path
    }

    fn html(&self) -> String {
        PAGE_HTML
            .replace("__REFRESH_MS__", &self.refresh_ms.to_string())
            .replace("__STATS_PATH__", &self.stats_path())
    }

    fn stats(&self, proxy: &ProxyStatus, since: Option<u64>, scope: BackendScope) -> Value {
        self.stats_inner(proxy, since, scope)
    }

    fn record(&self, record: &RequestLogRecord) -> Result<(), String> {
        self.record_now(record)
    }
}

/// The `dashboard` plugin factory (JSON params per the module docs).
pub struct DashboardPluginFactory;

impl PluginFactory for DashboardPluginFactory {
    fn create_dashboard(&self, params: &Value) -> Result<Option<Arc<dyn Dashboard>>, PluginError> {
        let parsed = match serde_json::from_value::<DashboardParams>(params.clone()) {
            Ok(p) => p,
            Err(e) => {
                return Err(PluginError::BadParams {
                    name: NAME.to_string(),
                    message: format!("invalid params: {e}"),
                });
            }
        };
        match DashboardPlugin::new(parsed) {
            Ok(d) => Ok(Some(d)),
            Err(e) => Err(PluginError::BadParams {
                name: NAME.to_string(),
                message: e,
            }),
        }
    }
}

// ---------------------------------------------------------------------------
// The dashboard page (self-contained: inline CSS + JS, no external assets).
// The markup lives in `dashboard.html` next to this module and is embedded at
// compile time via `include_str!` — the binary stays self-contained (no
// runtime file lookup) while the page is maintained as a plain HTML file.
// `__REFRESH_MS__` / `__STATS_PATH__` are substituted at render time.
// ---------------------------------------------------------------------------

const PAGE_HTML: &str = include_str!("../dashboard.html");
