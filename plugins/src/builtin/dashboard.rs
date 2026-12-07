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

use crate::api::{BackendScope, Dashboard, ProxyStatus, RequestLogRecord};
use crate::registry::{PluginError, PluginFactory};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashMap;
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

/// Per-key state for the "KV Cache" tab: how many times the key was served
/// via a successful KV restore (lifetime), how many of those were warm
/// (the picked slot already ran the KV, so the backend's `action=restore`
/// call was skipped), the total duration of the
/// backend's `action=restore` API calls for the key (lifetime — the
/// requests that skipped the call, because the slot was already running
/// the KV, contribute nothing), the total duration of the backend's
/// `action=save` API calls for the key (lifetime), the backend/slot that
/// served the most recent restore or save, and when the key first appeared
/// in the tally (its first restore or save — the "created" time) and was
/// most recently restored or saved (unix seconds). A key enters the tally
/// on its first successful restore *or* its first completed KV save (a
/// save-only key has a restore count of 0).
#[derive(Debug, Clone)]
pub struct KvEntry {
    /// Lifetime count of successful KV restores for this key.
    pub count: u64,
    /// Lifetime count of this key's successful restores that skipped the
    /// backend's `action=restore` call because the picked slot was already
    /// running the KV (the "warm" restores; `count` minus this is the cold
    /// count).
    pub warm: u64,
    /// Lifetime total duration in ms of the backend's `action=restore`
    /// API calls for this key (skipped restores — no API call — add 0).
    pub restore_ms_total: f64,
    /// Lifetime total duration in ms of the backend's `action=save` API
    /// calls for this key (0 when the key was never saved, or every save
    /// attempt errored).
    pub save_ms_total: f64,
    /// Unix seconds when this key first appeared in the tally (its first
    /// restore or save) — the "created" time shown on the KV Cache tab.
    pub created_ts: u64,
    /// Unix seconds of the most recent restore or save of this key.
    pub last_ts: u64,
    /// The backend index that served the most recent restore or save.
    pub backend: Option<usize>,
    /// The slot that served the most recent restore or save.
    pub slot: Option<usize>,
    /// The key's full 64-hex sha256 form (the tally's map key is the
    /// 16-char log form) — the KV Cache tab's pin control POSTs it to the
    /// proxy's `/_control/meta/pin|unpin` operator endpoints (`None` when
    /// no record carried it: the row then shows no pin button).
    pub key_full: Option<String>,
}

fn default_path() -> String {
    DEFAULT_PATH.to_string()
}
fn default_refresh_ms() -> u64 {
    DEFAULT_REFRESH_MS
}
fn default_window_secs() -> u64 {
    DEFAULT_WINDOW_SECS
}
fn default_bucket_secs() -> u64 {
    DEFAULT_BUCKET_SECS
}
fn default_max_recent() -> usize {
    DEFAULT_MAX_RECENT
}

/// JSON parameters of the `dashboard` plugin.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DashboardParams {
    /// Page URL path (must start with `/`).
    #[serde(default = "default_path")]
    pub path: String,
    /// Page polling interval in milliseconds (100..=3600000).
    #[serde(default = "default_refresh_ms")]
    pub refresh_ms: u64,
    /// Trailing window (seconds) for the time series and rates of a
    /// stats poll without `?since` (10..=86400).
    #[serde(default = "default_window_secs")]
    pub window_secs: u64,
    /// Time-series bucket size in seconds (1..=3600).
    #[serde(default = "default_bucket_secs")]
    pub bucket_secs: u64,
    /// Recent-requests ring size per backend scope (0..=10000;
    /// `0` = no recent list).
    #[serde(default = "default_max_recent")]
    pub max_recent: usize,
}

impl Default for DashboardParams {
    fn default() -> Self {
        Self {
            path: default_path(),
            refresh_ms: default_refresh_ms(),
            window_secs: default_window_secs(),
            bucket_secs: default_bucket_secs(),
            max_recent: default_max_recent(),
        }
    }
}

/// Validate a parsed params set (the factory reports the first problem as
/// [`PluginError::BadParams`]).
pub fn validate(params: &DashboardParams) -> Result<(), String> {
    if !params.path.starts_with('/') {
        return Err(format!(
            "`path` must start with '/' (got {:?})",
            params.path
        ));
    }
    if !(100..=3_600_000).contains(&params.refresh_ms) {
        return Err(format!(
            "`refresh_ms` must be in 100..=3600000 (got {})",
            params.refresh_ms
        ));
    }
    if !(10..=86_400).contains(&params.window_secs) {
        return Err(format!(
            "`window_secs` must be in 10..=86400 (got {})",
            params.window_secs
        ));
    }
    if !(1..=3600).contains(&params.bucket_secs) {
        return Err(format!(
            "`bucket_secs` must be in 1..=3600 (got {})",
            params.bucket_secs
        ));
    }
    if params.max_recent > 10_000 {
        return Err(format!(
            "`max_recent` must be in 0..=10000 (got {})",
            params.max_recent
        ));
    }
    Ok(())
}

/// A bounded, mergeable log-spaced histogram of non-negative values —
/// the approximate `p50`/`p95` of the per-request resource and token
/// values of one series bucket (or the merge of several buckets).
///
/// Bin `i` covers `[PCT_FLOOR * 10^(i/3), PCT_FLOOR * 10^((i+1)/3))` —
/// each bin spans a factor of `10^(1/3)` ≈ 2.15, and a reported
/// percentile is the geometric midpoint of the bin its rank falls in
/// (like a Prometheus histogram quantile, the precision is a constant
/// relative factor, independent of the value's magnitude). Values
/// below the floor (exact zeros and negative sampling noise) count
/// into `zeros`.
///
/// The shape is fixed (at most `PCT_BINS` bins covering
/// `[0.1, 10^13)` — from 0.1 ms of CPU or a single token to 10 TiB of
/// bytes) regardless
/// of how many requests land in the bucket, and merging is bin-wise
/// addition — exactly what series coarsening does to the percentiles
/// of the buckets it folds into one point. Only the *occupied* bins are
/// stored (a sorted `(bin, count)` list), so the common case — a
/// handful of distinct values per bucket — costs a few bytes per
/// metric instead of the full 39 bins, which is what makes the
/// per-scope histograms (one set per backend/scope per bucket)
/// affordable. Counts saturate at `u16::MAX` per bin (65 535 requests
/// in one bin of one bucket — beyond any realistic rate).
#[derive(Debug, Clone, Default)]
pub struct Pct {
    /// The occupied `(bin, count)` pairs, sorted by bin (an absent bin
    /// has count 0; see the type docs for the bin layout).
    bins: Vec<(u8, u16)>,
    /// Values below the floor (exact zeros and negative noise).
    zeros: u16,
}

/// Histogram floor: the lowest value with its own bin (0.1 — a hundredth
/// of a millisecond of CPU, far below any per-request value worth
/// distinguishing).
pub const PCT_FLOOR: f64 = 0.1;
/// Number of histogram bins: three sub-bins per order of magnitude over
/// 13 decades (`[0.1, 10^13)`).
pub const PCT_BINS: usize = 39;

impl Pct {
    /// The bin of a value at or above the floor (values past the last
    /// bin clamp to it).
    fn bin_of(v: f64) -> usize {
        let i = ((v / PCT_FLOOR).log10() * 3.0).floor() as usize;
        i.min(PCT_BINS - 1)
    }

    /// Fold one value in.
    fn add(&mut self, v: f64) {
        if !v.is_finite() || v <= 0.0 || v < PCT_FLOOR {
            self.zeros = self.zeros.saturating_add(1);
            return;
        }
        let i = Self::bin_of(v) as u8;
        match self.bins.iter_mut().find(|(b, _)| *b == i) {
            Some((_, c)) => *c = c.saturating_add(1),
            None => {
                // keep the list sorted by bin (it is tiny — a linear
                // scan beats any bookkeeping)
                let pos = self
                    .bins
                    .iter()
                    .position(|(b, _)| *b > i)
                    .unwrap_or(self.bins.len());
                self.bins.insert(pos, (i, 1));
            }
        }
    }

    /// Merge another histogram (bin-wise addition of the occupied bins).
    fn merge(&mut self, o: &Pct) {
        self.zeros = self.zeros.saturating_add(o.zeros);
        if o.bins.is_empty() {
            return;
        }
        if self.bins.is_empty() {
            self.bins = o.bins.clone();
            return;
        }
        // merge the two sorted lists (merge sort's merge step)
        let mut out = Vec::with_capacity(self.bins.len() + o.bins.len());
        let mut a = self.bins.iter().copied();
        let mut b = o.bins.iter().copied();
        let (mut na, mut nb) = (a.next(), b.next());
        while let (Some(x), Some(y)) = (na, nb) {
            if x.0 < y.0 {
                out.push(x);
                na = a.next();
            } else if x.0 > y.0 {
                out.push(y);
                nb = b.next();
            } else {
                out.push((x.0, x.1.saturating_add(y.1)));
                na = a.next();
                nb = b.next();
            }
        }
        if let Some(x) = na {
            out.push(x);
            out.extend(a);
        }
        if let Some(y) = nb {
            out.push(y);
            out.extend(b);
        }
        self.bins = out;
    }

    /// The nearest-rank `p`-th percentile (a percent, `0 < p < 100`) as
    /// the geometric midpoint of its bin — `None` when no value was
    /// ever folded in, `0.0` when the rank falls in the zero bin.
    fn quantile(&self, p: f64) -> Option<f64> {
        let total = self.zeros as u64 + self.bins.iter().map(|&(_, c)| c as u64).sum::<u64>();
        if total == 0 {
            return None;
        }
        let rank = ((p / 100.0) * total as f64).ceil().clamp(1.0, total as f64) as u64;
        let mut acc = self.zeros as u64;
        if rank <= acc {
            return Some(0.0);
        }
        for &(i, c) in &self.bins {
            acc += c as u64;
            if rank <= acc {
                return Some(PCT_FLOOR * 10f64.powf((i as f64 + 0.5) / 3.0));
            }
        }
        // Unreachable (rank <= total), but a rank past every occupied
        // bin means the last occupied bin.
        Some(
            self.bins
                .last()
                .map(|&(i, _)| PCT_FLOOR * 10f64.powf((i as f64 + 0.5) / 3.0))
                .unwrap_or(0.0),
        )
    }
}

/// The per-request percentile histograms of one series bucket for one
/// scope — every scope (all backends, each backend index, cached,
/// coalesced, coalesced groups) keeps one set per bucket, so the
/// `p50`/`p95` fields the page overlays on the resource and token
/// charts are correct for every `?backend` filter value (see
/// [`Bucket::pct`] and the `pct_*` sub-histograms).
#[derive(Debug, Clone, Default)]
pub struct PctSet {
    /// Per-request CPU ms.
    pub cpu_ms: Pct,
    /// Per-request disk bytes read.
    pub disk_read: Pct,
    /// Per-request disk bytes written.
    pub disk_write: Pct,
    /// Per-request resident RAM bytes (the RSS gauge at completion —
    /// the per-request values behind the bucket's maxed `ram_bytes`).
    pub ram: Pct,
    /// Per-request completion tokens (the per-request values behind
    /// the bucket's summed `completion_tokens`).
    pub completion_tokens: Pct,
    /// Per-request cached (restored) prompt tokens (the per-request
    /// values behind the bucket's summed `cached_tokens` — the requests
    /// that restored nothing fold in as zero, so a p50 of 0 reads as
    /// "at least half the requests had no cache").
    pub cached_tokens: Pct,
}

impl PctSet {
    /// Fold one finished record in (a missing field is skipped, like
    /// every other aggregate).
    fn add(&mut self, record: &RequestLogRecord) {
        if let Some(v) = record.cpu_ms {
            self.cpu_ms.add(v);
        }
        if let Some(v) = record.disk_read_bytes {
            self.disk_read.add(v as f64);
        }
        if let Some(v) = record.disk_write_bytes {
            self.disk_write.add(v as f64);
        }
        if let Some(v) = record.ram_bytes {
            self.ram.add(v as f64);
        }
        if let Some(v) = record.completion_tokens {
            self.completion_tokens.add(v as f64);
        }
        if let Some(v) = record.cached_tokens {
            self.cached_tokens.add(v as f64);
        }
    }

    /// Merge another set (bin-wise, per metric).
    fn merge(&mut self, o: &PctSet) {
        self.cpu_ms.merge(&o.cpu_ms);
        self.disk_read.merge(&o.disk_read);
        self.disk_write.merge(&o.disk_write);
        self.ram.merge(&o.ram);
        self.completion_tokens.merge(&o.completion_tokens);
        self.cached_tokens.merge(&o.cached_tokens);
    }

    /// The `p50`/`p95` of each metric as the series-point fields (a
    /// metric without any value in the bucket yields `null`s).
    fn point_fields(&self) -> [(&'static str, Option<f64>); 12] {
        [
            ("cpu_ms_p50", self.cpu_ms.quantile(50.0)),
            ("cpu_ms_p95", self.cpu_ms.quantile(95.0)),
            ("disk_read_p50", self.disk_read.quantile(50.0)),
            ("disk_read_p95", self.disk_read.quantile(95.0)),
            ("disk_write_p50", self.disk_write.quantile(50.0)),
            ("disk_write_p95", self.disk_write.quantile(95.0)),
            ("ram_p50", self.ram.quantile(50.0)),
            ("ram_p95", self.ram.quantile(95.0)),
            (
                "completion_tokens_p50",
                self.completion_tokens.quantile(50.0),
            ),
            (
                "completion_tokens_p95",
                self.completion_tokens.quantile(95.0),
            ),
            ("cached_tokens_p50", self.cached_tokens.quantile(50.0)),
            ("cached_tokens_p95", self.cached_tokens.quantile(95.0)),
        ]
    }

    /// The merge of the histograms of a set of buckets — the exact
    /// union of their per-request samples, so the merged set's
    /// `p50`/`p95` cover the whole window/range of the series.
    fn merge_all<'a>(sets: impl Iterator<Item = &'a PctSet>) -> Self {
        let mut out = Self::default();
        for s in sets {
            out.merge(s);
        }
        out
    }
}

/// One time-series bucket of `bucket_secs` seconds: the request
/// counters of everything that finished in `[t, t + bucket_secs)`.
#[derive(Debug, Default, Clone)]
pub struct Bucket {
    /// Bucket start (unix seconds, aligned to the bucket size).
    pub t: u64,
    /// Request counters of the bucket (requests by status class, cache
    /// hits, restores, tokens and timing sums) — summing the buckets of
    /// a range yields the range's counters.
    pub c: Counters,
    /// Per-backend sub-counters (index = backend index): the
    /// backend-filtered view of the series. A record with no backend
    /// index (rejected before slot acquisition) counts only into `c`.
    /// Grown on demand as backend indices appear.
    pub by_be: Vec<Counters>,
    /// Cached-result sub-counters: the `?backend=cached` view of the
    /// series (the records served from the result cache, which never
    /// touch a backend).
    pub cached: Counters,
    /// Coalesced-follower sub-counters: the `?backend=coalesced` view of
    /// the series (the records that joined an in-flight group and never
    /// touch a backend).
    pub coalesced: Counters,
    /// Coalesced-group sub-counters: the `?backend=coalesced_groups`
    /// view of the series (the leaders and followers of the groups).
    pub coalesced_groups: Counters,
    /// Per-request resource and token percentile histograms of the
    /// bucket (all records — the all-backend view; see [`PctSet`]): the
    /// series points' `p50`/`p95` fields the page overlays on the
    /// resource and token charts. The `pct_*` sub-histograms below are
    /// the same per scope,
    /// so the fields are correct for every `?backend` filter value
    /// (only occupied bins are stored, see [`Pct`]).
    pub pct: PctSet,
    /// Per-backend percentile sub-histograms (index = backend index,
    /// grown on demand, parallel to `by_be`): the `?backend=<i>` views'
    /// percentiles.
    pub pct_by_be: Vec<PctSet>,
    /// Cached-result percentile sub-histograms: the
    /// `?backend=cached` view's percentiles.
    pub pct_cached: PctSet,
    /// Coalesced-follower percentile sub-histograms: the
    /// `?backend=coalesced` view's percentiles.
    pub pct_coalesced: PctSet,
    /// Coalesced-group percentile sub-histograms: the
    /// `?backend=coalesced_groups` view's percentiles.
    pub pct_coalesced_groups: PctSet,
}

impl Bucket {
    fn new(t: u64) -> Self {
        Self {
            t,
            c: Counters::default(),
            by_be: Vec::new(),
            cached: Counters::default(),
            coalesced: Counters::default(),
            coalesced_groups: Counters::default(),
            pct: PctSet::default(),
            pct_by_be: Vec::new(),
            pct_cached: PctSet::default(),
            pct_coalesced: PctSet::default(),
            pct_coalesced_groups: PctSet::default(),
        }
    }

    /// Fold one finished record into the bucket (total and, when the
    /// record ran on a backend, that backend's sub-counters; when it was
    /// served from the result cache, the cached-result sub-counters;
    /// when it was a coalesced follower or part of a coalesced group,
    /// those sub-counters — and each scope's percentile histograms the
    /// same way, so every scope's series carries its own
    /// `p50`/`p95` fields).
    fn add(&mut self, record: &RequestLogRecord) {
        self.c.add(record);
        self.pct.add(record);
        if let Some(be) = record.backend {
            if be >= self.by_be.len() {
                self.by_be.resize(be + 1, Counters::default());
                self.pct_by_be.resize(be + 1, PctSet::default());
            }
            self.by_be[be].add(record);
            self.pct_by_be[be].add(record);
        }
        if record.cache_hit == Some(true) {
            self.cached.add(record);
            self.pct_cached.add(record);
        }
        if record.coalesced == Some("follower") {
            self.coalesced.add(record);
            self.pct_coalesced.add(record);
        }
        if record.coalesced.is_some() {
            self.coalesced_groups.add(record);
            self.pct_coalesced_groups.add(record);
        }
    }
}

/// One finished request in the recent-requests ring.
#[derive(Debug, Clone, serde::Serialize)]
pub struct RecentRow {
    /// Finish time (unix seconds, fractional).
    pub ts: f64,
    /// Response status code.
    pub status: u16,
    /// Request duration in seconds.
    pub duration_secs: f64,
    pub model: Option<String>,
    /// First 16 hex chars of the KV cache key.
    pub key: Option<String>,
    /// The backend index the request ran on (`None` = no backend work —
    /// e.g. a prefilter rejection).
    pub backend: Option<usize>,
    /// The slot id the request ran on (`None` = no slot was acquired for
    /// the request — it never reached a backend, or it joined a
    /// coalesced group as a follower).
    pub slot: Option<usize>,
    pub stream: bool,
    /// A KV cache restore was attempted and succeeded.
    pub restored: bool,
    /// `lpcache-restore-call` for this request: `ok` (the backend's
    /// `action=restore` call loaded the KV), `skipped` (no call — the slot
    /// was already running the requested KV), `rejected`, `failed`;
    /// missing = no restore was attempted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restore_call: Option<String>,
    /// `lpcache-restore-candidate` for this request: first 16 hex chars of
    /// the key the LCP scan picked as the best restore candidate (differs
    /// from `key` when the closest cached prefix belongs to another key);
    /// missing = no candidate.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restore_candidate: Option<String>,
    /// `lpcache-lcp-ratio` for this request (0..=1, present exactly when
    /// `restore_candidate` is) — the *selection* ratio
    /// (`lcp / min(len(request blocks), len(candidate blocks))`); `1.0`
    /// for any prefix extension. The table's `restore` column shows
    /// `save_sim` instead (the rule's metric) — this stays in the payload
    /// for reference.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lcp_ratio: Option<f64>,
    /// `lpcache-save-sim` for this request: the save-skip-rule similarity
    /// (0..=1) of the best restore candidate — the shared block prefix's
    /// share of the REQUEST's own blocks (`lcp / len(request blocks)`),
    /// the metric `SKIP_SAVE_SIMILARITY_TH` compares against (the
    /// `save` / `save-skip` badge is the decision made from it; present
    /// exactly when `restore_candidate` is). `1.0` only when the
    /// candidate covers the whole request; a prefix *extension* scores
    /// below `1.0` (unlike `lcp_ratio`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub save_sim: Option<f64>,
    /// `lpcache-restore-ms` for this request: the total duration in ms of
    /// the backend's `action=restore` API call (present only when that
    /// call was actually made — absent for `skipped` restores and when no
    /// restore was attempted).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restore_ms: Option<f64>,
    /// `lpcache-save-ms` for this request: the total duration in ms of the
    /// backend's `action=save` API calls (present when a KV cache save
    /// completed — a big request on a `kv_cache`-enabled backend — even
    /// if the backend rejected the save with a 500; absent when no save
    /// was attempted or every save attempt errored).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub save_ms: Option<f64>,
    /// `lpcache-pd-mode` for this request: how a big request was served —
    /// `pd` (prefill and decode on separate slots), `sticky` (served in
    /// place by a `role=both`/kv slot), or `fallback` (PD was requested but
    /// fell back to the fused path). Missing for small requests and when PD
    /// is disabled.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pd_mode: Option<String>,
    /// `lpcache-prefill-slot` for this request: the slot that ran the PD
    /// prefill task (missing when the request was not served by PD
    /// disaggregation — for a fused or `sticky` request the prefill ran on
    /// the decode slot, `slot`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prefill_slot: Option<usize>,
    /// `lpcache-kv-transfer-ms` for this request: the duration in ms of the
    /// PD prefill's KV save — the handoff of the prefill's KV cache that the
    /// decode slot restores. Missing when the request was not served by PD.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kv_transfer_ms: Option<f64>,
    /// `lpcache-is-big` for this request (`true` = cache-eligible, more
    /// than `BIG_THRESHOLD_WORDS` words). The page derives the `save-skip`
    /// badge from this: a big request whose restore succeeded (cold `ok`
    /// or warm `skipped`) but whose row carries no `save_ms` was never
    /// saved to the KV cache — its save was suppressed by the skip rules
    /// (self-restore / similarity threshold) or every save attempt
    /// errored.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_big: Option<bool>,
    /// The prefilter served the request from its result cache.
    pub cache_hit: bool,
    /// The request joined a coalesced group as a follower.
    pub coalesced: bool,
    /// Short pipeline outcome for failed requests (`slot_timeout`, ...).
    pub reason: Option<String>,
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub cached_tokens: Option<u64>,
    pub ttft_ms: Option<f64>,
    pub gen_tps: Option<f64>,
    /// Per-request CPU time in ms (the proxy process's delta).
    pub cpu_ms: Option<f64>,
    /// Per-request disk bytes read (the proxy process's delta).
    pub disk_read_bytes: Option<u64>,
    /// Per-request disk bytes written (the proxy process's delta).
    pub disk_write_bytes: Option<u64>,
    /// The proxy process's resident memory (bytes) when the request
    /// completed (a gauge, not a delta).
    pub ram_bytes: Option<u64>,
    /// The process's peak resident memory (bytes, since process start)
    /// when the request completed.
    pub peak_ram_bytes: Option<u64>,
}

/// Lifetime aggregate counters.
#[derive(Debug, Default, Clone)]
pub struct Counters {
    pub total: u64,
    pub ok: u64,
    pub client_errors: u64,
    pub server_errors: u64,
    pub cache_hits: u64,
    pub restored: u64,
    pub big_requests: u64,
    pub streamed: u64,
    pub coalesced_followers: u64,
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub cached_tokens: u64,
    duration_sum: f64,
    duration_n: u64,
    ttft_sum: f64,
    ttft_n: u64,
    gen_tps_sum: f64,
    gen_tps_n: u64,
    prefill_tps_sum: f64,
    prefill_tps_n: u64,
    /// Sum of the per-request CPU time in ms (over the records that carry
    /// `cpu_ms` — the proxy samples every finished request).
    pub cpu_ms_sum: f64,
    /// Count of records carrying `cpu_ms` (the `avg_cpu_ms` denominator).
    pub cpu_ms_n: u64,
    /// Total disk bytes read by the proxy process (per-request deltas).
    pub disk_read_bytes: u64,
    /// Total disk bytes written by the proxy process (per-request deltas).
    pub disk_write_bytes: u64,
    /// Peak resident memory (bytes) of the proxy process over the records
    /// in the range — the max of the per-request RSS gauges (memory is a
    /// gauge, not a monotonic counter, so it is maxed, not summed).
    pub ram_max_bytes: u64,
    /// The process's peak resident memory (the high-water mark since
    /// process start, in bytes) as last seen in the range's records.
    pub peak_ram_max_bytes: u64,
}

impl Counters {
    /// Fold one finished record into the counters.
    fn add(&mut self, record: &RequestLogRecord) {
        self.total += 1;
        let status = record.status.unwrap_or(0);
        match status {
            200..=399 => self.ok += 1,
            400..=499 => self.client_errors += 1,
            _ => self.server_errors += 1,
        }
        if record.cache_hit == Some(true) {
            self.cache_hits += 1;
        }
        if record.restored == Some(true) {
            self.restored += 1;
        }
        if record.is_big == Some(true) {
            self.big_requests += 1;
        }
        if record.stream == Some(true) {
            self.streamed += 1;
        }
        if record.coalesced == Some("follower") {
            self.coalesced_followers += 1;
        }
        self.prompt_tokens += record.prompt_tokens.unwrap_or(0);
        self.completion_tokens += record.completion_tokens.unwrap_or(0);
        self.cached_tokens += record.cached_tokens.unwrap_or(0);
        if let Some(d) = record.duration_secs {
            self.duration_sum += d;
            self.duration_n += 1;
        }
        if let Some(t) = record.ttft_ms {
            self.ttft_sum += t;
            self.ttft_n += 1;
        }
        if let Some(t) = record.gen_tps {
            self.gen_tps_sum += t;
            self.gen_tps_n += 1;
        }
        if let Some(t) = record.prefill_tps {
            self.prefill_tps_sum += t;
            self.prefill_tps_n += 1;
        }
        if let Some(c) = record.cpu_ms {
            self.cpu_ms_sum += c;
            self.cpu_ms_n += 1;
        }
        self.disk_read_bytes += record.disk_read_bytes.unwrap_or(0);
        self.disk_write_bytes += record.disk_write_bytes.unwrap_or(0);
        if let Some(v) = record.ram_bytes {
            self.ram_max_bytes = self.ram_max_bytes.max(v);
        }
        if let Some(v) = record.peak_ram_bytes {
            self.peak_ram_max_bytes = self.peak_ram_max_bytes.max(v);
        }
    }

    /// Merge another counter set into `self` (sums the counters, maxes
    /// the memory gauges) — the union of two disjoint record sets.
    fn merge(&mut self, other: &Counters) {
        self.total += other.total;
        self.ok += other.ok;
        self.client_errors += other.client_errors;
        self.server_errors += other.server_errors;
        self.cache_hits += other.cache_hits;
        self.restored += other.restored;
        self.big_requests += other.big_requests;
        self.streamed += other.streamed;
        self.coalesced_followers += other.coalesced_followers;
        self.prompt_tokens += other.prompt_tokens;
        self.completion_tokens += other.completion_tokens;
        self.cached_tokens += other.cached_tokens;
        self.duration_sum += other.duration_sum;
        self.duration_n += other.duration_n;
        self.ttft_sum += other.ttft_sum;
        self.ttft_n += other.ttft_n;
        self.gen_tps_sum += other.gen_tps_sum;
        self.gen_tps_n += other.gen_tps_n;
        self.prefill_tps_sum += other.prefill_tps_sum;
        self.prefill_tps_n += other.prefill_tps_n;
        self.cpu_ms_sum += other.cpu_ms_sum;
        self.cpu_ms_n += other.cpu_ms_n;
        self.disk_read_bytes += other.disk_read_bytes;
        self.disk_write_bytes += other.disk_write_bytes;
        self.ram_max_bytes = self.ram_max_bytes.max(other.ram_max_bytes);
        self.peak_ram_max_bytes = self.peak_ram_max_bytes.max(other.peak_ram_max_bytes);
    }

    /// Add the counters held by one bucket to `self`.
    fn add_bucket(&mut self, b: &Bucket) {
        self.merge(&b.c)
    }

    /// The sum of the counters held by the given buckets (the counters
    /// of the range they cover).
    pub fn sum<'a>(buckets: impl Iterator<Item = &'a Bucket>) -> Counters {
        let mut c = Counters::default();
        for b in buckets {
            c.add_bucket(b);
        }
        c
    }

    /// The sum of one backend's sub-counters over the given buckets
    /// (the backend-filtered counters of the range they cover; a bucket
    /// without traffic on that backend contributes nothing).
    pub fn sum_for<'a>(buckets: impl Iterator<Item = &'a Bucket>, be: usize) -> Counters {
        let mut c = Counters::default();
        for b in buckets {
            if let Some(x) = b.by_be.get(be) {
                c.merge(x);
            }
        }
        c
    }

    /// The sum of the cached-result sub-counters over the given buckets
    /// (the `?backend=cached` counters of the range they cover).
    pub fn sum_cached<'a>(buckets: impl Iterator<Item = &'a Bucket>) -> Counters {
        let mut c = Counters::default();
        for b in buckets {
            c.merge(&b.cached);
        }
        c
    }

    /// The sum of the coalesced-follower sub-counters over the given
    /// buckets (the `?backend=coalesced` counters of the range they
    /// cover).
    pub fn sum_coalesced<'a>(buckets: impl Iterator<Item = &'a Bucket>) -> Counters {
        let mut c = Counters::default();
        for b in buckets {
            c.merge(&b.coalesced);
        }
        c
    }

    /// The sum of the coalesced-group sub-counters over the given
    /// buckets (the `?backend=coalesced_groups` counters of the range
    /// they cover).
    pub fn sum_coalesced_groups<'a>(buckets: impl Iterator<Item = &'a Bucket>) -> Counters {
        let mut c = Counters::default();
        for b in buckets {
            c.merge(&b.coalesced_groups);
        }
        c
    }

    fn avg(n: u64, sum: f64) -> Option<f64> {
        if n == 0 { None } else { Some(sum / n as f64) }
    }
}

/// The JSON shape of a counter set (shared by the lifetime `counters`
/// and the range-scoped `range.counters` of the stats payload).
fn counters_json(c: &Counters) -> Value {
    let total = c.total;
    json!({
        "total": total,
        "ok": c.ok,
        "client_errors": c.client_errors,
        "server_errors": c.server_errors,
        "success_rate": if total == 0 { None } else { Some(c.ok as f64 / total as f64) },
        "cache_hits": c.cache_hits,
        "cache_hit_rate": if total == 0 { None } else { Some(c.cache_hits as f64 / total as f64) },
        "restored": c.restored,
        "big_requests": c.big_requests,
        "streamed": c.streamed,
        "coalesced_followers": c.coalesced_followers,
        "tokens": {
            "prompt": c.prompt_tokens,
            "completion": c.completion_tokens,
            "cached": c.cached_tokens,
        },
        "resources": {
            "cpu_ms": c.cpu_ms_sum,
            "avg_cpu_ms": Counters::avg(c.cpu_ms_n, c.cpu_ms_sum),
            "disk_read_bytes": c.disk_read_bytes,
            "disk_write_bytes": c.disk_write_bytes,
            "ram_max_bytes": c.ram_max_bytes,
            "peak_ram_bytes": c.peak_ram_max_bytes,
        },
        "avg_duration_secs": Counters::avg(c.duration_n, c.duration_sum),
        "avg_ttft_ms": Counters::avg(c.ttft_n, c.ttft_sum),
        "avg_gen_tps": Counters::avg(c.gen_tps_n, c.gen_tps_sum),
        "avg_prefill_tps": Counters::avg(c.prefill_tps_n, c.prefill_tps_sum),
    })
}

/// The slim chart point of one counter set (the fields the page's bar
/// charts need; the full counters travel only in `counters` / `range`).
/// With `pct` (the scope's sub-histograms of the bucket — every scope
/// has some, `None` only for a backend index with no traffic in the
/// bucket) the point also carries the per-request `p50`/`p95` of each
/// metric (`cpu_ms_p50`, `cpu_ms_p95`, `disk_read_p50`,
/// `disk_read_p95`, `disk_write_p50`, `disk_write_p95`, `ram_p50`,
/// `ram_p95`, `completion_tokens_p50`, `completion_tokens_p95`,
/// `cached_tokens_p50`, `cached_tokens_p95` — `null` per metric without
/// data in the bucket) that the page overlays on the resource and token
/// charts.
fn counters_point(t: u64, c: &Counters, pct: Option<&PctSet>) -> Value {
    let mut v = json!({
        "t": t,
        "reqs": c.total,
        "completions": c.completion_tokens,
        "cached_tokens": c.cached_tokens,
        "cpu_ms": c.cpu_ms_sum,
        "disk_read_bytes": c.disk_read_bytes,
        "disk_write_bytes": c.disk_write_bytes,
        "ram_bytes": c.ram_max_bytes,
    });
    if let Some(p) = pct {
        for (k, q) in p.point_fields() {
            v[k] = match q {
                Some(v) => Value::from(v),
                None => Value::Null,
            };
        }
    }
    v
}

/// The window/range-wide percentile object for a [`PctSet`]: the twelve
/// `*_p50`/`*_p95` fields (`null` per metric without data in the
/// window) that the page draws as full-width lines on the resource and
/// token charts.
fn pct_overall_json(set: &PctSet) -> Value {
    let mut v = serde_json::Map::new();
    for (k, q) in set.point_fields() {
        v.insert(
            k.to_string(),
            match q {
                Some(v) => Value::from(v),
                None => Value::Null,
            },
        );
    }
    Value::Object(v)
}

/// The window/range-wide percentile object for the *drawn* per-bucket
/// aggregate values: the p50/p95 of the series points' own bar values
/// (the summed tokens, CPU ms and disk bytes — the per-bucket peak for
/// RAM), so the page's second full-width line pair reads against the
/// bar heights. Same field names as [`pct_overall_json`] (`null` per
/// metric missing from every point; a zero-valued point still counts,
/// unlike the per-request zero bin). Computed over the points as drawn
/// (coarsened for wide ranges, so a merged bar is one sample); `None`
/// for an empty series.
fn point_agg_percentiles(points: &[Value]) -> Option<Value> {
    if points.is_empty() {
        return None;
    }
    // (bar field, output prefix) — the six charts' bar values.
    let metrics = [
        ("cpu_ms", "cpu_ms"),
        ("disk_read_bytes", "disk_read"),
        ("disk_write_bytes", "disk_write"),
        ("ram_bytes", "ram"),
        ("completions", "completion_tokens"),
        ("cached_tokens", "cached_tokens"),
    ];
    let mut v = serde_json::Map::new();
    for (field, prefix) in metrics {
        let vals: Vec<f64> = points
            .iter()
            .filter_map(|p| p.get(field).and_then(Value::as_f64))
            .collect();
        let (p50, p95) = if vals.is_empty() {
            (Value::Null, Value::Null)
        } else {
            let mut sorted = vals;
            sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            // nearest rank, like [`Pct::quantile`]
            let rank = |p: f64| {
                ((p / 100.0) * sorted.len() as f64)
                    .ceil()
                    .clamp(1.0, sorted.len() as f64) as usize
            };
            (
                Value::from(sorted[rank(50.0) - 1]),
                Value::from(sorted[rank(95.0) - 1]),
            )
        };
        v.insert(format!("{prefix}_p50"), p50);
        v.insert(format!("{prefix}_p95"), p95);
    }
    Some(Value::Object(v))
}

/// The scope's percentiles of a whole window/range — the merge of the
/// scope's sub-histograms of the buckets (`None` when the scope never
/// had data in any of them, e.g. a backend index that never served a
/// request in the window).
fn scope_pct_overall<'a>(
    buckets: impl Iterator<Item = &'a Bucket>,
    scope: BackendScope,
) -> Option<PctSet> {
    let sets: Vec<&'a PctSet> = buckets.filter_map(|b| bucket_pct(b, scope)).collect();
    (!sets.is_empty()).then(|| PctSet::merge_all(sets.into_iter()))
}

/// The counter set of one bucket for the selected backend scope
/// (`All` = the bucket total; a backend with no traffic in the bucket
/// has none; `Cached` = the bucket's cached-result sub-counters;
/// `Coalesced` = its coalesced-follower sub-counters;
/// `CoalescedGroups` = its coalesced-group sub-counters).
fn bucket_counters(b: &Bucket, scope: BackendScope) -> Option<&Counters> {
    match scope {
        BackendScope::All => Some(&b.c),
        BackendScope::Backend(i) => b.by_be.get(i),
        BackendScope::Cached => Some(&b.cached),
        BackendScope::Coalesced => Some(&b.coalesced),
        BackendScope::CoalescedGroups => Some(&b.coalesced_groups),
    }
}

/// The percentile histograms of one bucket for the selected backend
/// scope (`All` = the bucket total; a backend with no traffic in the
/// bucket has none; `Cached` = the bucket's cached-result
/// sub-histograms; `Coalesced` = its coalesced-follower sub-histograms;
/// `CoalescedGroups` = its coalesced-group sub-histograms).
fn bucket_pct(b: &Bucket, scope: BackendScope) -> Option<&PctSet> {
    match scope {
        BackendScope::All => Some(&b.pct),
        BackendScope::Backend(i) => b.pct_by_be.get(i),
        BackendScope::Cached => Some(&b.pct_cached),
        BackendScope::Coalesced => Some(&b.pct_coalesced),
        BackendScope::CoalescedGroups => Some(&b.pct_coalesced_groups),
    }
}

/// The plugin's mutable state (counters, time series, recent ring).
#[derive(Debug, Default)]
pub struct Inner {
    /// Lifetime counters (all backends).
    pub counters: Counters,
    /// Lifetime counters per backend index (parallel to `counters`):
    /// the backend-filtered lifetime view. A record with no backend
    /// index counts only into `counters`.
    pub by_be: Vec<Counters>,
    /// Lifetime cached-result counters (parallel to `counters`): the
    /// `?backend=cached` lifetime view (the records served from the
    /// result cache — they never touch a backend, so they never count
    /// into `by_be`).
    pub cached: Counters,
    /// Lifetime coalesced-follower counters (parallel to `counters`):
    /// the `?backend=coalesced` lifetime view (the records that joined
    /// an in-flight group — they never touch a backend, so they never
    /// count into `by_be`).
    pub coalesced: Counters,
    /// Lifetime coalesced-group counters (parallel to `counters`): the
    /// `?backend=coalesced_groups` lifetime view (the leaders and
    /// followers of the groups; the leaders also count into their
    /// backend's counters — the scopes are views, not a partition).
    pub coalesced_groups: Counters,
    /// Time-series buckets, oldest first, covering the trailing window.
    pub buckets: Vec<Bucket>,
    /// The `max_recent` most recent finished requests (all scopes),
    /// oldest first.
    pub recent: Vec<RecentRow>,
    /// The `max_recent` most recent result-cache hits, oldest first
    /// (the `?backend=cached` recent view — the hits carry no backend
    /// index, so they live in their own ring).
    pub recent_cached: Vec<RecentRow>,
    /// The `max_recent` most recent coalesced followers, oldest first
    /// (the `?backend=coalesced` recent view — the followers carry no
    /// backend index, so they live in their own ring).
    pub recent_coalesced: Vec<RecentRow>,
    /// The `max_recent` most recent requests of coalesced groups (the
    /// leaders and the followers), oldest first (the
    /// `?backend=coalesced_groups` recent view).
    pub recent_coalesced_groups: Vec<RecentRow>,
    /// The `max_recent` most recent requests per backend index
    /// (parallel to `by_be`, oldest first): the `?backend=<i>` recent
    /// view. Each scope keeps its own ring, so a filter's rows are not
    /// evicted by traffic on other backends.
    pub recent_by_be: Vec<Vec<RecentRow>>,
    /// Lifetime per-key KV restore tally: each distinct restored request
    /// key → how many times it was served via a successful KV restore
    /// (and how many of those were warm — the picked slot already ran the
    /// KV, so the restore API call was skipped), the total duration of
    /// the restore API calls for the key, when it was first seen (created),
    /// the backend/slot that served the most recent restore, and its time.
    /// Backs the "KV Cache" tab (sorted by the highest restored count).
    /// Bounded to [`MAX_KV_KEYS`] distinct keys — on overflow the
    /// lowest-count key is dropped, so the top-restored keys survive. Not
    /// scoped by `?since`/`?backend` (the KV cache is a live state, like
    /// the meta files).
    pub restore_counts: HashMap<String, KvEntry>,
}

impl Inner {
    /// Fold one finished request finished at `now` (unix seconds) into
    /// the state: counters, the lifetime time series (advancing the
    /// current bucket, bounded by [`MAX_BUCKETS`] — oldest first) and
    /// the recent-requests ring (bounded by `max_recent`).
    fn add_event(
        &mut self,
        now: u64,
        record: &RequestLogRecord,
        bucket_secs: u64,
        max_recent: usize,
    ) {
        self.counters.add(record);
        // The per-key KV tally (the "KV Cache" tab): a restored request
        // bumps its key's restore count (a successful skipped call — the
        // slot already ran the KV — also bumps the key's warm count, and
        // the request's restore API call duration is added to the key's
        // total); a request that completed a KV cache save adds its save
        // API call duration to the key's save total. Both can happen on
        // the same request, and a key enters the tally on its first
        // restore or save.
        if (record.restored == Some(true) || record.save_ms.is_some())
            && let Some(key) = record.key.as_deref().filter(|k| !k.is_empty())
        {
            self.touch_kv(
                key.to_string(),
                record.key_full.clone(),
                now,
                record.backend,
                record.slot,
                record.restored == Some(true),
                record.restore_call,
                record.restore_ms,
                record.save_ms,
            );
        }
        if let Some(be) = record.backend {
            if be >= self.by_be.len() {
                self.by_be.resize(be + 1, Counters::default());
            }
            self.by_be[be].add(record);
        }
        if record.cache_hit == Some(true) {
            self.cached.add(record);
        }
        if record.coalesced == Some("follower") {
            self.coalesced.add(record);
        }
        if record.coalesced.is_some() {
            self.coalesced_groups.add(record);
        }
        let t = (now / bucket_secs) * bucket_secs;
        match self.buckets.last_mut() {
            Some(b) if b.t == t => b.add(record),
            _ => {
                let mut b = Bucket::new(t);
                b.add(record);
                self.buckets.push(b);
            }
        }
        // Bound the lifetime series (it backs the "all time" filter):
        // past the cap the oldest buckets are dropped, while the
        // lifetime `counters` keep counting regardless.
        while self.buckets.len() > MAX_BUCKETS {
            self.buckets.remove(0);
        }
        if max_recent > 0 {
            let row = RecentRow {
                ts: now as f64,
                status: record.status.unwrap_or(0),
                duration_secs: record.duration_secs.unwrap_or(0.0),
                model: record.model.clone(),
                key: record.key.clone(),
                backend: record.backend,
                slot: record.slot,
                stream: record.stream.unwrap_or(false),
                restored: record.restored == Some(true),
                restore_call: record.restore_call.map(|s| s.to_string()),
                restore_candidate: record.restore_candidate.clone(),
                lcp_ratio: record.lcp_ratio,
                save_sim: record.save_sim,
                restore_ms: record.restore_ms,
                save_ms: record.save_ms,
                pd_mode: record.pd_mode.map(|s| s.to_string()),
                prefill_slot: record.prefill_slot,
                kv_transfer_ms: record.kv_transfer_ms,
                is_big: record.is_big,
                cache_hit: record.cache_hit == Some(true),
                coalesced: record.coalesced == Some("follower"),
                reason: record.reason.clone(),
                prompt_tokens: record.prompt_tokens,
                completion_tokens: record.completion_tokens,
                cached_tokens: record.cached_tokens,
                ttft_ms: record.ttft_ms,
                gen_tps: record.gen_tps,
                cpu_ms: record.cpu_ms,
                disk_read_bytes: record.disk_read_bytes,
                disk_write_bytes: record.disk_write_bytes,
                ram_bytes: record.ram_bytes,
                peak_ram_bytes: record.peak_ram_bytes,
            };
            // Every scope keeps its own recent ring, so selecting a
            // filter keeps showing that scope's rows even when they
            // have rotated out of the all-backends ring.
            push_recent(&mut self.recent, row.clone(), max_recent);
            if record.cache_hit == Some(true) {
                push_recent(&mut self.recent_cached, row.clone(), max_recent);
            }
            if record.coalesced == Some("follower") {
                push_recent(&mut self.recent_coalesced, row.clone(), max_recent);
            }
            if record.coalesced.is_some() {
                push_recent(&mut self.recent_coalesced_groups, row.clone(), max_recent);
            }
            if let Some(be) = record.backend {
                if be >= self.recent_by_be.len() {
                    self.recent_by_be.resize(be + 1, Vec::new());
                }
                push_recent(&mut self.recent_by_be[be], row, max_recent);
            }
        }
    }

    /// Record one KV cache activity event for `key` at `now` (unix
    /// seconds), served by `backend`/`slot`, keeping the map bounded to
    /// [`MAX_KV_KEYS`] distinct keys: a restored request (`restored`)
    /// bumps the key's restore count, the key's restore-API-call duration
    /// total grows by `restore_ms` (0 when no call was made) and its
    /// save-API-call duration total grows by `save_ms` (0 when no save
    /// completed); its last-activity fields are updated (its first-seen
    /// "created" time is kept); a new key records `now` as its creation
    /// time (a save-only key starts with a restore count of 0) and, when
    /// the cap is reached, first evicts the lowest-count key (so the
    /// most-restored keys survive). `key_full` is the key's full 64-hex
    /// form (the map key is the 16-char log form) and is remembered on the
    /// entry for the KV Cache tab's pin control (a later event upgrades an
    /// entry that first appeared without one).
    #[allow(clippy::too_many_arguments)]
    fn touch_kv(
        &mut self,
        key: String,
        key_full: Option<String>,
        now: u64,
        backend: Option<usize>,
        slot: Option<usize>,
        restored: bool,
        restore_call: Option<&'static str>,
        restore_ms: Option<f64>,
        save_ms: Option<f64>,
    ) {
        let restore_ms = restore_ms.unwrap_or(0.0);
        let save_ms = save_ms.unwrap_or(0.0);
        // A successful restore that skipped the backend call (the slot was
        // already running the KV) is a "warm" restore.
        let warm = (restored && restore_call == Some("skipped")) as u64;
        match self.restore_counts.get_mut(&key) {
            Some(e) => {
                if restored {
                    e.count += 1;
                }
                e.warm += warm;
                e.last_ts = now;
                e.backend = backend;
                e.slot = slot;
                e.restore_ms_total += restore_ms;
                e.save_ms_total += save_ms;
                // A later event upgrades an entry that first appeared
                // without the full key form.
                if e.key_full.is_none() {
                    e.key_full = key_full;
                }
            }
            None => {
                if self.restore_counts.len() >= MAX_KV_KEYS
                    && let Some(min_key) = self
                        .restore_counts
                        .iter()
                        .min_by_key(|(_, e)| e.count)
                        .map(|(k, _)| k.clone())
                {
                    self.restore_counts.remove(&min_key);
                }
                self.restore_counts.insert(
                    key,
                    KvEntry {
                        count: restored as u64,
                        warm,
                        restore_ms_total: restore_ms,
                        save_ms_total: save_ms,
                        created_ts: now,
                        last_ts: now,
                        backend,
                        slot,
                        key_full,
                    },
                );
            }
        }
    }
}

/// Push a row onto a scope's recent ring, trimming the oldest row once
/// the ring exceeds `max_recent`.
fn push_recent(ring: &mut Vec<RecentRow>, row: RecentRow, max_recent: usize) {
    ring.push(row);
    while ring.len() > max_recent {
        ring.remove(0);
    }
}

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
        page_html()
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
// `__REFRESH_MS__` / `__STATS_PATH__` are substituted at render time.
// ---------------------------------------------------------------------------

const PAGE_HEAD: &str = r##"<!doctype html>
<html>
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>lpcache dashboard</title>
<link rel="icon" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 16 16'%3E%3Crect width='16' height='16' rx='3' fill='%230d1117'/%3E%3Crect x='1' y='1' width='14' height='14' rx='2.5' fill='none' stroke='%2358a6ff' stroke-width='1.5'/%3E%3Ctext x='8' y='12' font-family='monospace' font-size='10' font-weight='bold' text-anchor='middle' fill='%2358a6ff'%3E%CE%BB%3C/text%3E%3C/svg%3E">
<style>
:root { --bg:#0d1117; --panel:#161b22; --border:#30363d; --text:#e6edf3; --dim:#8b949e; --accent:#58a6ff; --ok:#3fb950; --warn:#d29922; --err:#f85149; }
* { box-sizing: border-box; }
body { margin:0; background:var(--bg); color:var(--text); font:14px/1.45 -apple-system, "Segoe UI", Roboto, Helvetica, Arial, sans-serif; }
header { display:flex; justify-content:space-between; align-items:baseline; padding:14px 22px; border-bottom:1px solid var(--border); background:var(--panel); position:sticky; top:0; }
h1 { font-size:17px; margin:0; }
h1 .sub { color:var(--dim); font-weight:400; font-size:13px; }
#meta { display:flex; gap:14px; color:var(--dim); font-size:12px; align-items:center; }
#live { color:var(--ok); }
#live.down { color:var(--err); }
main { padding:16px 22px 30px; display:flex; flex-direction:column; gap:14px; max-width:1280px; margin:0 auto; }
.cards { display:grid; grid-template-columns:repeat(auto-fit, minmax(150px,1fr)); gap:10px; }
.card { background:var(--panel); border:1px solid var(--border); border-radius:8px; padding:10px 12px; }
.card .lbl { color:var(--dim); font-size:11px; text-transform:uppercase; letter-spacing:.05em; }
.card .v { font-size:20px; font-weight:600; margin-top:2px; }
.card .s { color:var(--dim); font-size:11px; margin-top:2px; min-height:14px; }
.panel { background:var(--panel); border:1px solid var(--border); border-radius:8px; padding:12px 14px; }
/* The chart panels (throughput + resources) carry a thicker, lighter
   border so their bounds read clearly against the page background. */
.chartpanel { border:2px solid #586069; }
.panel h2 { font-size:13px; margin:0 0 10px; color:var(--dim); text-transform:uppercase; letter-spacing:.05em; }
table { width:100%; border-collapse:collapse; font-size:12.5px; }
/* the recent table is wide (15 nowrap columns — incl. the key and the
   restore ratio/candidate): keep it at its natural width and scroll it
   inside the panel instead of overflowing the panel's edge. */
#recent { overflow-x:auto; }
#recent table { min-width:max-content; }
/* The KV Cache tab's table: monospace keys, right-aligned tabular counts,
   and a one-line summary above the table. */
#kv-cache { overflow-x:auto; }
#kv-cache .key { font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace; }
#kv-cache td.num { text-align:right; font-variant-numeric:tabular-nums; }
.kvsum { color:var(--dim); font-size:12px; margin-bottom:8px; }
th { text-align:left; color:var(--dim); font-weight:600; padding:4px 8px; border-bottom:1px solid var(--border); white-space:nowrap; }
td { padding:4px 8px; border-bottom:1px solid #21262d; white-space:nowrap; }
tr:last-child td { border-bottom:none; }
.badge { display:inline-block; padding:1px 7px; border-radius:10px; font-size:11px; font-weight:600; }
.b-ok { background:rgba(63,185,80,.15); color:var(--ok); }
.b-warn { background:rgba(210,153,34,.15); color:var(--warn); }
.b-err { background:rgba(248,81,73,.15); color:var(--err); }
.b-dim { background:rgba(139,148,158,.15); color:var(--dim); }
.b-acc { background:rgba(88,166,255,.15); color:var(--accent); }
/* Backends tab: the per-backend Drain / Resume control button (POSTs to
   the proxy's own /_control operator endpoint; see `beAction`). */
.bebtn { font:inherit; font-size:11px; font-weight:600; padding:2px 10px; border-radius:10px; cursor:pointer; border:1px solid var(--border); background:transparent; }
.bebtn.drain { color:var(--warn); }
.bebtn.drain:hover { background:rgba(210,153,34,.15); border-color:var(--warn); }
.bebtn.resume { color:var(--accent); }
.bebtn.resume:hover { background:rgba(88,166,255,.15); border-color:var(--accent); }
/* KV Cache tab: the per-row Pin / Unpin control button (POSTs the key's
   full 64-hex form to the proxy's own /_control operator endpoint; see
   `kvPin`). */
.pinbtn { font:inherit; font-size:11px; font-weight:600; padding:2px 10px; border-radius:10px; cursor:pointer; border:1px solid var(--border); background:transparent; color:var(--accent); }
.pinbtn:hover { background:rgba(88,166,255,.15); border-color:var(--accent); }
.pinbtn.unpin { color:var(--warn); }
.pinbtn.unpin:hover { background:rgba(210,153,34,.15); border-color:var(--warn); }
.pinbtn:disabled { opacity:.45; cursor:not-allowed; }
.pinbtn:disabled:hover { background:transparent; border-color:var(--border); }
.slotgroups { display:flex; flex-direction:column; gap:10px; }
.slotgroup { display:flex; align-items:center; gap:10px; }
.slotlabel { flex:none; max-width:340px; font-size:11px; color:var(--dim); overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.slotgroup .slots { display:flex; flex-wrap:wrap; gap:6px; }
.slot { width:42px; height:42px; border-radius:6px; border:1px solid var(--border); background:#21262d; display:flex; align-items:center; justify-content:center; font-size:11px; color:var(--dim); cursor:default; }
.slot.busy { background:rgba(210,153,34,.3); border-color:var(--warn); color:var(--text); }
.slot.down { background:rgba(248,81,73,.25); border-color:var(--err); color:var(--text); }
.chartwrap { margin-bottom:8px; }
.chartwrap .cap { display:flex; justify-content:space-between; color:var(--dim); font-size:11px; margin-bottom:4px; }
canvas { width:100%; height:148px; display:block; }
.bartip { position:fixed; z-index:50; pointer-events:none; display:none; background:#1c2128; border:1px solid var(--border); border-radius:6px; padding:6px 10px; font-size:12px; box-shadow:0 6px 16px rgba(0,0,0,.45); min-width:104px; }
.bartip .tt-h { display:flex; justify-content:space-between; gap:14px; color:var(--dim); font-size:10.5px; margin-bottom:3px; white-space:nowrap; }
.bartip .tt-v { font-size:16px; font-weight:600; }
.bartip .tt-x { font-size:12px; font-weight:600; margin-top:2px; }
footer { color:var(--dim); font-size:11px; text-align:center; padding:0 0 18px; }
.empty { color:var(--dim); padding:8px 0; }
.filters { display:flex; align-items:center; gap:10px; flex-wrap:wrap; background:var(--panel); border:1px solid var(--border); border-radius:8px; padding:8px 12px; }
.flbl { color:var(--dim); font-size:11px; text-transform:uppercase; letter-spacing:.05em; }
.fsel { background:var(--bg); border:1px solid var(--border); color:var(--text); border-radius:6px; padding:4px 10px; font-size:13px; cursor:pointer; }
.fsel:hover, .fsel:focus { border-color:var(--accent); outline:none; }
#custom-wrap { display:flex; align-items:center; gap:6px; }
#custom-secs { width:90px; background:var(--bg); border:1px solid var(--border); color:var(--text); border-radius:6px; padding:3px 8px; font-size:12px; }
.seg { display:inline-flex; border:1px solid var(--border); border-radius:6px; overflow:hidden; }
.seg button { background:var(--bg); border:0; color:var(--dim); padding:4px 10px; font-size:12px; cursor:pointer; }
.seg button + button { border-left:1px solid var(--border); }
.seg button:hover { color:var(--text); }
.seg button.on { background:rgba(88,166,255,.15); color:var(--accent); }
#custom-apply { background:#21262d; border:1px solid var(--border); color:var(--text); border-radius:6px; padding:3px 10px; font-size:12px; cursor:pointer; }
#custom-apply:hover { border-color:var(--accent); }
/* Tabbed panel: a single tab bar above a stack of panes; only the
   active pane is shown (the [hidden] attribute hides the rest). */
.tabs { display:flex; flex-direction:column; }
.tabbar { display:flex; gap:2px; border-bottom:1px solid var(--border); margin-bottom:14px; }
.tabbtn { background:transparent; border:0; color:var(--dim); font-size:13px; font-weight:600; padding:8px 14px; cursor:pointer; border-bottom:2px solid transparent; margin-bottom:-1px; }
.tabbtn:hover { color:var(--text); }
.tabbtn.on { color:var(--text); border-bottom-color:var(--accent); }
.tabpane { display:flex; flex-direction:column; gap:14px; }
.tabpane[hidden] { display:none; }
/* The General tab stacks the throughput panel above the resources
   panel (a single column). */
.generow { display:flex; flex-direction:column; gap:14px; }
/* The throughput panel's three charts sit in one row of three equal
   columns (requests / completion tokens / cached tokens); the resources
   panel's four charts sit in one row of four equal columns (cpu / peak
   ram / disk read / disk write). Narrow screens collapse to a single
   column so the charts keep their width. */
.chartrow, .resgrid { display:grid; gap:10px; }
.chartrow { grid-template-columns:repeat(3,1fr); }
.resgrid { grid-template-columns:repeat(4,1fr); }
.chartrow .chartwrap, .resgrid .chartwrap { margin-bottom:0; }
.chartrow .cap, .resgrid .cap { flex-wrap:wrap; gap:2px 8px; }
/* a vertical bar between the chart cells in each row (dropped when the
   rows collapse to a single column on narrow screens) */
.chartrow .chartwrap + .chartwrap, .resgrid .chartwrap + .chartwrap { border-left:1px solid #3d444d; padding-left:10px; }
@media (max-width: 900px) { .chartrow, .resgrid { grid-template-columns:1fr; } .chartrow .chartwrap + .chartwrap, .resgrid .chartwrap + .chartwrap { border-left:0; padding-left:0; } }
</style>
</head>
<body>
"##;
const PAGE_BODY: &str = r##"
<header>
  <h1><svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1024 796" width="8%" height="auto"><style>.B{fill:#f9f8fa}.C{fill:#f9f9fa}.D{fill:#f9f9f9}.E{fill:#f7faf7}.F{fill:#f5f5f5}.G{fill:#f7f7f7}.H{fill:#f8f8f8}.I{fill:#f6f6f6}</style><path d="M452 0v14l4 2v7l-4 1v14l4 1v17l1 7c0 3-2 9-7 8q-5-2-7-8c-6 1-7-1-11-6 7-6 3-12 5-20l3-6V21l5-5c2-6-3-10 3-16H0v118l4 1v-19h3c6 21 1 49 1 71l-4-1v-8l-4 1v20l4 1v136q1 3 4 5v41l4 2v30l-4 2v27q-5-1-8-5v85l4 1v38l4 2v14c-5 5-5 5-8 5v229h23v-17l-2-1v-23c0-3 1-9 5-8q4 2 6 7l-1 5v18l-3 5c-1 3 1 10 2 13h2v1h51l2-5-1-15v-71l1-2 4-1c-2 6 2 10 2 16v43c0 3 2 3 3 8v27h50v-11l1-6v-20q3-6 8-3l2 4v36h10q-2-16-1-33h7v-5l2 4v-14l3-4v-2l-1-14 5-1 1 20h3v23l-4 2-1-1-3 1v24h42l1-11v-40c-5-6-3-4-10-6 1-10-2-6-5-12v-7q-2-3-6-5-5-4-12-4 0-5-4-7-2 4-6 3v-3l-3-1-3 3-3-4 2-1c-4-7-8-3-15-7l-8-8-4 4c-6-4-1-5-3-10l-2-2c-3-5-3-8-8-12q-4 2-5 6l-3-3 2-3v-23l-5-5c1-5 1-5-2-9 2-2 2-19 1-22l-1-6v-20l-3-10-1-2q-2-7 0-15v-8h3v-46c0-5-1-4-3-7l-1-6 1-6-1-6 2-17v-8l-2-6v-20h-5l-1-17-2-11 1-7-3-8 1-4-1-5v-32l1-7-1-5 1-8-1-2q3-4 2-8v-6l2-8v-6l1-2q-4-7-1-16l1 10 2 6v17l1 6-1 4 1 11v45l3 19v27q5-3 5-7l-1-10v-13l-1-19q2-3-1-5c3-4 4-17 0-21l2-2-1-12 1-1 4 4-1 14 1 11-1 10 1 4v10l1 8-1 9 1 5v26c6 4 3 5 5 12l-5 2q3 3 2 8l3 2 3-7 4 1-2 6 1 1 3-9 4-9-2-2c-1-4 5-12 4-15q-2-1-2-3l1-14-1-5v-7l-3-14c0-6 5-17-5-17v-10l4-3 2-2v-10c1-3 5-3 4-8 0-2-4-3-4-6v-1l3-4v-6l1-17 3 2v26l-1 6 1 4v7l1 4-2 5v9l4 2-1 7h-2l-1 3 3 3 3-7-1 4 4 1 6-18 1-5 3-4 1-5 4-7v-1h-2l6-13h-2l-1-2-3-4c0-3 0-3-5-9l-4 2v-5c4 0 3-3 7-3 1-2 4-8 6-9h4c-2-6 1-6 5-10l2 2 2-2-2-3 3-1c3-3 1-20 1-25l4 4c2 5-3 7 3 12l1-1 2 2 4-2 3 2 4-3-2-4c4-3 3-3 3-8q4-1 3-5v-9l-1-4 1-4-2-4 1-6v-18l1-10-1-10-3-3v-6l-2-6 1-7v-47l4-6v17l4 7v11q3 3 4 7l-1 18v10l2 8v13l-2 2 1 7 4 3-2 1q3 4 7 4l3 2c3-3 5 1 7 3 3-3 2-1 4-2l3-3-3-1 4-2-6-5c4-4 2-6 4-9l3-5v-48l-1-8 5-5v33l1 12v33l4 6q6-3 13-3v-2l-4-1 2-1v-23l2-3 1 12 2 5q-2 4 1 7l9 1 3 4 13-5q3-2 1-5-1-11 1-23l1-5v-5l3-10c-7-6-4-5-1-11l1-6 5-7-2-3v-17l3-5v-9l2-9c7 8 8-3 11 14q6-1 9-6l2 4-3 1c0 5-6 3-3 10l19-19q18-18 42-28-3 0-3-4l13-3 8-3v-6h6l4 5 6 3 4 7-5-1q4 3 5 8l-2 1c6 9 9 31 8 42l-1 10v10l10-9c0-3 34-30 39-34v-1l-4-1 3-1-2-3 2-6 2-2v-9c2 6 3 6 3 13q4-1 7 2l7-5 5-2 4-3 6-2 5-3 5-1 4-2c7-2 16 4 21 7l2-1-2-4 2-2 2 1 1 5 3 5v3l1 2v2l-2 2-1-3v2l1 13-2 22-8 30c3 1 14 4 16 6h3l1-2 7-1 3 4 4-3q-3 0-4-4h11l1 3q5-1 9-6l3 3-1 4 4 1q0 8-4 14-2 11-12 17v2l7 2 1-1-2-3 2-4 7 1c3-1 5-9 7-10h2c-3 8 6 9 8 16v37l-1 7q-1 12 2 24l7 2-1 4c12 0 10-12 10-20 4 0 8 4 11 3l5-6 3 3c2 5-2 32 1 35l-2 2 4 3-1 4c16 13 16 13 19 19l4 8 3-2-4-10q4 3 5 7l2-7q3 7 1 16l4 1v17l-3 4-1 10-2 4 3 7-3 1 16 5 1-3c8 0 13-7 13 6l9 4-1 5 4 4 9 9q5 6 7 14h1l3 1 2-4c-3-3-1-4-3-7l-3-6h5l-1-5-3-1-1-29h3c3-8-2-12-3-19v-20h4v-5q5 0 8 5v18l1 5-1 9 1 9v22l2 9v24l-1 2-1 1 1 3q4 0 4-3l2 4-6 3q7 6-1 9l1 2q9-4 20-1h10q2 3 0 6l3 1h1l5 1v1h2l1-2-2-1 6-1q2-5-3-8-3 4-8 1l-1 2-2-2 3-2c-3-9-1-24-1-34l-3-1-1-14 1-6-3-11q-2-2-2-5v-11q4-3 4-7v-39q-2-6 1-11l2 2q3-5 2-12l4 1-1 3v11l-4-1v47q4 0 4 5 2 10 1 22l3 10c0 4-1 12 1 15l3 3c1 3 0 10-1 13 2 7-1 14 1 21 2 6 5 0 4 13l4 7-3 2v4l-1 7 1 4 5 4 2-1q6-4 4-12 5 2 8-3 2 7 8 9l-1 5h-1l2 3-1 4v13l1 15v5q0 4-4 7 6 1 6 7l3 1v3h5l1 2 8 2c1 0 1 7 5 9v2l4 2 5-8-1-8v-45l3 3c2 6 0 23 0 29l1 8q3 1 4 7l1 24 4 1-1 3-5-1-1 4h3l1-2 4 2-2 3 4 1 5-1 1-5-1-10c11 9 8-3 15-3q1 7-2 13l4 8q3 4 8 7l1 1v3h-3l4 4-2 2 2 2c4 0 6-3 10 1q6-2 7-8 0-3-2-4l1-6v-39q6 4 8 10v28q-3 3-4 8v36l1 6v17l2 1c1 1 2 9 1 10l-3 2v17l-3-2-7 9-2-2-9 13-3-3-1 3h-3l-5 6v6l-4 5v8l-4-3-2 2q-6-8-12 0l-7-9c-6 6-9 5-17 5l1-4-4-1-1 5-4-3 2-2-2-1-9 6-11 8-1 1-10 7-15 10-14 10-16 11 1 3q-3 2-5 0v2h-10q-2 4 1 6l-2 4c0 4 3 8-1 10q-4 1-6-1c-7 6-4 18-4 26h37v-19l-1-6c-1-5-1-18 1-23l4 1q-3 6 1 10l2 2v22l1 7-1 6h15v-12l-3-9v-9l1-5-1-6v-14l8 3v25l2 3-1 4v20h114v-14l4 1c1-3 0-16 2-18l5-2 6 5q0 4-4 4c0 6 2 19-1 24h13v-17l1-6-1-4 1-6-1-8 1-10v-8l3-3v-17q3-2 5-7h3q1-4-2-7l2-1v-64l-3-4v-10h-2v-13l2-9-2-7 1-18v-1l-3-2v-6l-1-1c-1-3 4-12 5-15l3 3-2-5 3-3q5 2 7 6c1 2 0 21-1 22l-2 1-2 4 2 2-1 4 1 7-2 6 1 6-1 4 3 3c-8 8 7 20-1 28 2 6 3 3 3 11l4 1v22l-4 1v52l-4 1v13l-4 7v12l-3 15 2 8-2 13h63v-18l-3-3c-2-3-1-3-5-5q0-4-2-7-5 4-2 9l-4-1v-15l-4-1v-28l1-7-1-4q3 0 4-4l-4-1c0-6-3-20 7-16l1-3 3 3q2-5-2-7l3-2 1-22c-10-3-4 5-5 8l-3 5c-1 4 2 7-2 10h-6l-1-12-1 11q1-7-2-12h-1v-22h-4v-10l-1-8 1-6q-4 0-5-4l2-1c-1-3-2-19-1-22l4-4v-41l4-2v-22l-4-1 1-15h3q1-10-1-20h-3v-16h8v37l-1 7 5 4q-1 9 1 18h3v-31l4 1 1 7 3 3v16l-3 2-2 11-3-1-1 5-3 1v6l-4 2v14l-4 2v22l4 2v-1l4 3v9l3 4 2 11c-1 4-2 4-1 9q8-3 9-12l3-1v-10l-4-2v-14l3-1c2-1 1-17 1-19 7-2 4-7 0-11l4-6 4 1V91l-4-2c-2-4-1-39-1-46q1 4 5 4V0zm452 28V4c8 0 3 6 4 8l4 5v11q2 2 3 8v44l-2 6-1 9-3-1c-2-2-2-12-2-15h-1l-1 2-3-3-2 2-4-2v6l-4-1V32l5-1zm-104 8c2-7-1-17 1-21l4-4 2 9v11l2 9-1 7v26q0 2-2 3l-1 5-1 18-4 5v20c-6-5-1-9-3-15l-2-2h-1l-1 3 2 1 1 18q-7-5-9-14h-2V99l1-4-1-5 2-5v-8l2-11V54l2-5 1-17 3-1zm148 153 4-5c1-3-3-5-4-7s2-6 1-8l-2-2 1-15 2-2c8 9 3 12 5 19l3 4 1 13 5 9v6l3 9v9l1 6-1 6v9l-2 8v27l2 7v8l2 21 2 1-1 10 1 7-1 6 1 5-1 5 1 5v14l2 5v20h-3v-11l-2-1-2 1c2 6-1 4-2 8-1 9 2 19-1 28-3-3-3-3-3-8l-3 2-5-13c0-4 3-3 4-5v-9l3-17 1-4-1-5 3-5q2-7 1-14l-2-1v-22l-2-4v-13l-2-1v-11l-2-10v-24l2-8-1-14v-23l-1-13h-3v16l-4-3zm25 180q1-21-1-41v-18c-1-3-2-11-1-13l5-2 1 19v4l2 2v9l2 7-2 19v11l-1-10-4 1v12zM96 605q2-10 1-21l-2-10 2-4c-2-3-3-10-2-13l2-2c4 2 3 9 3 13l3 10v9l1 5-1 6 2 9-1 10-2 18-1 2v5l-1 4q1 8-2 15l-1 1c-2 4 2 20-1 23q-3-10-1-21l1-5-1-7 2-11-1-14 1-7v-14h-1c-2 2-1 9-1 12l-2 10v24l-1 7q2 12-1 22-2 6-8 8 1-13-2-25c4-4 2-11 2-16l2-1v-23l2-1v-17l-1-6 1-4-2-2v-13l-3-22-2-2 1-7-1 1-2-8-2-1v-10l2-1-2-3c-2-6 0-23 2-29l3-6 3-3c1-3-1-14-1-18l3-1 5 6-1 13 1 6v10l-3 11v25l3 6v6l1 4v5l1 11v4l2 4zM196 58l-4-1V10q0-3 3-5 3 0 4 2l1 8v35l-4 1zM875 6q5 4 5 9l3 1 1 10-1 10v29c0 6 4 13-2 17h-5l-4-5c-1-4 1-16 1-21l-1-29-4-9v-7zM540 55q-4 0-7 2-4-6-6-13v-6l-3-3v-5c-1-3-5-2-4-10q0-2 3-5l6 4 2-4q5 4 8 9l1 9c1 6 4 16-2 20zm417-15-2 3V28q-2-4-2-9l3-3 1-1q4 2 7 6v8l3 15v18h2v10l-5 4-5-6 1-4v-2l-1-10-2-6zm0 50q-2-13-1-27c-3 9 0 20-1 29l-2 6c-1 3 1 4-2 7l-2-11 2-9V59l-2-7V28l2-3q3 6 2 14l2 7v8h2zm-225 48-2 2q-4-6-3-13l-3-1v-17l-1-12V76l1-5-1-4 1-6-2-5 3-7-1-3 7-8c2 6 2 32 1 40l-1 14 1 8v10l1 7v14l2 1c2 3 1 25 1 30l-4-1zM476 56q5 3 3 8-4-3-3-8m-213 70 1-9V90l4 5c2 5 0 22 0 28q-3-1-5 3m349 13-4-3v-1l1-9v-17l2-2c3 8 1 23 1 32m80-12-3 1-1 11-3 7v17l2 2c-5 5 0 10-2 15l-2 2v5q2 20 2 41l-3 5q-7 3-10-4v-29l-1-7 2-4c3-5 1-10 2-13l1-1-2-15 3-24 4-4 5-10q4 1 6 5m312 50-4-4v-8c0-6 2-22 0-27l-4-5 3-4 5 3zm-204-39 3 1c2 3-1 9 3 13q-3 3-2 8l-4-1zm-189 3 1 13c-10 0-1-9-1-13m100 13 1 12 3 3q3 11 1 20l-1 5 1 7v21l4 2c0 4 2 16 0 19l-5 4q-3-2-3-6v-61l-4-2v-22zm-101 4-1 7-4 1q-1-4 1-8l2 2zM84 189c4 3 6 1 7 6 2 8-2 6-3 12v13l1 7v13l2 5v9l2 10v39l-2 16v16l-1 6v12l-1 4 1 4-1 4 2 5v13c-9-3-4-6-6-12l-5-7 1-7-1-8 1-10v-17l2-7 1-16 1-6-1-6v-19l1-6-4-19v-10l-2-12v-14l2-4v-12l3-1zm913 118c0 7 2 10 3 17v32l1 3v8l-2 1-1 7h-6v-15l3-2c2-3 1-14 1-17 0-4 0-3-2-6l-2-7v-8l-4-19v-11l-1-7v-24l1-7v-16h3q2-13 1-26l4 4c3 6-4 15 3 20q-3 2-3 5v52l-1 20zm-249-54-2-2-2 2q-2-2-5-2v-31c10-2 2-5 6-9l7 6v18l-4 1zm204-24q0-8-3-14l2-2q2 8 1 16m-32 75v-33l2-13c0-6-1-3-2-6v-35l1-2 3 1 1 12 2 6v21l1 8-1 7h3v15l-1 6v11l-5 4-1-4zm-11 32-2 2 2-41v-7l2-7v-12h2v-19c0-6-4-33-1-36 3 4 4 5 3 11v3l3 4v1l-2 10 2 6-1 7 2 13c0 1-4 3-4 8l1 19-1 16v54l-2 5 2 2q-4 4-3 9l3-2-4 8q-3-3-3-8l1-4-2-6v-19h2zm43 6c-3-11 0-26-1-37l-2-9v-63l1-3 2 1c2 3 1 39 1 45l-1 9zm-184-91q5 1 6 4l2 2v11h-3v9l-1 6v17l-1 6 1 7v58l2 4q3 8 3 16-1 5-6 7l-7-10v-15l-1-6v-14l-2-5v-20l-1-10 4-4v-11l4-1v-39l4-1q0-3-4-4zm-84 44c-6-12-4-27-4-40l4 4c2 3 0 31 0 36m249 26-2-12 1-5 1-9-1-29 1-3 4 2 2 25v23l-1 6q2 5-1 9l-4-2-2-7zm8-47 5 7q2 6 1 14l2 7v24l-2 8v33l-2 6-1 9h-2c-2-1-3-7-4-9l1-6-1-5 1-4-1-5 1-6v-19l2-1v-40c0-3-2-11 0-13m-233 32 1 22 2 8v19h-2l-1-11 1-4-1-7zm223 76 1-6-3-2v-39q5-2 6-6l2 2-1 5 1 6-1 28v7zm0 4q2 7-2 12l-1-10h3zm48 113 1-4 2 4q3 7 2 13-4-3-9 0-2-6-2-13l-2 3-3-12h3l1-5-2-3q-2-14-1-27l5 3 2-2c7 7 4 24 3 33zM49 655c-1-6-4-6-5-9l1-4v-19c0-4 3-6 1-10l-1-1 2-2q-4-12-1-26c0-2-2-9 1-10s7 5 9 7l-2 3 1 4v9l1 9-1 5v11l-2 6v26zm895 68-4-5v-35l-4-1c0-13 3-9 4-17l-1-16v-35l-2-6 4-9 3 1v25l1 6-1 12v25h3l1 12v40h-3zm-60 22 2-2q4 8 2 15c-1 3-8 7-11 5l-3-4 3-3v-1q-2-14-1-28v-10l-3-4 6-3v-5l2 2c-2 7 1 4 3 8l-1 5 1 5zM796 95l1-2V82l3-8-1-11-2 1c0 4-3 29-2 30zm220 595v9l4-1v-6z" class="H"/><path d="M452 0h-4c-6 6-1 10-3 16l-5 5v10l-3 6c-2 8 2 14-5 20 4 5 5 7 11 6q2 6 7 8c5 1 7-5 7-8l-1-7V39l-4-1V24l4-1v-7l-4-2z" class="D"/><path d="M907 79c0 3 0 13 2 15l3 1 1-9 2-6V36l-3-8V17l-4-5c-1-2 4-8-4-8v24l1 12v14l2 1c0 5 2 22 0 24" class="E"/><path d="M196 58v-7l4-1V15l-1-8q-1-2-4-2-3 2-3 5v47z" class="B"/><path d="m875 6-7 5v7l4 9 1 29c0 5-2 17-1 21l4 5h5c6-4 2-11 2-17V36l1-10-1-10-3-1q0-5-5-9" class="C"/><path fill="#f8faf7" d="m795 107 2 2c2 6-3 10 3 15q-1-10 1-20l3-5 1-18 1-5q2-1 2-3V47l1-7-2-9V20l-2-9-4 4c-2 4 1 14-1 21v16l-1 11 1 11-3 8v11l-1 2zm5 31v21l4 1q-1-5 2-8c-4-4-1-10-3-13z"/><path d="m540 55-2-2c6-4 3-14 2-20l-1-9q-3-5-8-9l-2 4-6-4q-3 3-3 5c-1 8 3 7 4 10v5l3 3v6q1 7 6 13 3-2 7-2" class="D"/><path d="M957 40v8l2 6 1 10v2l-1 4 5 6 5-4V62h-2V44l-3-15v-8q-3-4-7-6l-1 1-3 3 2 9v15z" class="C"/><path fill="#f8faf7" d="M957 90V54h-2v-8l-2-7q1-8-2-14l-2 3v24l2 7v26l-2 9 2 11c3-3 1-4 2-7l2-6c1-9-2-20 1-29q-1 14 1 27"/><path d="M907 79c2-2 0-19 0-24l-2-1V40l-1-12-7 3-5 1v51l4 1v-6l4 2 2-2 3 3 1-2z" class="D"/><path d="m799 63 1-11V36l-5-5-3 1-1 17-2 5v12l-2 11v8l-2 5 1 5-1 4v16h2q2 9 9 14l-1-18-2-1 1-3h1l1-12-1-1c-1-1 2-26 2-30zm-67 75v23l4 1c0-5 1-27-1-30l-2-1v-14l-1-6v-11l-1-8 1-14c1-8 1-34-1-40l-7 8 1 3-3 7 2 5-1 6 1 4-1 5v21l1 12v17l3 1q-1 7 3 13z" class="B"/><path fill="#f9f9fb" d="M1024 91V47q-4 0-5-4c0 7-1 42 1 46z"/><path fill="#f0f0f0" d="M407 60q7 2 13 6l2 4 2-1q-1-5-5-8l5 1-4-7-6-3-4-5h-6v6l-8 3-13 3q0 4 3 4l10-3z"/><path fill="#f2f2f2" d="M476 56q-1 5 3 8 2-5-3-8m2 33 11-8q-3-3-7-2c0-7-1-7-3-13v9l-2 2-2 6 2 3-3 1 4 1z"/><path fill="#181918" d="m406 78-2-2 4-1-3-6q2-2 5-2l-1-4h-3l1-3h-11l-10 3q-24 10-42 28l-19 19-5 8 4 2q1-3 4-5c2-2 0-5 6-5q2 3 0 5l2 2-4 4 4 2 16-18c8-8 35-28 47-29z"/><path fill="#171616" d="m422 70-2-4q-6-5-13-6l-1 3h3l1 4q-3 0-5 2l3 6-4 1 2 2 3 7 3 18q2 13 1 28h-1l-1 12v5q-3 23-13 44l-5 10h2l16-14 5-4 2-8 4-7v-3l2-4v-6q3-4 7-5l9-3 9-4 6-1 5-2 9-2 2-1c-3-4-4-2-7-4l-6-3-3 1-1 1q0-3-4-5l-1 5h-3l2-4-3-1q-2 6-8 6 0-4 4-6l-2-5-10 9v-10l1-10c1-11-2-33-8-42m-6 23c2 10 1 14 0 23v16l-2-3q-1-11 1-22zm59 41q-2-5-8-4l-1 2 5 1v2z"/><path fill="#f1f2ef" d="M552 82v-2l1 3 2-2v-2l-1-2v-3l-3-5-1-5-2-1-2 2 2 4-2 1q4 5 6 12"/><path fill="#181715" d="M552 82q-2-7-6-12c-5-3-14-9-21-7l-4 2-5 1-5 3-6 2-4 3-5 2-7 5-11 8c-5 4-39 31-39 34l2 5q-4 2-4 6 6 0 8-6l3 1-2 4h3l1-5q4 2 4 5l1-1c0-4 46-38 51-41s16-9 21-9q3 0 5 2 3 3 2 8v19h-1q1 6-2 10l-2 11-1 7c-3 8-14 2-19 2l-8 6 5 1q1 4 5 4v1l4 1 9 2 6 1 5 2 8 2-2-3 4-1 1 3 4-1v-3l6 1v-3l3-1c-2-2-13-5-16-6l8-30 2-22z"/><path fill="#f2f2f2" d="m409 85-3-7-7-2c-12 1-39 21-47 29l-16 18-5 8q7-1 10-9l1 6h4l-3 6 1 3 2-1 9-12q13-16 32-24l-4-1 3-2-3-1c10-5 6-11 20-8l1-3 2 2zm-81 51v2l3 1 1-6-3 2z"/><path fill="#ca7618" d="M532 84q-2-2-5-2c-5 0-16 6-21 9s-51 37-51 41l3-1c13-4 28-4 41-9l10-4 1 5-5 17 4 1c5 0 16 6 19-2l1-7 2-11 1-17z"/><path fill="#c77318" d="M534 92q1-5-2-8v20l-1 17q3-4 2-10-1-9 1-19"/><path d="m412 103-3-18-3 2-2-2-1 3c-14-3-10 3-20 8l3 1-3 2 4 1 3 24q2 11 1 24h-1q1 11-2 20l-2 5-1 7-2 5-1 5-3 7 2 3q4-2 4-5l2 2 1-1c0 8 2 5 4 7l1 3 3-1-1-3h-2l5-10q10-20 13-44v-5l1-12zm-92 15 5-8c-3-7 3-5 3-10l3-1-2-4q-3 5-9 6c-3-17-4-6-11-14l-2 9v9l-3 5v17l2 3-5 7-1 6c-3 6-6 5 1 11 3-3 5-12 7-17l3-5q3-8 9-14" class="F"/><path fill="#f5f6f5" d="M263 126q2-4 5-3c0-6 2-23 0-28l-4-5v27zm16 83 3-2-3-4-9-1q-3-3-1-7l-2-5-1-12-2 3v23l-2 1 4 1v2q-7 0-13 3l-4-6v-33l-1-12v-33l-5 5 1 8v48l-3 5c-2 3 0 5-4 9l6 5-4 2 3 1-3 3c-2 1-1-1-4 2-1-2-4-6-7-3l-3-2-1 3h-6c11 7 33 4 45 1l10-3z"/><path fill="#c2731f" d="M533 111h1V92q-2 10-1 19"/><path fill="#161619" d="m416 93-1 14q-2 11-1 22l2 3v-16c1-9 2-13 0-23"/><path fill="#f9f9fb" d="m0 163 4-1v8l4 1c0-22 5-50-1-71H4v19l-4-1z"/><path fill="#151515" d="m390 124-3-24q-19 8-32 24l-9 12-5 10-1 5-3 9 1 1 1-1c2 11-1 23 2 33q-3 1-3 4h-1c1 10 14 23 24 23q-1-16 3-32h2l4 4 7 7 2-2 3-7 1-5 2-5 1-7 2-5q3-9 2-20z"/><path fill="#f6f6f7" d="M225 210q-4 0-7-4l2-1-4-3-1-7 2-2v-13l-2-8v-10l1-18q-1-4-4-7v-11l-4-7v-17l-4 6v47l-1 7 2 6v6l3 3 1 10-1 10v18l-1 6 2 4-1 4 1 4v9q1 4-3 5c0 5 1 5-3 8l2 4 13-9 2-2 5-2 4-3 10-5q-13-4-20-15l-4-9 3-1h6z"/><path fill="#919292" d="M412 131h1q1-15-1-28z"/><path d="M612 139c0-9 2-23-1-32l-2 2v17l-1 9v1zm-1 2c0 4-9 13 1 13zm-1 17-2 2-2-2q-2 4-1 8l4-1zm6 45v-17c-2-7-11-8-8-16h-2c-2 1-4 9-7 10l-7-1-2 4 2 3-1 1 12 1q-3 16-18 23l-8 3q3 5 8 7l7 7 12 10 4-3v-1l1-15c1-5 2-4 3-6v-8z" class="F"/><path fill="#181717" d="m336 123-4-2 4-4-2-2q2-2 0-5c-6 0-4 3-6 5q-3 2-4 5l-4-2q-6 6-9 14l-3 5c-2 5-4 14-7 17l-3 10v5l-1 5q-2 11-1 23 2 3-1 5 7 6 7 16c1 5 10 21 15 21h8q6-2 3-7l-2-1-1-5-4-6c-14-20-9-54 2-75l5-9 1-1 2-4z"/><path fill="#834408" d="m510 123-1-5-10 4h11z"/><g class="I"><path d="m346 136-2 1-1-3 3-6h-4l-1-6q-3 8-10 9l-2 4 3-2-1 6-3-1v-2l-5 9c-11 21-16 55-2 75l4 6 18 13c-8 1-16 4-25 1q-13 12-20 29l1 4h3l2-7 4-1 3 4q-4 3-6 8l3 1 7-3 12-6q-2 6-7 11l-9 26q-1 13 1 25l7 1v2h3l3-1q3-3 8-3h19v1h7q3-2 2-5-5 0-9-4v1l-13 2c-2-1-7-6-7-8v-35l5-7h6q3 1 5 5c2 4 0 23 0 28v7l3 3q2-2 1-4c2-14-5-29 7-40l5 5q3-5 9-4v-22q2-4 6-5c5 5 8 7 10 14l3 3v25l5-4c2 2 8 9 11 10 2 1 4-2 7 0l10 5 3 4-1 14h2l-1-4 6-5c1-5 3-6 0-11l11-2-1-1 4-2h-14l-6-3q-12-3-17-13l-3-4-1-5-2-4-1-16c-5 0-15 1-19-4l-2-6c5-3 5-3 15-3h1q9-2 18-1v1h1q29 1 55 10l6 1 19 8q4 1 7 4c2 3 2 13 2 17l-4 4 3 3-3 2q2 3 6 1v2c3-3 1-5 3-9l5-7v-1l-1-5 1-4-1-3c-1-7-2-16 6-19l6 1 1 2 3 3 1 4 3 3 1 2 3 1v19l1 8v27l2 1c3-10-2-32 1-39l4-4q5-2 8 4c3 8 0 37 1 48 0 4 5 3 3 13q0 4-4 5-2-2-5-2c-2-5 2-6 0-10h-5c3 8-5 8-6 13 0 2 7 12 9 14 18 18 32 26 59 26l11-2q5-4 8-9c4-5 7-18 7-25l-15-1-4-1h-5l-4-2-6-1-4-3q-19-11-21-34 2-6 8-7l2 2c7 2 22-5 28 1q15 2 13-12l-4-3-6-2-26-14-8-3-10-5 7-5 7-7c-5-12-37-34-50-38q5 16 2 31-12-11-25-20c-4-4-27-17-32-19 0 7 5 13 5 21l-9-5-8-4-7-3-4-3-5-1-10-5-14-6-18-6-16 14 1 3-3 1-1-3c-2-2-4 1-4-7l-1 1-2-2q0 3-4 5l-2-3-2 2-7-7-4-4h-2q-4 16-3 32c-10 0-23-13-24-23h-1l-2-22 1-6q0-5 2-9l3-9 1-5z"/><path d="M540 318q3 2 5 0l-2-4-7 2z"/></g><path fill="#181510" d="M510 123v-1h-11c-13 5-28 5-41 9l6 3c3 2 4 0 7 4l-2 1h6l19-3-5 8 7 3q0-3 2-5l3 5 8-6-4-1zm-35 11-4 1v-2l-5-1 1-2q6-1 8 4"/><path d="M692 127q-2-4-6-5l-5 10-4 4-3 24 2 15-1 1c-1 3 1 8-2 13l-2 4 1 7v29q3 7 10 4l3-5-2-41v-5l2-2c2-5-3-10 2-15l-2-2v-17l3-7 1-11z" class="C"/><path fill="#757575" d="M390 148h1q1-13-1-24z"/><path fill="#faf9f9" d="M1004 177v-45l-5-3-3 4 4 5c2 5 0 21 0 27v8z"/><path fill="#aa530a" d="m489 144 5-8-19 3c-2 5-17 19-17 21l8 3 6 4 3 1 12 8 3 2 2 2c1 4-4 7-6 9l10 5 8 5 5 3h1l-3-14-4-12q12-4 23-1h5l12 4h12c9-1 9-3 17-6v-1q4 0 4-4l-16-2-7-1-10-4-8-2-5-2-6-1-9-2h-35c0-4 6-8 9-10"/><path fill="#8b3d07" d="M475 139h-6l-9 2-5 2-6 1-9 4-2 11-4 6 1 2 1-2h3l5-2 14-3c0-2 15-16 17-21"/><path fill="#17130f" d="m501 147-3-5q-2 2-2 5l-7-3c-3 2-9 6-9 10v-1h8q10-2 20-1v1h3v-1q-4 0-5-4z"/><path fill="#f1f1ef" d="m600 152-4-1 1-4-3-3q-4 5-9 6l-1-3h-11q1 4 4 4l-4 3-3-4-7 1-1 2 13 3h13c2-2 9-3 12-4"/><path fill="#813407" d="m435 167-1-2 4-6 2-11-9 3q-4 1-7 5v6l-2 4v3l-4 7-2 8c4 0 17 4 20 6l13 5 21 8q0-7-5-12c-9 0-11-11-18-15l-10-5z"/><path d="M971 364v-14l-1-5 1-5-1-5 1-6-1-7 1-10-2-1-2-21v-8l-2-7v-27l2-8v-9l1-6-1-6v-9l-3-9v-6l-5-9-1-13-3-4c-2-7 3-10-5-19l-2 2-1 15 2 2c1 2-2 6-1 8s5 4 4 7l-4 5 4 3h3l1 13v23l1 14-2 8v24l2 10v11l2 1v13l2 4v22l2 1q1 7-1 14l-3 5 1 5-1 4-3 17v9c-1 2-4 1-4 5l5 13 3-2c0 5 0 5 3 8 3-9 0-19 1-28 1-4 4-2 2-8l2-1q3-7 3-13" class="B"/><path fill="#543011" d="M508 153v-1q-10-1-20 1z"/><path fill="#292325" d="M596 166q4-6 4-14c-3 1-10 2-12 4l4 1v3l4 1z"/><path fill="#9c5313" d="M508 153h-28v1h35l-4-1z"/><path fill="#161413" d="M562 153h-3l-3 1v3l-6-1v3l-4 1-1-3-4 1 2 3 10 4 7 1 16 2 1-2-1-7 8-2-9-1z"/><path fill="#f9faf9" d="m711 154-3 2v22l4 2v61q0 4 3 6l5-4c2-3 0-15 0-19l-4-2v-21l-1-7 1-5q2-9-1-20l-3-3z"/><path fill="#171818" d="M588 156h-13l9 1-8 2 1 7-1 2q0 4-4 4v1l-1 6 6-3 1 4h2v5l3-3 1 1q10-6 12-17v-5l-4-1v-3z"/><path fill="#1e1e20" d="M337 197h1q0-3 3-4c-3-10 0-22-2-33l-1 1-1-1q-2 4-2 9l-1 6 2 22z"/><path fill="#984508" d="M486 189c2-2 7-5 6-9l-2-2-3-2-12-8-3-1-6-4-8-3-14 3-5 2h-3l-1 2 2 4 10 5c7 4 9 15 18 15l-8-12c9 0 20 7 29 10"/><path fill="#171615" d="m584 183-1-1-3 3v-5h-2l-1-4-6 3 1-6c-8 3-8 5-17 6 2 6 17 15 23 17-8 5-24 4-33 1l-6-2-6-2-18-8 2 4 4 7 5 18-1 1-2-1-3 4-7-3 2 2-2 1v1q13 9 25 20 3-15-2-31c13 4 45 26 50 38l2 6 1-4 5-1v-2l3-1 3 3 2-2-5-9-3-1-4-4 2-3-7-7q-5-2-8-7l8-3q15-7 18-23l-12-1-7-2z"/><path fill="#823006" d="m517 189-2-4 18 8 6 2 6 2c9 3 25 4 33-1-6-2-21-11-23-17h-12l-12-4h-5q-11-3-23 1l4 12z"/><path fill="#191815" d="m509 202-5-3-8-5-10-5c-9-3-20-10-29-10l8 12q5 4 5 12l-21-8-2 1v2h-3l-1 2 10 5 5 1 4 3 7 3 8 4 9 5c0-8-5-14-5-21 5 2 28 15 32 19v-1l2-1-2-2 7 3 3-4z"/><path d="M4 320V184l-4-1v224l4-1v-82l-3-1z" class="C"/><path fill="#181614" d="M436 190c-3-2-16-6-20-6l-5 4 18 6z"/><path fill="#883d07" d="m517 189-10-1 3 14h-1l14 12 2 1 1-1-5-18z"/><path d="M84 189v1l-3 1v12l-2 4v14l2 12v10l4 19-1 6v19l1 6-1 6-1 16-2 7v17l-1 10 1 8-1 7 5 7c2 6-3 9 6 12v-13l-2-5 1-4-1-4 1-4v-12l1-6v-16l2-16v-39l-2-10v-9l-2-5v-13l-1-7v-13c1-6 5-4 3-12-1-5-3-3-7-6" class="B"/><path d="m952 192-4-3v16l4 3zm0 37q1-8-1-16l-2 2q3 6 3 14m0 113v-57l1-9c0-6 1-42-1-45l-2-1-1 3v63l2 9c1 11-2 26 1 37" class="E"/><path fill="#1d1c19" d="m449 195-13-5-7 4 14 6 1-2h3v-2z"/><path fill="#1a1916" d="M302 218q0-10-7-16l-13 5-3 2 3 2-1 1c6 1 14 0 11 9h-3v2z"/><path d="m654 284 1-4-4-3 2-2c-3-3 1-30-1-35l-3-3-5 6c-3 1-7-3-11-3 0 8 2 20-10 20l1-4-7-2q-3-12-2-24l1-7v-20l-4 2v8c-1 2-2 1-3 6l-1 15v1l-4 3q2 9 0 17l18 10 5 2 12 8 5 2 2 2z" class="I"/><path fill="#141312" d="M289 223v-2h3c3-9-5-8-11-9l1-1-3-2-6 2 6 1q-3 8-9 3l-2 2v11l8-1h1z"/><path fill="#f7faf8" d="m997 307-2 4 1-20v-52q0-3 3-5c-7-5 0-14-3-20l-4-4q1 13-1 26h-3v16l-1 7v24l1 7v11l4 19v8l2 7c2 3 2 2 2 6 0 3 1 14-1 17l-3 2v15h6l1-7 2-1v-8l-1-3v-32c-1-7-3-10-3-17"/><path fill="#191816" d="m276 227-8 1v-11l2-2q6 5 9-3l-6-1-10 3c-12 3-34 6-45-1l-3 1 4 9q7 11 20 15l-10 5-4 3-5 2-2 2-13 9-4 3-8 7-7 8-10 9q-2 5-7 9l-3 5 5 1 5-4 1-3 8-10h2l5-5c2-1 3 2 8-1l2 2q-2 3 0 5l14-14q11-10 24-16l14-6 4-2 6-1q5-3 12-3v-2q-9-3-17-10l8-2q5 1 9-2"/><path fill="#f8f9fa" d="M748 253v-17l4-1v-18l-7-6c-4 4 4 7-6 9v31q3 0 5 2l2-2z"/><path d="m920 304 3-2 1 4 5-4v-11l1-6v-15h-3l1-7-1-8v-21l-2-6-1-12-3-1-1 2v35c1 3 2 0 2 6l-2 13z" class="B"/><path d="M909 336v17h-2v19l2 6-1 4q0 5 3 8l4-8-3 2q-1-5 3-9l-2-2 2-5v-54l1-16-1-19c0-5 4-7 4-8l-2-13 1-7-2-6 2-10v-1l-3-4v-4q2-6-3-10c-3 3 1 30 1 36v19h-2v12l-2 7v7q-3 21-2 41z" class="E"/><path fill="#ca771a" d="M317 239c-5 0-14-16-15-21l-13 5-12 4c-1 3-3 12-1 14v2q-7 0-12 3l-6 1-4 2-14 6q-13 7-24 16l-14 14 1 3c8-5 32-5 42-5q-7 6-15 10l-16 11-14 14-2 3-4 4-3 5-8 11-8 16q6-2 10-6 15-9 31-13l-4 10c-2 7-10 39-5 44h1l3-9 3-4 2-6 3-4 1-5 7-10 2-5q13-19 30-34-4 14-2 27l11-8 4-3 3-2 5-5 9-8 10-12-2 20 2 18h2l11-5-3-10q-1-11 2-21l9-26-5-5-7 3v1l-3 2q-7 4-13 11l-1-4 7-19q7-17 20-29z"/><path fill="#201c20" d="M318 240c9 3 17 0 25-1l-18-13 1 5 2 1q3 5-3 7h-8z"/><path fill="#be7017" d="M277 227h-1q-4 3-9 2l-8 2q8 7 17 10c-2-2 0-11 1-14"/><path fill="#191818" d="m604 238-12-10-2 3 4 4 3 1 5 9-2 2-3-3-3 1v2l-5 1-1 4-2-6-7 7-7 5 10 5 8 3 26 14 6 2 4 3 9 5 3 1c5 2 17 12 20 16l2 6h2l1-8-3-2 2-4 4 2 2 6 4-2 1 1v-3c-3-6-3-6-19-19l-8-5-2-2-5-2-12-8-5-2-18-10q2-8 0-17"/><path fill="#8c8c89" d="M417 236v-1q-9-1-18 1z"/><path fill="#171717" d="M418 236v1q-10 1-20-1c-10 0-10 0-15 3l2 6c4 5 14 4 19 4l1 16 2 4 1 5 3 4q6 10 17 13l5 3h15q24-5 32-28c4 0 13 3 17 5l10 5c0-4 0-14-2-17q-3-3-7-4l-19-8-6-1q-26-9-55-10m32 21q7-4 12 0 6 6-1 11c-8 4-13-3-11-11"/><path fill="#110f0c" d="M399 236h-1q10 2 20 1v-1z"/><path d="m543 311-2-1v-27l-1-8v-19l-3-1-1-2-3-3-1-4-3-3-1-2-6-1c-8 3-7 12-6 19l1 3-1 4 1 5v1l-5 7c-2 4 0 6-3 9l-1 4v21l1 4-5 5 2 9h5c-2 6-3 1-7 7l3 2 3-5 4 1 7-4 12-5v-1h11v-3h4v-3l-8 1v-3l-4-2 7-2z" class="H"/><path fill="#f0f0f2" d="m176 286 10-9 7-8 8-7-3-2-4 2-2-2-1 1c-6-5-1-7-3-12l-4-4c0 5 2 22-1 25l-3 1 2 3-2 2q-4 4-6 10z"/><path d="M389 262c-2-7-5-9-10-14q-4 1-6 5v22q-6-1-9 4v18l-3 4c-1 2-2 20-1 21h1c4 3 6 0 10 2l5 5c2 1 9 5 12 4l2-2h5c3 2 1 3 6 5l-4 1 9 7v3l6 1 4-6-6-5v-10l-2-2v-8l-4-4c-2-4 3-7-6-10l-7 7 1 4-3 3-2 7c0-6 1-12-7-13l1-7q4-1 7-6v-23z" class="D"/><path d="M768 251v7q4 1 4 4l-4 1v39l-4 1v11l-4 4 1 10v20l2 5v14l1 6v15l7 10q5-2 6-7 0-8-3-16l-2-4v-58l-1-7 1-6v-17l1-6v-9h3v-11l-2-2q-1-3-6-4" class="B"/><path fill="#ebeaea" d="M450 257c-2 8 3 15 11 11q7-5 1-11-5-4-12 0"/><path fill="#f4f4f3" d="M684 295c0-5 2-33 0-36l-4-4c0 13-2 28 4 40m-2 64 3-1-3-7 2-4 1-10 3-4v-17l-4-1q2-9-1-16l-2 7q-1-4-5-7l4 10-3 2 2 18-3 6q-4 8 0 16l1 7z"/><path d="m434 310-6 5 1 4h-2l1-14-3-4-10-5c-3-2-5 1-7 0-3-1-9-8-11-10l-5 4v-25l-3-3-1 13v23q-3 5-7 6l-1 7c8 1 7 7 7 13l2-7 3-3-1-4 7-7c9 3 4 6 6 10l4 4v8l2 2v10l6 5-4 6-6-1v-3l-9-7 4-1c-5-2-3-3-6-5h-5l-2 2c-3 1-10-3-12-4l2 4h-7l10 3 8 3 7 4 6 3q15 9 24 25 10 5 20 5l-6-15q6 0 12 4 12 3 23 8l18 12-7-15-3-3-3 3-1-3h2c0-5-3-8-1-13v-16l-2-2 2-3-2-2c6-6-3-29 6-39l-6-5-11 11h-3c-3 1-12 10-15 12l-8-7c-1 2-5 7-7 7m3 44 2-1-3-4c-1-2-2-24-1-27l5-7c6 0 8 6 12 6v5h-3v12l4 5-1 5v6l-3 2-2-2-8 3z" class="G"/><path d="m933 321-2-2 2 7 4 2q3-4 1-9l1-6v-23l-2-25-4-2-1 3 1 29-1 9-1 5zm-2 61 5-5v-7l1-28-1-6 1-5-2-2q-1 4-6 6v39l3 2zm0 4v2h-3l1 10q4-5 2-12" class="E"/><path fill="#f7f3ed" d="m308 278-3-1q2-5 6-8l-3-4-4 1-2 7h-3l-1-4-7 19 1 4q6-7 13-11l3-2z"/><path d="M509 288v-2q-4 2-6-1l3-2-3-3 4-4-10-5c-4-2-13-5-17-5q-8 23-32 28l-4 2 1 1-11 2c3 5 1 6 0 11 2 0 6-5 7-7l8 7c3-2 12-11 15-12h3l11-11 6 5 8-2 5-4c4-1 9 4 11 6zm-12 78c-11-11-12 3-17-12-2 5 1 8 1 13h-2l1 3 3-3 3 3v-1h9l-1-2z" class="F"/><path d="M546 326h5c2 4-2 5 0 10q3 0 5 2 3-1 5-5c1-10-4-9-4-13-1-11 2-40-1-48q-2-6-8-4l-4 4c-3 7 2 29-1 39v3l2 4q-2 2-5 0v3l8-1v3h-4v3z" class="D"/><path fill="#cc853e" d="M320 280q5-5 7-11l-12 6z"/><path d="M112 417v-27l-3-19v-45l-1-11 1-4-1-6v-17l-2-6-1-10q-3 9 1 16l-1 2v6l-2 8v6q1 4-2 8l1 2-1 8 1 5-1 7v32l1 5-1 4 3 8-1 7 2 11 1 17h5z" class="B"/><path fill="#f3f2f4" d="M176 286h-2q2-6 6-10l-2-2c-4 4-7 4-5 10h-4c-2 1-5 7-6 9l4-1 2 3q5-4 7-9"/><path d="m364 279-5-5c-12 11-5 26-7 40q1 2-1 4l1 4q4 4 9 4 1 3-2 5l8 2h11l-2-4-5-5c-4-2-6 1-10-2h-1c-1-1 0-19 1-21l3-4z" class="H"/><path fill="#f9f8fb" d="M941 274c-2 2 0 10 0 13v40l-2 1v19l-1 6 1 5-1 4 1 5-1 6c1 2 2 8 4 9h2l1-9 2-6v-33l2-8v-24l-2-7q1-8-1-14z"/><path d="m352 322-1-4-3-3v-7c0-5 2-24 0-28q-2-4-5-5h-6l-5 7v35c0 2 5 7 7 8l13-2z" class="C"/><path d="M799 405c1-3 2-10 1-13l-3-3c-2-3-1-11-1-15l-3-10q1-12-1-22 0-5-4-5v-47l4 1v-11l1-3-4-1q1 7-2 12l-2-2q-3 6-1 11v39q0 4-4 7v11q0 3 2 5l3 11-1 6 1 14 3 1c0 10-2 25 1 34l-3 2 2 2 1-2q5 3 8-1c-1-3-2-15-1-18z" class="B"/><path fill="#161514" d="M202 285q-2-2 0-5l-2-2c-5 3-6 0-8 1l-5 5h-2l-8 10-1 3-5 4 14 2v3l-6 5-1 3-4 4-7 10-4 7-1 5-3 4-1 5-6 18-2 20 9-3 5-1q5-4 11-4c-5 7-13 14-16 22l3 1-2 9 2-4 1 3 3-4q3 0 5 2l8-2 10-12c0 6 2 43 5 46l8-9 7-6 6-7q0-5 3-7-4-4-3-9l-4-1-3 1-1-10c-5-5 3-37 5-44l4-10q-16 4-31 13-4 4-10 6l8-16 8-11 3-5 4-4 2-3a151 151 0 0 1 30-26q8-3 15-9c-10 0-34 0-42 5z"/><path fill="#d1812c" d="m660 313-2-6c-3-4-15-14-20-16l-3-1-9-5q2 14-13 12c-8 0-21-2-28 2q2 6 6 11c12 12 23 1 36 5l8 5c7 6 8 16 20 6q6-5 5-13"/><path d="M508 292c-2-2-7-7-11-6l-5 4-8 2c-9 10 0 33-6 39l2 2-2 3 2 2v16c5 15 6 1 17 12l-3 1 1 2 4 3 5-2-7-4q6 3 8-3c-10-9-2-9-2-14l-3-7v-27q2-4 5-5l-2-4 5-5z" class="D"/><path fill="#f5f5f4" d="M159 401c3-8 11-15 16-22q-6 1-11 4l-5 1-9 3 2-20-4-1 1-4-3 7-3-3 1-3h2l1-7-4-2v-9l2-5-1-4v-7l-1-4 1-6v-26l-3-2-1 17v6l-3 4v1l4 6c1 5-3 5-4 8v10l-2 2-4 3v10c10 0 5 11 5 17l3 14v7l1 5-1 14q0 2 2 3c1 3-5 11-4 15l2 2 4-8c3-7 11-21 16-26"/><path fill="#f1f0f2" d="m169 295-2-3-4 1c-4 0-3 3-7 3v5l4-2c5 6 5 6 5 9l3 4 1 2h2l-6 13h2v1l7-10 4-4 1-3 6-5v-3l-14-2-5-1z"/><path fill="#f0eee8" d="M613 297c-6-6-21 1-28-1l-2-2q-6 1-8 7l10-2c7-4 20-2 28-2"/><path d="m973 369-2-5q0 7-3 13l2 1v11h3zh1v-12l4-1 1 10v-11l2-19-2-7v-9l-2-2v-4l-1-19-5 2c-1 2 0 10 1 13v18q2 20 1 41" class="E"/><path fill="#161615" d="M660 313q1 8-5 13c-12 10-13 0-20-6l-8-5c-13-4-24 7-36-5q-4-5-6-11l-10 2q2 23 21 34l4 3 6 1 4 2h5l4 1 15 1c0 7-3 20-7 25q-3 5-8 9l1 3 5 1 1-1c3-1 9-3 10-6s-2-3 2-7l2 2-1 1 2 2 3-8q3-8 2-18l12-4 3 10v12l6-3v-5l-3-1 4-5c4 3 2 6 6 8l2-7q-4-8 0-16l3-6-2-18-4-8v3l-1-1-4 2-2-6-4-2-2 4 3 2-1 8z"/><path fill="#f6f6f5" d="m514 336-4-1-3 5-3-2c4-6 5-1 7-7h-5l-2-9 5-5-1-4v-12l-5 5 2 4q-3 1-5 5v27l3 7c0 5-8 5 2 14q-2 6-8 3l7 4-5 2 11 10q13 15 31 27l7 3q16 7 34 7h8l5-2 6-1 4-3 3-1c6-3 11-12 14-18h-7c-5 2-16 1-21 0l-9-1-4-2-6-1-4-3-9-4c-9-6-22-18-25-28l-6-10h-3l-7 4q-2 3-6 2l-5-2c-2-3 3-10 4-13"/><path fill="#883b05" d="m299 342-2-18 2-20-10 12-9 8-5 5-3 2-4 3-11 8q-2-13 2-27-17 15-30 34l-2 5-7 10-1 5-3 4-2 6-3 4-3 9h-1l1 10 3-1c10-11 25-22 37-30l14-9 2-2 5-2 2-2 5-2 4-3 6-2 4-3z"/><path fill="#eee7da" d="M320 334h-1v-2l-7-1q-2-12-1-25-3 11-2 21l3 10z"/><path fill="#f4f3f3" d="M708 306v27l1 7-1 4 1 11h2v-19l-2-8zm12 70 1-5-9-4c0-13-5-6-13-6l-1 3 8 4 5 3 5 2z"/><path d="m754 430-1-2q8-3 1-9l6-3-2-4q0 3-4 3l-1-3 1-1 1-2v-24l-2-9v-22l-1-9 1-9-1-5v-18q-2-5-8-5v5h-4v20c1 7 6 11 3 19h-3l1 29 3 1 1 5h-5l3 6c2 3 0 4 3 7l-2 4c0 4-1 22 1 24l5 4z" class="C"/><path d="m437 354 2 3 8-3 2 2 3-2v-6l1-5-4-5v-12h3v-5c-4 0-6-6-12-6l-5 7c-1 3 0 25 1 27l3 4z" class="D"/><path fill="#f8fafb" d="M0 422q3 4 8 5v-27l4-2v-30l-4-2v-41q-3-2-4-5l-3 3 3 1v82l-4 1z"/><path d="M121 428v-26l-1-5 1-9-1-8v-10l-1-4 1-10-1-11 1-14-4-4-1 1 1 12-2 2c4 4 3 17 0 21q3 2 1 5l1 19v13l1 10q0 4-5 7l-1 7v20l2 6v8l-2 17 1 6-1 6 1 6c2 3 3 2 3 7v46h-3v8q-2 8 0 15l1 2 3 10v20l1 6c1 3 1 20-1 22 3 4 3 4 2 9l5 5v23l-2 3 3 3q1-4 5-6c5 4 5 7 8 12l2 2c2 5-3 6 3 10l4-4 8 8c7 4 11 0 15 7l-2 1 3 4 3-3 3 1v3q4 1 6-3 4 2 4 7 7 0 12 4 4 2 6 5v7c3 6 6 2 5 12 7 2 5 0 10 6l4-2q6 4 6 10c6-5 1-10 3-15l7-7 6 3 2 8 4 8v46h1l2-4-2-3v-33l4-5c2-4 2-7 8-7l2 4 4-1-3-3 5-2-2-2 4 2 3-3-1-1 4-2-10-3-5-1-4-3-5-1-4-3-5-1-4-3-5-1-5-3-13-6-9-3-4-3-5-1-5-3-32-14q-2 0-3-2l-3-1-2-4-4-1v-8c-3-3 0-9 0-12v-15l2-16 2-1v-8l-12-16q-11-18-18-37l-1-8-2-4q-3-12-3-24h-1q-1-11 1-23l2-17h-1q0-3-2-4c-1-2 1-17 2-19l3-5-5 1 3-13q1-5-2-8z" class="G"/><path fill="#1a191b" d="M546 326h-13v1l3 3-5 2 1 5-5 1q-2 4 1 7h3l6 10-1-3 3-1v-3l6 1q-2 4 1 6l3-2c-2-2-9-12-9-14 1-5 9-5 6-13"/><path fill="#1c1c15" d="M528 345q-3-3-1-7l5-1-1-5 5-2-3-3-12 5q-3 7-3 15l3 2z"/><path fill="#24211f" d="M333 330q-5 0-8 3l6 3 4-1h24l8-2-8-2h-7q-9 1-19-1"/><path fill="#625e5f" d="M352 331v-1h-19q10 2 19 1"/><path fill="#b17035" d="m521 349-3-2q0-8 3-15l-7 4c-1 3-6 10-4 13l5 2q4 1 6-2"/><path fill="#161617" d="m367 333-8 2h-24l-4 1-6-3-3 1c5 5-1 6 0 9 2 4 10 4 13 3l1 1 12-1q13-1 25 2l5 2q4 0 7 2 16 5 26 18l5 7h1l-2-4 6-1v-2l5 1q-9-15-24-25l-6-3-6-4-9-3-10-3z"/><path fill="#191918" d="M322 334h-2l-8 3-11 5 6 1v2l3 5v3l-3-1v-2l-3 2q2 4 5 3l7-3 5-1 5-2 10-2-1-1c-3 1-11 1-13-3-1-3 5-4 0-9"/><path fill="#161715" d="M301 342h-2l-9 4-4 3-6 2-4 3-5 2-2 2-5 2-2 2-14 9c-12 8-27 19-37 30l4 1q-1 5 3 9-3 2-3 7l12-10 25-21 17-11 4-3 3-1 4-3 3-1 5-3 4-2 2-2 15-6q-3 1-5-3l3-2v2l3 1v-3l-3-5v-2z"/><path fill="#f0eff0" d="M661 364v-12l-3-10-12 4q1 10-2 18l-3 8-3 7q3 3 7 2 14-2 16-17"/><path fill="#f6f6f5" d="M385 352q-3-2-7-2l-5-2q-13-3-25-2l-12 1-10 2-5 2-5 1-7 3-15 6-2 2-4 2-5 3-3 1-4 3-3 1-4 3-17 11-25 20-12 11-6 7-7 6-8 9c-3-3-5-40-5-46l-10 12-12 21-5 9-3 6q-2 11-8 21l-1 8-2 5-3 24v20l1 12q6-10 10-22l2-6 3-4c2-5 7-18 12-20l2 20 5 9 1 3 5 6 14 10 5 1 7 2 10-4-3-7-4-9-4-8-1-7-2-6v-9l7 8 7 5 20 5h6l-4-13q-7-17-3-36l5-9 16-14c8-8 30-19 42-20 0-5-5-7-5-13l6 4q11 7 24 6c0-15 3-22 14-32l10-8 4-3 5-1 4-3 6-1 4-2zM224 488q-7-2-10-8l-3-2v-28l6-12v-3l2-2-2-3q4-4 7-3l-1-4 6 1c4 4 3 47 2 52l-1 4q0 6-5 10z"/><path fill="#151514" d="m682 359-5-1-1-7-2 7c-4-2-2-5-6-8l-4 5 3 1v5l-6 3q-2 15-16 17-4 1-7-2l3-7-2-2 1-1-2-2c-4 4-1 4-2 7s-7 5-10 6l-1 1-5-1-1-3-11 2c-27 0-41-8-59-26l-3 2q-3-2-1-6l-6-1v3l-3 1 1 3c3 10 16 22 25 28l9 4 4 3 6 1 4 2 9 1c5-2 18 0 20-2l1 2h7c-3 6-8 15-14 18l-3 1-4 3-6 1-5 2h-8q-18 0-34-7l-7-3q-18-12-31-27l-11-10-4-3h-9v1l7 15-18-12q-11-5-23-8l-12-4 6 15q-10 0-20-5l-5-1v2l-6 1 2 4h-1c1 7 8 18-3 21l-6-2-2-5-3-4-8-10-3-1q-5-4-11-6 2 5 6 8l9 18q2 8 0 14c-2 3-9 4-12 2l-13-15-18-16q1 9 7 16l2 5 2 2q5 7-2 11-11 1-20-4l1 2c-3 3 2 8 2 12q14 7 28 1l3-2c3-1 11 3 14 3 5 0 9-4 14-4q7 1 12 5l7 3q11 11 11 26c1 8-2 25-7 30h3l1 3 3-4 3 3-4 1q-2 7-1 16l2 2-1 4 4-1 1-7 3-26q0-13 3-26h28v11c8-6 19-19 31-11l-4 23q2 4 5 4v1h1q4-10 12-18h-2l-1-3-3 4-4-1 1-5 4 1c-2-8-4-5-6-7v-1l-1-16-4-8q5-7 13-2c4 2 8-2 10-2l2 1c9 6-2 21 6 28l-3 1-1-2-4 1q3 1 3 4l9-3 11-2c14-1 32 3 39 16l4 7h1l1 3 5-2q0-4 3-6h-3l-2-6q2 3 6 3l-6-12 5-1q13-2 28-1v1q7 9 11 20l15-19q14 13 29 5v-5c9-3 22-1 31-1v1h1c1 8 6 39 9 44l16-37 1-6 4-2 1-1q14-3 29-1v2l-4 9-2 5-3 5-5 11-3 5-2 5-3 5-2 6-3 4-2 6-3 4-2 5-3 5-2 5-3 5-3 8-4 7-4 10v5l-2 2c-2 1-11-1-14-1 0 10 3 7 10 9l-1-1q4 0 6 3l-5 1q5 1 8 5l4 8q2 11 1 21h-1c0 15-4 30-4 45l-1 3h-26v-1c-1-3 0-12 1-15l3-27q1-8-2-14c-17-5-17 14-18 24l-2 19q0 7-2 13v1q-13 1-26-1v-4l-1 4-1-1-2 3-5-7-2 4v-6q-2 9-11 8v1q-11 1-22-1-14-1-20-15h-1l-1-5c-4-6-2-14-2-21h-1v16q-3-10-1-21l-3-1 2-4-4 2c0-3 0-9 4-9q2-5-1-9l-2 2v-5l-1 1c0 8-2 26-4 34 1 4 2 29 0 31v3h-1l-3 1v1q-9 1-19-1v-1q-4-3-3-7l-3 2q-13 12-29 6l-5-3q-7-7-9-17-2-3-1-6h-2l1 6-1 5v3q-4 3-3 7c-1-3-4-9 1-9q-3-6-3-13c0 6 0 19-3 24q-7 4-15 4l-5 1v1q-8 1-16-1l-6-1q-9-1-17-6h-2c0-12-2-58 1-67l-1-2-2 4c-4-4 0-3-1-6l-1-1-3-5-1 7-4 3h-1v78h-1v13h-1v1c-3 0-13 3-15 5l1 1c8-5 6 3 14-6q2 3 5 2 0 5 2 9l4 2-3 4 8-8 2-6c1-1 13 1 15 1l1-3c7 4 18 2 25 2v1l5-1 10-2 6-1 4-2c4-1 7 3 11 4q9 4 20 3l11-3q13-2 26-1v1q6 1 11-2l5-1 5-2 10 3q18 5 37 2l16 13 10 6 5 3 5 1 4 2 17 3h17l16-2 9-4 5 1 5 2 5 1 5 2 16 3-3 7 2 2 3-4 1 4 1-4 2 4h2l3-3 3-6 9-16v-2c-9 0-10 1-19-1v-1l-2-1h-1c-1-7-3-2-5-8l-3 7c-3 3-12-2-15-3l-5-1-8-4c-3 0-11 5-14 6l-6 1c-17 6-43-1-55-14v-1h19l9-3q5 3 11 3h26l10-3q3-3 7-3v-3c3-1 13 0 16 1l3 3 5-4q-3-1-3-4l4-1-3-1-4-1q-17-3-20-20l-1-4h-1q-1-9 1-18 1-11 7-21 6-9 14-13l9-3 4-2h18l5 2c4 2 6 1 9 5l4 2 2 5 2 5v10h-1c-1 5-6 15-11 15l-7 4v2l-3 1 4 2v2l-3 1 3 3 3-2 1 2 6-1-2 20c-1 2-15 4-18 4l-4 1-1 4 2 5 6-1q5 1 9-1l2 2-3 1 1 2h2c4 0 13-3 16-6 3-6 4-16 5-22v-1c2-2 23-1 27-1l-1 1v1h1l1-8-3-1h-23v-3c1-1 9-8 11-13 3-7 5-20 3-29l-2-4-5-13q-4-9-12-15a69 69 0 0 0-54-18q8-6 18-7 30-8 54 12 5 3 6 6c5 3 6 0 11 0l-1-6 4 2-4-4 2-5-6-7h-1l-8-6-3-1-12-7-8-1-10-2h-18l-14 2 2-5 5-10 2-2 1-5 7-13 1-5 3-4 1-5 2-5 1-6 2-6v-8l-3-7h-1l-3 4-2-6h-1q-1 4-6 4l-17-1h-23l-1-5v-1l1-3 1-13-1-14h-1q-2-8-7-14l-3 2-6-7-4-3 4-1-4-4-4-3-5-2-5-3-8-4zm-12 22 2-6c19 0 41 12 49 29l2 9c0 11-8 34-23 28l-5-3v-1l3-9 1-6 2-5v-7l-11 13c-5 8-17 35-28 17-4-6 7-29 9-36q-3 0-4 2l-6 4q-7 8-12 17l-4 6q-6 4-12 0-3-5-2-12c2-7 8-22 15-25l10-2 3-2 3-1zm-228 39c-4-4-11-12-17-14l5-6 12 12 8 8 4 3v1l6 5 3 1 1 3c-15 0-14 0-22-13m250 246c9-4 14-4 24-1q0 3-3 5c-5-2-4-3-10-3v3q-8 3-11-4m30 4-2-6h5q0 4-3 6"/><path fill="#49494b" d="m416 377-5-7q-10-13-26-18l-9 2-4 2-6 1-4 3-5 1-4 3-10 8c-11 10-14 17-14 32q7 1 12 7 9 5 20 4 7-4 2-11l-2-2-2-5q-6-7-7-16l18 16 13 15c3 2 10 1 12-2q2-6 0-14l-9-18q-4-3-6-8 6 2 11 6l3 1 8 10 3 4 2 5 6 2c11-3 4-14 3-21"/><path fill="#ededeb" d="m723 413-2-9c-8-17-30-29-49-29l-2 6c3 3 3 1 7 2l4 2 8 1 12 7 4 2q11 6 16 17z"/><path fill="#201c24" d="m733 389-9-9-4 1 4 3 6 7z"/><path fill="#4d4d4f" d="m723 413-2-1q-5-11-16-17l-4-2-12-7-8-1-4-2c-4-1-4 1-7-2l-8 10-3 1-3 2-10 2c-7 3-13 18-15 25q-1 7 2 12 6 4 12 0l4-6q5-9 12-17l6-4q1-2 4-2c-2 7-13 30-9 36 11 18 23-9 28-17l11-13v7l-2 5-1 6-3 9v1l5 3c15 6 23-17 23-28"/><path fill="#29292b" d="m615 394-1-2c-2 2-15 0-20 2 5 1 16 2 21 0"/><path fill="#141412" d="M341 411q-5-6-12-7-13 1-24-6l-6-4c0 6 5 8 5 13-12 1-34 12-42 20l3 1q-6 10-15 17l1 1c4 0 34-15 43-17l24-10-2 10v6l-5 26q-10-7-15-18h-1q1 11 4 21l1 6 3 4 2 6 4 6q-15 0-27-10-4-2-6-7h-2q3 18 15 33l5 5h1l1 4-16-3h-4l-8-3 2 4q-12 3-25 9l-23 9-10 4-9 3 1 1h13l1-3 3 1-2 2 6 1-3 3c-2 3 2 3-5 6q-2-3-6-3l2 5 4-2v2c12-4 24-11 36-13q8-5 18-7c9-5 12-3 22-1l9 3 6 1 5 2 7 1 4 2 7 1 5 2 6 1 5 2 7 1 5 2h4l5 2c5 2 17 1 21 5q2 10 1 19h-1l-12 3-16 3-9 3v3h3l1-2q2 3 0 5l4-1v4l8-1 8-1 5-2 7-1 5-2q12-2 20 7l1 2h1l4-3 1-7 3 5 1 1c1 3-3 2 1 6l2-4v-2q-2-6-7-12l4-6 1-2q1-3 4-4l7-6 3-1 5-3 5-1 12-3-3-4 6-4 3-2 3 1q0 4 4 4l-2 3h10l-2-2c4-3 11-4 11 3l-5 1v1q8 0 15 3 1 8-3 15v5h-1l-1 6-10-2h-21c-16 2-23 30-21 43l2 6 1 4q2 4 8 8h3c4 0 17-1 19 1l5-1q4-2 9-2 0 7 3 13c-5 0-2 6-1 9q-1-4 3-7v-3l1-5-1-6h2l1-18c3-9 8-27 18-30q5-4 12-6l4-2h5l7-1 31 4v14l2-2q3 4 1 9c-4 0-4 6-4 9l4-2-2 4 3 1q-2 11 1 21v-16h1l2-8 1-4c0-4 4-12 7-15q4-5 11-9v-1l15-4q8-2 17-1v1q7 0 13 3l-1 6-3 16c-4 0-19-4-22-1q-5 1-8 5l-2 5c-3 7-4 19 2 25h18l9-1-2 16v6l2-4 5 7 2-3 1 1 1-4 1-8 3-27 2-20 1-10v-6l1-5 1-12 1-16 13-2v-1h-7q-2-9 7-10h-8q-11 1-20-1v-5l-1-1c-5-5-7-16-12-20l-1 3-3 4-7 9-3 5h-2l-2 1v1h3l-1 4h-31l-1-4v-2l1-4v-1l-3 2-2-2 2-1-5-5q-10 8-21 12-12 4-23 1h-5l-4-2-5-1q-10-5-15-14l-2-6-2-5c-2-9 2-19 3-28v-1q-3 0-5-4 0 4-3 7c-2 1-9-2-14 0q-8 2-11 11l-1 10-1 4v6l-2 20h-1l-1 1v1q-15 2-29-1c-2-5 1-16 1-23l-4 1 1-4-2-2q-1-9 1-16l4-1-3-3-3 4-1-3h-3q-11 17-33 22l-5 1v1q-9 1-18-1h-7c-2 7 0 16-4 22l-11-3-4-2-16-3-1-4 2-11 4-37 3-28 2-19h6c0-4-5-9-2-12zm123 129-8-1h-20l-1-3h30z"/><path fill="#e0e0de" d="M454 424v-1l-4-3-8-8-12-12-5 6c6 2 13 10 17 14z"/><path fill="#191a19" d="m179 406-8 2q-2-2-5-2l-3 4-1-3-2 4 2-9-3-1c-5 5-13 19-16 26l-4 8-4 9-3 9-1 4q1 5 6 5v-9c2-6 7-5 1-11q1-3 4-3l1-9 4 1 2-2 3-2q-3-4-1-8c5 0 3 2 7 2 0 6-1 16 1 21l3-6 5-9z"/><path fill="#eaebe9" d="m744 404-3-1 1 14-1 13 4-2c-2-2-1-20-1-24"/><path d="M804 439c1-13-2-7-4-13-2-7 1-14-1-21l-3 3c-1 3 0 15 1 18q5 3 3 8l-6 1 2 1-1 2h-1l3 7 1-1 2 3 1-4h2l-1-4z" class="G"/><path fill="#18151d" d="M159 442c-2-5-1-15-1-21-4 0-2-2-7-2q-2 4 1 8l-3 2 2 3c-5 8 2 16-1 22l-2 2 3 7q6-10 8-21"/><path fill="#831c06" d="M295 443h1q5 11 15 18l5-26v-6l2-10-24 10c0 2 3 11 2 13z"/><path fill="#20425c" d="m454 424-12-4c8 13 7 13 22 13l-1-3-3-1z"/><path fill="#131313" d="M526 455q0-3-3-4l4-1 1 2 3-1c-8-7 3-22-6-28l-2-1c-2 0-6 4-10 2q-8-5-13 2l4 8 1 16v1c2 2 4-1 6 7l-4-1-1 5 4 1 3-4 1 3h2z"/><path d="m214 480 5 1-3-12 1-4-1-4 4-3v-14l4-1v14c1 4 4 1 3 10h-2v12l-1 3 2 2-2 4 1 2q5-4 5-10l1-4c1-5 2-48-2-52l-6-1 1 4q-3-1-7 3l2 3-2 2v3l-6 12v28z" class="D"/><path fill="#f6f5f5" d="M426 487c5-5 8-22 7-30q0-15-11-26l-7-3q-5-4-12-5c-5 0-9 4-14 4-3 0-11-4-14-3l-3 2q-14 6-28-1h-6l-2 19-3 28-4 37-2 11 1 4 16 3 4 2 11 3c4-6 2-15 4-22h25l5-1q22-5 33-22m-57-38c5-1 15-2 19-1l4 3 3 1c6 4 3 20 0 25q-7 8-18 7c-3 0-10 1-11-2-2-4 2-27 3-33"/><path fill="#282521" d="m251 446-1-1q9-7 15-17l-3-1-16 14-5 9 7-2z"/><path fill="#f2f2f1" d="m121 442 5-2c-2-7 1-8-5-12zm11 11-1-1 2-6-4-1-3 7-3-2-3 13 5-1-3 5c-1 2-3 17-2 19q2 1 2 4h1c0-7 5-26 8-33z"/><path fill="#f3f1f0" d="m754 430-4 2-5-4-4 2-1 3h29v1l15 1q2-3 0-6h-10q-11-3-20 1"/><path fill="#151514" d="m151 463-3-7 2-2c3-6-4-14 1-22l-2-3-2 2-4-1-1 9q-3 0-4 3c6 6 1 5-1 11v9q-5 0-6-5a157 157 0 0 0-10 50v23q0 12 3 24l2 4 1 8q7 19 18 37l12 16h1c3 9 1 44 1 56h-1v3l7 9 32 14 5 3 5 1 4 3 9 3 2-1-4-2h8l-3 3h5l4-8 2-6c-3-3-15-7-20-9l-1-3-3 1-5-3h-1l-27-12h-1q-1-9 1-17v-7h-1q-1-9 1-18l1-7-1-1h-1q-2-15 1-29l4-1q1-5 7-4v-1l-9-4h-1q-1-10 1-20l38-15v-2c7-3 3-3 5-6l3-3-6-1 2-2-3-1-1 3h-13l-1-1-16 6-16 7q-4-4-3-8l-4 8-1 6-2 4-2 13-5-8q-6-14-8-30l-1-12h-1q-1-10 1-20l3-24 2-5zm66 82-4 2-2-5q4 0 6 3"/><path fill="#7f3104" d="m295 443 1-1c1-2-2-11-2-13-9 2-39 17-43 17l-3 2 8 18c5 10 21 34 33 36q-12-15-15-33h2q2 5 6 7 12 10 27 10l-4-6-2-6-3-4-1-6q-3-10-4-21"/><path fill="#aeacae" d="M769 434v-1h-29v1z"/><path fill="#1c1a1b" d="M769 434h-29l1 5h24l16 1q4 0 6-4l-3-1zm24 4v-1l-5-1 2 6z"/><path fill="#f5f5f4" d="m805 463-1-4 1-7v-4l3-2-4-7h-2l1 4h-2l-1 4-2-3-1 1v8l-2 6-1 6-2 5-1 5-3 4-1 5-7 13-1 5-2 2-5 10q5-1 9-4h11l-1-6 5-2 1-12c0-4 0-10 6-10l4-7q-3-4-2-10"/><path fill="#f8faf8" d="m224 488 2-4-2-2 1-3v-12h2c1-9-2-6-3-10v-14l-4 1v14l-4 3 1 4-1 4 3 12-5-1q3 6 10 8"/><path fill="#c16a14" d="M289 502c-12-2-28-26-33-36l-8-18-7 2q-4 19 3 36 3 6 4 13h-6c6 2 17-1 21 3l1-2-1-4 10 5 16 4 5 2z"/><path fill="#171718" d="M369 449c-1 6-5 29-3 33 1 3 8 2 11 2q11 1 18-7c3-5 6-21 0-25l-3-1-4-3c-4-1-14 0-19 1"/><path d="m498 475 4-23c-12-8-23 5-31 11v-11h-28q-3 13-3 26l-3 26-1 7c0 7-3 18-1 23h2v-3q11 0 20 2 2-4 6-3l2 3h1l2-20v-6l1-4 1-10q3-9 11-11c5-2 12 1 14 0q3-3 3-7" class="F"/><path d="m589 473-4-7c-7-13-25-17-39-16l-11 2-9 3-10 7q-8 8-12 18h-1c-1 9-5 19-3 28l2 5 2 6q5 9 15 14l5 1 4 2h5q11 3 23-1 11-4 21-12l5-8q4-6 6-13-1-12 1-25zm-35 31q-3 8-10 9c-18 0-13-34 0-39q5 0 9 2c5 4 5 15 4 21z" class="I"/><path fill="#070808" d="M774 451v-1q-15-2-29 1z"/><path fill="#2f2f2e" d="M627 452v-1q-15-1-28 1z"/><path fill="#434343" d="M774 451h-29l-1 1h30z"/><path d="M830 465h1l1-5q-6-2-8-9-3 5-8 3 2 8-4 12l-2 1-5-4q-1 6 2 10l-4 7c-6 0-6 6-6 10l-1 12-5 2 1 6h-11q-4 3-9 4l-2 5 14-2q9-2 18-1v1l10 2 8 1 12 7 3 1 8 6h1l-1-3h3l-4-2 1-4-1-2h-5v-3l-3-1-2 2-11-6c-3-3 0-14-1-18l-4-10c0-4 2-3 3-6s-2-24 11-16" class="G"/><path d="M627 452h-28l-5 1 6 12c3 3 16 24 16 27 0 2-27 34-31 38l-1 4h34l3-5 7-9 3-4 1-3c5 4 7 15 12 20h1v-2l15 1 2-1 14-1-8-14-3-6q-6-7-10-16l1-4 12-13 2-4 5-5 3-4 5-4 3 12 1 6 2 5 1 6 2 4 1 6 2 5 1 7 2 4 1 7 2 4 1 9-3 9v7l-1 4q1 5-1 8h7v-1h17l4-10 4-7 3-8 3-5 2-5 3-5 2-5 3-4 2-6 3-4 2-6 3-5 2-5 3-5 5-11 3-5 2-5 4-9h-30l-4 2-1 6-16 37c-3-5-8-36-9-44h-32v5q-15 8-29-5l-15 19q-4-11-11-20" class="F"/><path fill="#d5d5d3" d="M713 453v-1c-9 0-22-2-31 1z"/><path d="M979 499v-10c1-9 4-26-3-33l-2 2-5-3q-1 13 1 27l2 3-1 5h-3l3 12 2-3q0 7 2 13 5-3 9 0 1-6-2-13l-2-4z" class="C"/><path fill="#161616" d="M697 563q2-3 1-8l1-4v-7l3-9-1-9-2-4-1-7-2-4-1-7-2-5-1-6-2-4-1-6-2-5-1-6-3-12-5 4-3 4-5 5-2 4-12 13-1 4q4 9 10 16l3 6 8 14 2 4v1l-1 1-1 4h-3q-9 1-7 10h7v1c4 0 12-3 15-1l-2 19v3l2 6c0-5-1-10 6-10l2 4 4-4z"/><path fill="#181818" d="M585 530c4-4 31-36 31-38 0-3-13-24-16-27q-4 0-6-3l2 6h3q-3 2-3 6l-5 2-1-3h-1v4c2 6 3 20-1 25q-1 7-6 13l-5 8 5 5-2 1 2 2 3-2z"/><path d="M834 519q0-6-6-7 4-3 4-7v-5l-1-15v-13l1-4-2-3c-13-8-10 13-11 16s-3 2-3 6l4 10c1 4-2 15 1 18l11 6z" class="C"/><path d="M96 606v-1l-1-23-2-4v-4l-1-11v-5l-1-4v-6q-2-1-3-6v-25l3-11v-10l-1-6 1-13-5-6-3 1c0 4 2 15 1 18l-3 3-3 6c-2 6-4 23-2 29l2 3-2 1v10l2 1 2 8 1-1-1 7 2 2 3 22v13l2 2-1 4 1 6v17l-2 1v23l-2 1c0 5 2 12-2 16q3 12 2 25 6-2 8-8 3-10 1-22l1-7v-24l2-10c0-3-1-10 1-12" class="B"/><path fill="#191919" d="M553 476q-4-2-9-2c-13 5-18 39 0 39q7-1 10-9v-7l1-4c-1-2-4-1-3-8h3q-4-4-2-9"/><path fill="#1b1c1f" d="m554 504 3-7c1-6 1-17-4-21q-2 5 2 9h-3c-1 7 2 6 3 8l-1 4z"/><path fill="#ebecea" d="M588 502c4-5 3-19 1-25q-2 13-1 25"/><path d="m876 560 2-3-4-2-1 2h-3l1-4 5 1 1-3-4-1-1-24q-1-6-4-7l-1-8c0-6 2-23 0-29l-3-3v45l1 8-5 8-4-2-4-1c1 4 2 2 3 4l1 5 3 1-2 2c1 2 4 9 6 10h8z" class="G"/><path fill="#f8faf9" d="M1004 554v-8h-3q-2-9-1-18l-5-4 1-7v-37h-8v16h3q2 10 1 20h-3l-1 15 4 1v22l-4 2v41l-4 4c-1 3 0 19 1 22l-2 1q1 4 5 4l-1 6 1 8v10h4l1-9c1-4 3-3 3-7h-3l-2-4 5-3c-6-5-4-11-4-18h3l1-3-4-2v-22l4-2v-14l4-2v-6l3-1zm-11 120v-4c1-5 5-9-1-13v17z"/><path fill="#c87217" d="m175 500-2-20c-5 2-10 15-12 20l-3 4-2 6q-4 12-10 22 2 16 8 30l5 8 2-13 2-4 1-6 4-8q-1 4 3 8l16-7-6-9q-5-8-6-19-4-7 0-12"/><path fill="#8f4213" d="m222 494-7-5-7-8v9l2 6 1 7 4 8q2-8 1-16z"/><path fill="#924207" d="m242 499-20-5-6 1q1 8-1 16l4 9 3 7 23-9q12-6 25-9l-2-4-4-5-1 2c-4-4-15-1-21-3"/><path fill="#863405" d="m294 507-5-2-16-4-10-5 1 4 4 5 8 3h4l16 3-1-4z"/><path fill="#979695" d="M145 520v-20q-2 10-1 20z"/><path fill="#883c17" d="m186 518-5-6-1-3-5-9q-4 5 0 12h2l5 6z"/><path fill="#f9fafa" d="M0 567c3 0 3 0 8-5v-14l-4-2v-38l-4-1z"/><path fill="#cbc9ca" d="M121 530v-23q-2 12-1 23z"/><path fill="#b4b2b0" d="M388 510h-18q9 2 18 1z"/><path fill="#853809" d="M186 518h-4l-5-6h-2q1 11 6 19l6 9 16-6 9-3-7-2-5-1z"/><path fill="#faf9fa" d="m1004 554 3 1 2-11 3-2v-16l-3-3-1-7-4-1z"/><path fill="#56565a" d="M802 517v-1q-9-1-18 1z"/><path fill="#e24a1a" d="M283 532v-1h7q-1-3 3-5c-10-2-13-4-22 1h6l3 5z"/><path fill="#f5f4f6" d="M856 538v-2c-4-2-4-9-5-9l-8-2-1 4 4 2h-3l1 3 6 7 6 8h1l2-2-3-1-1-5c-1-2-2 0-3-4z"/><path fill="#e6231d" d="M389 551c-4-4-16-3-21-5l-5-2h-4l-5-2-7-1-5-2-6-1-5-2-7-1-4-2-7-1-5-2-6-1-9-3q-4 2-3 5h-7v1l8 3 8 2 7 1 10 3v2l-24 9-5 1 2 4-2 1 2 2 9 3h5l2 1 12 3v-2q10-1 20 1h3l12-1 1-3 4 2-2 2h2l14-6 4-2 5-1 9-5z"/><path d="m846 693 2 1-2 2 4 3 1-5 4 1-1 4c8 0 11 1 17-5l7 9q6-8 12 0l2-2 4 3v-8l4-5v-6l5-6h3l1-3 3 3 9-13 2 2 7-9 3 2v-17l3-2c1-1 0-9-1-10l-2-1v-17l-1-6v-36q1-5 4-8v-28q-2-6-8-10v39l-1 6q2 1 2 4-1 5-7 8c-4-4-6-1-10-1v1l3 5q8 11 9 24 2 8 1 16h-1l-2 9-1 5-3 5-2 6-2 2-9 10c-9 9-25 18-38 18h-12c-3 1-6 8-9 10" class="I"/><path fill="#ea6422" d="m280 532-3-5h-6q-10 2-18 7h11l-2 2 3 2z"/><path fill="#eeeeea" d="m464 534 1-1-2-3q-4-1-6 3-9-2-20-2v3z"/><path fill="#eeeeeb" d="m645 533 15-1-15-1zm33 1-2-4-14 1q4 3 10 2v1z"/><path fill="#f2f1ef" d="M672 534v-1q-6 1-10-2l-2 1-15 1h-1l1 1z"/><path fill="#f8f1ec" d="M283 532h-3l-15 6-9 3q1 3 5 3l15 4 12 3 4 1 24-9v-2l-10-3-7-1-8-2z"/><path fill="#ee651e" d="m265 538-3-2 2-2h-11c-12 2-24 9-36 13l-38 15v2l17 4h20v1h7c2-2 12-2 16-4l2 3 8-2-6-1-6-2-7-1-9-3v-2c6-2 20-8 25-8l10 2q1-4 5-7-4 0-5-3z"/><path fill="#484542" d="M437 534h-2q14 3 29 1v-1z"/><path fill="#73716f" d="M616 534h-32v1h30z"/><path fill="#949290" d="M672 534h-27v1h33v-1z"/><path fill="#2873b2" d="M780 544c16-5 36 7 47 18v-2h3l1-1 5 1v-3l3-1-1-2q-1-3-6-6-24-19-54-12-11 1-18 7z"/><path fill="#100d0a" d="M614 535h-30v1h30z"/><path fill="#100e0a" d="M678 535h-33v1h32z"/><path fill="#201d1b" d="m464 540 1-4h-30l1 3h20z"/><path fill="#211f1d" d="M614 536h-30l1 4h31l1-4z"/><path fill="#201e1c" d="M677 536h-32v3q9 2 20 1h11z"/><path fill="#0f150b" d="M486 549v-1l5-1c0-7-7-6-11-3l2 2h-10l2-3q-3 0-4-4l-3-1-3 2-6 4 3 4h1q8-2 17-1v1z"/><path fill="#18191a" d="M857 549h-1l-6-8-2 5 4 4-4-2 1 6c-5 0-6 3-11 0l1 2q7 8 10 17l2 4 1-1-1-4-2-2c3-4 3-2 5-4 3-3 0-6 7-7l2 4-3 1v5l10-1v-4c9-2 5 3 12 5 2-2 2-2 8-3v-1l-10-4-4-1-5-1h-8c-2-1-5-8-6-10"/><path d="m912 582-2-2 2-2-4-4h3v-3l-1-1-8-7-4-8q3-6 2-13c-7 0-4 12-15 3l1 10-1 5-5 1 10 4v1l7 4q8 5 15 13z" class="F"/><path fill="#013b74" d="M827 562c-11-11-31-23-47-18a69 69 0 0 1 46 32l5 13 2 4c2 9 0 22-3 29-2 5-10 12-11 13v1q12 2 23 1v1l3 1q9 3 9 13v3l-7 8c10 5 25 4 34-1l9-6q14-13 16-30l-12 3c0-12-2-14-5-25l-7-7-8-6-6-2-15-2q-5 3-11 1l-3-8c-1-4-9-14-12-18"/><path fill="#e7402a" d="m276 548-15-4q-4 3-5 7l13 3 2-1-4-1 1-4z"/><path fill="#2a4d0a" d="M479 548v-1q-9-1-17 1z"/><path d="m957 796 2-13-2-8 3-15v-12l4-7c2-2 0-10 0-13l4-1v-52l4-1v-22l-4-1c0-8-1-5-3-11 8-8-7-20 1-28l-3-3 1-4-1-6 2-6-1-7 1-4-2-2 2-4 2-1c1-1 2-20 1-22q-2-4-7-6l-3 3 2 5-3-3c-1 3-6 12-5 15l1 1v6l3 2v1l-1 18 2 7-2 9v13h2v10l3 4v52q-2 6 0 12l-2 1q3 3 2 7h-3q-2 5-5 7v17l-3 3v8l-1 10 1 8-1 6 1 4-1 6v17z" class="D"/><path fill="#ea2527" d="m292 552-4-1-12-3h-8l-1 4 4 1-2 1 3 2-11 6 4 1-1 5 5-3v2c3 0 14-6 20-7l-2-2 2-1-2-4z"/><path fill="#53a010" d="M462 548h-1l-12 3-5 1-5 3-3 1-7 6q-3 1-4 4l12 1h25v1h2q10-2 20-1v1h11v1l2 1v2h1v-5q4-7 3-15-7-3-15-3l-7-1z"/><path fill="#f8f1ec" d="m269 554-13-3-10-2c-5 0-19 6-25 8v2l9 3 7 1 6 2 6 1 12-4 11-6z"/><path fill="#49990d" d="m686 569 2-19c-3-2-11 1-15 1l-13 2-1 16z"/><path fill="#730e0a" d="M389 570h1q1-9-1-19z"/><path fill="#bb0e09" d="M389 568v-16l-9 5-5 1-4 2-14 6c6 2 20 0 27 0l1-2h3l-1 4z"/><path d="M96 606h1v14l-1 7 1 14-2 11 1 7-1 5q-2 11 1 21c3-3-1-19 1-23l1-1q3-7 2-15l1-4v-5l1-2 2-18 1-10-2-9 1-6-1-5v-9l-3-10c0-4 1-11-3-13l-2 2c-1 3 0 10 2 13l-2 4 2 10q1 10-1 21z" class="E"/><path fill="#2a76b5" d="M849 573q-3-9-10-17l-3 1v3l-5-1-1 1h-3v2c3 4 11 14 12 18l3 8q6 2 11-1l-7-1v-3h2z"/><path fill="#141413" d="m897 570-7-4c-6 1-6 1-8 3-7-2-3-7-12-5v4l-10 1v-5l3-1-2-4c-7 1-4 4-7 7-2 2-2 0-5 4l2 2 1-2q6 0 11 2l3 1 10-2c1 9 5 3 8 4l1 1q4 1 7 4l5-4-2-1z"/><path fill="#f8f0ec" d="m317 567-12-3-2-1h-5l-9-3c-6 1-17 7-20 7l-5 2 1 2 6 1 4 2 6 1c4 1 14 5 18 5 5-1 14-7 18-7v-1l5-1v-2l-4-2z"/><path fill="#57100a" d="M179 564v-2q-2 10-1 20h1z"/><path fill="#ec2920" d="M269 567v-2l-5 3 1-5-4-1-12 4-8 2-7 1-13 1 2 2-4 2-1-3-7 1v1l38 12q13 6 27 9l2-2v-7l-3-2 5-6q3 2 2 5l3 1 1-3 3 3-2 1q5 3 5 8l6-1 9-3 7-4 8-4-6-4 4-2-3-1c-4 0-13 6-18 7-4 0-14-4-18-5l-6-1-4-2-6-1-1-2z"/><path fill="#eb2918" d="m355 566 2-2-4-2-1 3-12 1h14v1zm-18 0q-10-2-20-1v2h1q10-2 19-1"/><path fill="#bbb7b7" d="M704 563q8 1 16-1h-16z"/><path fill="#181a12" d="M721 562h-1q-8 2-16 1h-7l3 5-4 4-2-4c-7 0-6 5-6 10l-2-6-1 2-1 13 2 1 5-3v-1c12-5 11-4 24-4l5-1q-2-3-6-3l1 1c-7-2-10 1-10-9 3 0 12 2 14 1l2-2z"/><path fill="#be0e09" d="M357 566h-2l-1 1-19 8 2 2 7-4 2 3-4 4h3l7-1 9-3 16-3 12-3v-2h-2l1-4h-3l-1 2c-7 0-21 2-27 0"/><path fill="#bd100a" d="m196 568-17-4v18l9 4v1c5 1 17 5 20 8 9 1 28 10 36 14l34 14 2-1v-26l-4-2q-14-3-27-9l-38-12-5-2z"/><path fill="#ec4d17" d="m234 569 7-1-2-3c-4 2-14 2-16 4zm-18 0v-1h-20l10 3h3l-4-2z"/><path fill="#f65924" d="M340 566h-3q-9-1-19 1l4 2v2l-5 1v1l3 1-4 2 6 4 13-5 19-8v-1z"/><path fill="#5aa30e" d="M462 568v-1h-25l-12-1-1 2zm22 0v-1q-10-1-20 1z"/><path d="M1020 796h4V568l-4-1-4 6c4 4 7 9 0 11 0 2 1 18-1 19l-3 1v14l4 2v10l-3 1q-1 9-9 12c-1-5 0-5 1-9l-2-11-3-4v-9l-4-3v1l-1 3h-3c0 7-2 13 4 18l-5 3 2 4h3c0 4-2 3-3 7l-1 9v5c6 4 2 8 1 13v4q3 5 2 12l1-11 1 12h6c4-3 1-6 2-10l3-5c1-3-5-11 5-8l-1 22-3 2q4 2 2 7l-3-3-1 3c-10-4-7 10-7 16l4 1q-1 3-4 4l1 4-1 7v28l4 1v15l4 1q-3-5 2-9 2 3 2 7c4 2 3 2 5 5l3 3zm-4-106 4 2v6l-4 1z" class="C"/><path fill="#9ed528" d="M457 568h-33l-4 6q5 6 7 12l2 1v3c3 9 1 24 1 33l2-1q4 3 8-1l3 4q-4 5-4 9l2 2 3-1q0-3 2-5l1 8q4 3 8-1l-8-8-1-4-2-6c-2-13 5-41 21-43 4-3 17-4 21 0l10 2 1-6v-2l-2-1c-9 0-30 2-38-1m-26 88q2 1 4-2v-18l-4-1z"/><path fill="#7fbe1c" d="M462 568h-5c8 3 29 1 38 1v-1z"/><path fill="#e2300f" d="M223 569h-18l4 2h-3l5 2v-1l7-1 1 3 4-2-2-2 13-1z"/><path fill="#8dca1d" d="M674 569h-15l-1 12-1 5 2-2 1 2h4l13 1 6-1 1 3h1l1-1-2-1 1-13v-4z"/><path fill="#75b11e" d="M686 569h-12l11 1v4l1-2z"/><path fill="#15171b" d="M912 583q-7-8-15-13l-2 5 2 1-5 4q-3-3-7-4l-1-1c-3-1-7 5-8-4l-10 2-3-1q-5-2-11-2l-1 2 1 4c6 0 16-1 21 1l9 4 4 2 8 7 7 9 2 2 2-1-2-1-2-8 5-3 3 4 2-2-3-3 7 1z"/><path fill="#ba100c" d="M345 580h-3l4-4-2-3-7 4-2-2-13 5-8 4-7 4 9-2 10-1c3-3 15-4 19-5"/><path fill="#2a75b7" d="m852 576-1 1-2-4-1 10h-2v3l7 1q8 0 15 2l6 2h2l2-4-5-7-2 2-1-3 3-2c-5-2-15-1-21-1"/><path d="m49 655 4-1v-26l2-6v-11l1-5-1-9v-9l-1-4 2-3c-2-2-6-8-9-7s-1 8-1 10q-3 14 1 26l-2 2 1 1c2 4-1 6-1 10v19l-1 4c1 3 4 3 5 9" class="B"/><path fill="#2d4110" d="M486 576c-4-4-17-3-21 0z"/><path fill="#f42a24" d="M292 592q0-5-5-8l2-1-3-3-1 3-3-1q1-3-2-5l-5 6 3 2v7l-2 2 4 2h1q6-1 11-4"/><path fill="#2872b3" d="m894 590-8-7-4-2-9-4-3 2 1 3 2-2 5 7-2 4h-2l8 6-1-8 7-2z"/><path fill="#151613" d="m368 587-8 1v-4l-4 1q2-2 0-5l-1 2h-3v-3l-7 1c-4 1-16 2-19 5l-4 2 3 2q-2 2-2 5l8-2 1 3h8l15-4c4-3 9-1 13-4"/><path fill="#5ea712" d="M576 592v-9l-31-4-7 1h-5l-4 2q-7 2-12 6l8 1 12 1h7l6 1h9l16 2z"/><path fill="#477a1d" d="M635 580v-1q-9-1-17 1z"/><path fill="#459f0f" d="M413 588q-8-9-20-7l-5 2-7 1-5 2-8 1c-4 3-9 1-13 4l20 1 1-2h12l3-1 1 1 5 3 2-2-1 7-3 1 4 1v2l2 2 1 7c3 10 1 30 1 41h2v13h-2v10h-1l1 3h1l3-3-1-1v-35l1-6v-16l1-11v-10h4l-3-7 4 1z"/><path fill="#53a012" d="M635 580h-17l-15 4v1c4-1 42 2 44 4l1-6q-6-3-13-3"/><path fill="#5ea815" d="M723 585q-3-4-8-5c-13 0-12-1-24 4v1h12c4 0 17 3 20 0"/><path fill="#4d9b0f" d="M802 587c-3-4-5-3-9-5l-5-2h-18l-4 2-9 3h28v1q9-1 17 1"/><path fill="#91cd22" d="M647 589c-2-2-40-5-44-4q-7 4-11 9c7 2 32 4 38 2l2 3-4 3h-6v2c3-3 18 1 22 1z"/><path fill="#9bd521" d="M664 586h-4l-1-2-2 2v6c0 9-3 23 4 30q3-8 3-17h4l-1-14v-3z"/><path fill="#8dcb1b" d="M785 586v-1h-28q-8 4-14 13l10 2q9-1 18 2 4-2 10-1l-2-1 3-1z"/><path fill="#181413" d="M334 595h-2l-1-3-8 2q0-3 2-5l-3-2 4-2-10 1-9 2-9 3-7 10h2l1 2 2-2 2 3 6-1 3-1c8-4 20-2 27-7"/><path fill="#96d120" d="M723 585c-3 3-16 0-20 0h-12l-5 3-1 1v6h1l1-3 7-2 4 8-4 4-2-2-3 1 1 2h9l-1 2q3 6 2 14v8l1 5-2 8v11l-2 1v8h25l1-1c0-15 4-30 4-45v-21z"/><path fill="#85ac2c" d="M429 590v-3l-2-1v2l1 2v67h1z"/><path fill="#95d518" d="m677 587-13-1 3 2v3l1 14h6l3-7z"/><path fill="#98cf28" d="M685 589h-1l-1-3-6 1v11c4 6-1 7-2 13-2 11 1 23-1 34h3l1 3 2-19c1-10 1-29 18-24l1-2h-9q-5 1-8-3l4-5h-1z"/><path fill="#92cd1f" d="M802 587q-8-2-17-1l-3 13 17 1h8l1-3 1 12h1v-10l-2-5-2-5z"/><path fill="#1c1819" d="M208 595c-3-3-15-7-20-8q-6-1-7 4l9 4v1l10 3 3-3-4 1v-2z"/><path fill="#2a75b4" d="m901 599-7-9-6-3-7 2 1 8 7 7-1-4c0-2 5-6 7-5z"/><path fill="#151616" d="M924 612q-1-13-9-24l-7-1 3 3-2 2-3-4-5 3 2 8 2 1-2 1 3 11v14q-2 17-16 30l1 3q3-1 5 3l4-3 3 1 1 5h1l9-10 2-2 2-6 3-5 1-5 2-9z"/><path fill="#458e14" d="m414 590-1-2v45h1z"/><path fill="#98d224" d="m525 589-8-1c-10 3-15 21-18 30l2 2-1 4v8h2v5c-1 3-2 1-2 5h-1q2 10 9 17v-1l4 2 1-12 8-2 2-5 2 4h3l1-5c-9-9-3-25 2-34h-2l-1-5 1-1 4-7z"/><path fill="#48a30f" d="M399 602v-2l-4-1 3-1 1-7-2 2-5-3-1-1-3 1h-12l-1 2-20-1-15 4 5 1v5h-2l-1-5-4 1 2 2-3 4 3 2-2 2 4 3 3-4q6 2 5 8c5 5 5 15 7 21l2 4 1 6 2-1 2-5 7-23 3-9c10-3 14-5 25-5"/><path fill="#399e09" d="M413 633v-43l-4-1 3 7h-4v10q3 10 1 22l-1 6v27l1 9-2 5-3 3q3 4 8 3l-3-3 3-2c2-5-2-31 1-40z"/><path fill="#97d023" d="m575 593-16-2h-9l-6-1h-7l-12-1 8 4-4 7-1 1 1 5h2c8-4 4-5 15-4l2 1-1 15h-1c0 4 0 15-3 18h8v-3l2 3 16 1 1 3 1-13c2-8 4-26 4-34"/><path fill="#0f1806" d="M428 657v-67c-3 9-1 55-1 67z"/><path fill="#a8e029" d="M430 623c0-9 2-24-1-33v66h2v-1h-1z"/><path fill="#96d41b" d="m690 603-1-2 3-1 2 2 4-4-4-8-7 2-1 3-4 5q3 4 8 3"/><path fill="#eff0f1" d="M190 596v-1l-9-4-4 1v29l1 1 6 2-4-6 4-2-4-3c-1-2 1-12 1-15q5 1 9-2"/><path fill="#eb2122" d="m291 601 7-10-6 1q-5 3-11 4v27l1 1 6-2q-1-8 1-16z"/><path fill="#635f65" d="M177 621v-29q-3 14-1 29z"/><path fill="#95d11f" d="M668 605h-4q0 9-3 17c-7-7-4-21-4-30l-1 10-2 20-3 27-1 8v4h26q2-6 2-13l-1-3h-3c2-11-1-23 1-34 1-6 6-7 2-13l-3 7z"/><path fill="#8db839" d="M727 614h1q1-10-1-21z"/><path fill="#98d222" d="M622 604v-2h6l4-3-2-3c-6 2-31 0-38-2-3 3-7 11-7 15v5l2 5c1 4 2 18-3 18v2h3l1 2 3 1-2 1 4 2v-3h7l2 4 1-4q6 1 11-3c-6-6-5-18-2-25l2-5q3-4 8-5"/><path fill="#181619" d="M244 609c-8-4-27-13-36-14h-9v2l4-1-3 3 7 4 2 4q1 3 4 4v-1l1-4c7 1 24 7 29 11l2 4h1q1-7-2-12"/><path fill="#46a30b" d="M340 595h-6c-7 5-19 3-27 7l2 6-4 2v25l4 9c1 5 1 45-1 48l-3 2c1 6 1 6 3 8l-1 3h-3q4 4 9 4l5 2c3 0 13-3 16-5l1-2-4-5-13 1 1-4h-2q-3-4-1-8l-1-8 1-5v-23l-2-2 3-4 3 2c1 2-1 20 1 26q2-7 1-14l1-7v-7l1-6v-18l1-4 10-2 6-2h9q1-6-5-8l-3 4-4-3 2-2-3-2 3-4-2-2 4-1 1 5h2v-5z"/><path fill="#2b78b7" d="m903 601-2-2-6-4c-2-1-7 3-7 5l1 4c3 11 5 13 5 25l12-3v-14z"/><path fill="#f5f6f6" d="m200 599-10-3q-4 3-9 2c0 3-2 13-1 15l4 3-4 2 4 6 5 3 14 5h2q-1-15 1-28l1-1z"/><path fill="#c5130f" d="M281 596h-1v26l-2 1h3z"/><path fill="#9dd527" d="m809 609-1-12-1 3h-8l-4 2v5c-2 3-8 3-9 7q0 5 2 9 5 1 6-5l5 2-1 4c5 0 10-10 11-15"/><path fill="#95cf20" d="M771 602q-9-3-18-2l-10-2q-6 10-7 21v18l1 4v-6c5 4 20 3 26 1l-1-4 1-2h15l6-1q-3 0-5-4l-5 1-1-4h-6l-1-3 1-1-4-2q2-8 8-14"/><path fill="#9ad325" d="m799 600-17-1-3 1 2 1q4 3 3 7c-1 8-15 6-21 8l4 2-1 1 1 3h6l1 4 5-1q2 4 5 4l7-1 7-4 1-4-5-2q-1 6-6 5-2-4-2-9c1-4 7-4 9-7v-5z"/><path d="m944 723 1-3h3v-40l-1-12h-3v-25l1-12-1-6v-25l-3-1q-1 5-4 9l2 6v35l1 16c-1 8-4 4-4 17l4 1v35z" class="B"/><path fill="#141313" d="m298 604-2-3-2 2-1-2h-2l-2 5v11l3 1c2 3-1 13 3 13 0-6-2-19 0-24z"/><path fill="#16170c" d="M763 616c6-2 20 0 21-8q1-4-3-7-6-1-10 1-6 6-8 14"/><path fill="#13160d" d="m304 603-6 1-3 3c-2 5 0 18 0 24l-1 11 1 5-1 9 1 9v18l1 6v12l2 6 5-2q-2-4-2-10h-1v-54c0-9-2-25 1-33l1-1z"/><path fill="#44a011" d="M304 705h3l1-3c-2-2-2-2-3-8l3-2c2-3 2-43 1-48q-3-4-4-9v-25l4-2-2-6-3 1-2 4v85h-1v3q0 6 2 10z"/><path fill="#f6f7f4" d="m401 604-2-2c-11 0-15 2-25 5l-3 9-7 23-2 5-1 5q8 0 8-8l2 1v7c-1 3-2 1-2 5h2v5h2l6-18 1-3c3 9 1 22 1 31h-1v9c7 3 9 0 16-2l-1-3 5-2c1-2-1-30 1-36z"/><path fill="#151711" d="M546 618v-16c-11-1-7 0-15 4-5 9-11 25-2 34q5 2 11-1l3-3c3-3 3-14 3-18"/><path fill="#25390a" d="M546 618h1l1-15-2-1z"/><path fill="#071933" d="m209 607-2-4-1 1v29h1z"/><path fill="#9ba6b4" d="M206 633v-29q-2 13-1 28h-2z"/><path fill="#e2efd5" d="m402 611-1-7v19h1zm-1 44v-20c-2 6 0 34-1 36l-5 2 1 3q4 0 5-4z"/><path fill="#04224b" d="M214 609v-3l-1 4h1zm-1 2q-3-1-4-4l-2 26h-1l-3-1-14-5-2 4h-4l10 4 5 3 6 2q2 8 1 17h-1c-4 0-21-8-27-10v7l27 11q2 9 1 18l5 3 3-1v-15l4 1 16 7 3-6-22-10h-1q-1-9 1-17l19 7q3-2 3-5l-22-10h-1z"/><path fill="#4bafd9" d="M243 617c-5-4-22-10-29-11v3l20 8 8 3h1z"/><path fill="#171516" d="M295 631c-4 0-1-10-3-13l-3-1v-11q-2 8-1 16l-6 2-1-1h-3l-34-14q3 5 2 12l4 2 1-1q7 0 12 4c7 1 13 6 21 6l4-1h1c3 9 1 57 1 70h-1q1 6 5 10l1-3 3-1-2-6v-12l-1-6v-18l-1-9 1-9-1-5z"/><path fill="#3fa013" d="m407 675 2-5-1-9v-27l1-6q2-12-1-22l-1 11v16l-1 6v35z"/><path fill="#4ea919" d="M301 692h1v-85l-1 1z"/><path fill="#25490a" d="M301 692v-84c-3 8-1 24-1 33v54h1z"/><path fill="#0272b3" d="m242 620-8-3-20-8v28l22 10 4 1h2z"/><path fill="#94ce29" d="M584 637c5 0 4-14 3-18l-2-5v-5l-1 4zm4 4-1-2h-3v3l1 5h1q0-4 2-6"/><path fill="#08386b" d="M214 610h-1v27h1z"/><path fill="#4c990f" d="M403 652c0-11 2-31-1-41v44h-1v17l1 3h1z"/><path fill="#767477" d="M924 628h1q1-8-1-16z"/><path fill="#8dbe29" d="M584 637v-24l-2 8c0 7-2 15 2 21z"/><path fill="#f5f6f2" d="m362 644-2 1-1-6-2-4c-2-6-2-16-7-21h-9l-6 2-10 2-1 4v18l-1 6v7l-1 7q1 7-1 14v18c7 4 13 0 20-3v-1q-1-11 1-21l1-19c2 3 2 3 3 10l5 13c5 4 10 1 14 0l5-2 1-5 2-5h-2v-5h-2c0-4 1-2 2-5v-7l-2-1q0 8-8 8z"/><path fill="#02244d" d="M246 621h-1l-2-4v32l-3-1-4-1q0 3-3 5l6 3 5-1 3 9-1 4 2 7c0 6-3 6-1 13l-3 1-1 8h-1l-1 3h-1l11 5v-16h3l26 10v-8l-4-1-7-3-17-7h-1v-17h2q9 2 17 6-1-4 1-6l-2-2-17-7h-2q-1-10 1-21v-6l-1-3z"/><path fill="#8dc527" d="M499 642h1c0-4 1-2 2-5v-5h-2v-8l1-4-2-2-1 18q-1 3 1 6"/><path fill="#6d7167" d="M158 619h-1v56h1z"/><path fill="#070903" d="M158 675h1c0-12 2-47-1-56z"/><path fill="#90cb2c" d="m697 652 2-1v-11l2-8-1-5v-8l-3 27z"/><path fill="#77a433" d="M736 637v-18q-2 9-1 18z"/><path fill="#033972" d="M243 620h-1v28h-2l3 1z"/><path fill="#50abd0" d="M263 626q-5-4-12-4v2l1 1 5 1z"/><path fill="#9ad522" d="M455 637q-4 4-8 1l-1-8q-2 2-2 5l-3 1-2-2q0-4 4-9l-3-4q-4 4-8 1l-2 1v32h1v-20l4 1v18q-2 3-4 2h-2v1q8 5 17 6h27q8 0 15-4v-8l1-5-1-9h-6l-5 1q-10 3-19-1z"/><path fill="#0b253e" d="m184 624-6-2-1 7 2 1 4 1h4l2-4z"/><path fill="#002e56" d="M251 624v-2l-1 1 1 3zm0 29v-21q-2 11-1 21z"/><path fill="#9bc978" d="M402 623h-1v32h1z"/><path fill="#05689b" d="m252 625-1-1v29h1z"/><path fill="#0370b4" d="m257 626-5-1v28l17 7 3-1q-3-5-2-10c0-9-2-6 1-16-4-4-10-3-14-7"/><path fill="#4cabd8" d="M263 626h-6c4 4 10 3 14 7l7 2 6-3c-8 0-14-5-21-6"/><path fill="#f4f7f1" d="M158 675h-1v-48l-2 1-2 16v15c0 3-3 9 0 12q4 4 4 9l1-2z"/><path fill="#1c260e" d="M571 658c2-2 1-27 0-31l-1 13q-1 9 1 18"/><path fill="#161a0f" d="m796 639-1-2-3 2-3-3 3-1v-2l-4-2 3-1v-2l-7 1-6 1-16 2 1 4q7 8 19 6z"/><path fill="#083654" d="m179 630-2-1q-2 9-1 18h1v-16z"/><path fill="#016dae" d="m183 631-4-1-2 1v16c6 2 23 10 27 10v-17l-6-2-5-3z"/><path fill="#85ad2d" d="m762 632 16-2h-15z"/><path fill="#55bff3" d="M288 634v-3l-4 1-6 3h1l2 1v36h-1v5q2 11 1 22v16h-1l4 1v-50c0-9-2-23 1-31z"/><path fill="#0e3155" d="M289 631h-1v70h1z"/><path fill="#0f0f12" d="M289 701h1c0-13 2-61-1-70z"/><path fill="#0173ab" d="m278 635-7-2c-3 10-1 7-1 16q-1 5 2 10l-3 1 2 2 9 3q1-16-1-30z"/><path fill="#284c0d" d="M414 633h-1v35h1z"/><path fill="#9ad224" d="m570 640-1-3-16-1-2-3v3h-8l-3 3-2 5c-1 3 1 4-2 7l4 1-1 4h3l3-2q-1 4 3 7h23v-3q-2-9-1-18"/><path fill="#055fa3" d="M289 701h-1v-67l-3 1v16q3 13 1 28l1 7-1 4v25h2l6-1v-3q-4-4-5-10"/><path fill="#3baae1" d="M280 672h1v-36l-2-1q2 14 1 30z"/><path fill="#1578bc" d="M285 651v-16c-3 8-1 22-1 31v50h1z"/><path fill="#96c330" d="M488 659c3-5 3-18 3-24q-5 0-9 2h6l1 9-1 5z"/><path fill="#98d221" d="M782 642q-12 2-19-6c-6 2-21 3-26-1v6q3 17 20 20 5 1 9-2l3 2-1 1h3l2-2c1-2-3-11-2-14 1-4 7-1 9-2z"/><path fill="#409414" d="M413 668v-32c-3 9 1 35-1 40l-3 2 3 3h1z"/><path fill="#283a0b" d="M477 638c-2-2-15-1-19-1q9 4 19 1"/><path fill="#05345c" d="M842 638v-1q-11 1-23-1v2z"/><path fill="#a1cd8c" d="M380 669h1c0-9 2-22-1-31l-1 3q2 13 1 28"/><path fill="#97d021" d="M616 639h-2q-5 5-11 3l-1 4-2-4h-7v3l-4-2 2-1-3-1q-2 2-2 6 6 14 20 15h22q9 1 11-8l2-16-9 1q-8 5-16 0"/><path fill="#91cd1e" d="M782 662c3 0 17-2 18-4l2-20-6 1-14 3-2 2c-2 1-8-2-9 2-1 3 3 12 2 14l-2 2zm-14 0 1-1-3-2q-4 3-9 2l4 1z"/><path fill="#95cf26" d="M542 656h-3l1-4-4-1c3-3 1-4 2-7l2-5q-6 3-11 1l-1 5h-3l-2-4-2 5-8 2-1 12-4-2v1l5 3q16 6 29-6"/><path fill="#213108" d="M632 639h-16q8 5 16 0"/><path fill="#161715" d="m890 656-9 6c-9 5-24 6-34 1l7-8v-3q0-10-9-13l-1 8 1 4-24 20-9 10q11-1 21 1l-2 4q3 2 2 5 0 6 4 8l9-6c3-2 6-9 9-10h12c13 0 29-9 38-18h-1l-1-5-3-1-4 3q-2-4-5-3z"/><path fill="#013d70" d="M204 657h1q1-9-1-17z"/><path fill="#459b12" d="M380 669q1-15-1-28l-6 18-2 5-1 5-5 2c-4 1-9 4-14 0l-5-13-2-4-1 14h-1v5l2-2-1 18h-2c-7 3-13 7-20 3v4h-2l-1 4 13-1 4 5-1 2 10-3 15-4 4-2 6-1 9-3c3-2 15-5 19-6 2-2 12-5 15-5v-1q-5 1-8-3h-1l-1-3-1-3q-1 4-5 4c-7 2-9 5-16 2zm23-4h2v-13h-2z"/><path fill="#023468" d="M214 662v-17q-2 8-1 17z"/><path fill="#016eaf" d="m233 652-19-7v17l22 10 4 1h1v-17l-2-1z"/><path fill="#0d0800" d="M817 646h26l1-1c-4 0-25-1-27 1"/><path fill="#439c17" d="M321 692v-18c-2-6 0-24-1-26l-3-2-3 4 2 2v23l-1 5 1 8q-2 4 1 8h4z"/><path fill="#83b535" d="M697 652v-6c-1 3-2 12-1 15h1z"/><path fill="#871" d="M843 646h-26v1h26z"/><path fill="#f3d806" d="M818 647h-1c-1 6-2 16-5 22q5 0 9 2l24-20-1-4h-2v1q-13 1-24-1"/><path fill="#fbe40f" d="M842 647h-24q11 2 24 1z"/><path fill="#5fa72f" d="M346 658c-1-7-1-7-3-10l-1 19v1h1l1-14zm-5 31h2l1-18-2 2v15h-1z"/><path fill="#01559f" d="M288 715h-2v-25l1-4-1-7q2-15-1-28v65z"/><path fill="#0c3144" d="M177 671v-17q-2 8-1 17z"/><path fill="#026dad" d="m204 665-27-11v17l27 12z"/><path fill="#012555" d="M242 696h1l1-8 3-1c-2-7 1-7 1-13l-2-7 1-4-3-9-5 1 2 1q2 9 1 18l-2-1-4-1-3 6 8 4z"/><path fill="#055fa4" d="m240 673 2 1q1-9-1-18v17z"/><path fill="#2d3c0f" d="M696 661v1h26l1-3-1 1q-12 2-25 1z"/><path fill="#99cf31" d="M722 660h-25v1q13 1 25-1"/><path fill="#046495" d="M253 662h-2v17h1q-1-9 1-17"/><path fill="#9dc936" d="M570 661h-22v1h19z"/><path fill="#2f410e" d="M676 661h-26q13 2 26 1z"/><path fill="#026fb2" d="M270 668q-8-4-17-6-2 8-1 17l17 7q6-4 0-9l3-2q1-3-2-6z"/><path fill="#002443" d="m280 665-9-3q-2 2-1 6v1l8 3h2z"/><path fill="#9acb30" d="M473 663h-27l6 1h16z"/><path fill="#3a4e12" d="M567 662h-19q10 2 19 1z"/><path fill="#8db634" d="M628 662h-22q11 2 22 1z"/><path fill="#87b133" d="M768 662h-7l3 1h14l4-1z"/><path fill="#121513" d="M692 666q3 7 11 4v-3c6 0 5 1 10 3q3-2 3-5c-10-3-15-3-24 1m30 4q3-2 3-6h-5z"/><path fill="#171714" d="M778 663h-14l-4 1q0 4 3 4l-5 4-3-3c-3-1-13-2-16-1v3q4 4 9 4l5 2 11 2-1 7c2 6 4 1 5 8h1q1-5 5-9l2-4c4-5 14-3 20-6h-2l-1-2 3-1-2-2q-4 2-9 1l-6 1-2-5z"/><path fill="#648923" d="M468 664h-16q8 2 16 1z"/><path fill="#013164" d="M205 683q1-9-1-18v18z"/><path fill="#b6da9b" d="M342 668v-1q-2 11-1 21h1z"/><path fill="#0173ab" d="m278 672-8-3q3 3 2 6l-3 2q6 5 0 9l7 3h2z"/><path fill="#f3da07" d="M821 671q-4-2-9-2c-3 3-12 6-16 6-6 3-16 1-20 6l-2 4q-4 4-5 9l2 1h21v1l-2 3-9 16-3 6-3 3 1 1 4-3 9-6v-1l19-13c4-4 18-14 23-16l2-4q-10-2-21-1z"/><path fill="#053666" d="m217 671-4-1v15l1 3v-16z"/><path fill="#02356c" d="m763 686 1-7-11-2-5-2q-5 0-9-4-4 0-7 3l-10 3v1q-13 1-26-1-6 0-11-3-4 3-9 3-9 2-19 1c12 13 38 20 55 14l6-1c3-1 11-6 14-6l8 4 5 1c3 1 12 6 15 3z"/><path fill="#e9eaea" d="M157 680q0-5-4-9v8zl2 4 3 1q1 2 3 2l-7-9z"/><path fill="#026dad" d="m233 678-16-7-3 1v16c5 2 17 6 20 9l6 2h1v-17z"/><path fill="#016dab" d="M280 672h-2v17h-2l4 1z"/><path fill="#48b1e7" d="M281 699q1-11-1-22v22z"/><path fill="#072844" d="M657 678q10 1 19-1h-19z"/><path fill="#07253d" d="M722 677h-26q13 2 26 1z"/><path d="M564 684c-7 2-19 2-26 0l-11 3q-11 2-20-3c-4-1-7-5-11-4l-4 2-6 1-10 2-5 1v1l-26-1c-2 0-14-2-15-1l-2 6-8 8-10 3q-9 4-19 6l-4 2-5 1-22 8-15 4-4 2-6 1-7 3h-22l-5 2q-10 5-21 5l-4 2 1 1-3 3-4-2 2 2-5 2 3 3-4 1-2-4c-6 0-6 3-8 7l-4 5v33l2 3-2 4h39v-10l-2-1v-6l2-1v-29q6 0 7-5l5 5c-4 12-2 34-2 47h8v-8l-2 2v-5l2 2v-30l-2 2q0-7 3-13l4-4v-3l5 1 4 9-2 8v12l-1 18c0 5 3 3 3 9h407c3-3-1-20 3-27q-4-5-9-7v-33l1-5c0-2-6-6-7-9l-3 4q-5-1-8-4l3-1-4-1q-9 1-17-1l-17-3-4-2-5-1-5-3-10-6-16-13q-19 3-37-2l-10-3-5 2-5 1q-5 3-11 2" class="H"/><path fill="#025999" d="m242 696-1-14v17z"/><path fill="#131513" d="m420 699 3-4-4-2q-2-4-2-9-3 1-5-2c-8 9-6 1-14 6l-1-1c-4 1-16 4-19 6l-2 4 7 2q5-2 11 0l2 2q3 1 5-2h5v2l4 1z"/><path fill="#242326" d="M471 686v-1c-7 0-18 2-25-2l-1 3 26 1z"/><path fill="#1f1e21" d="M564 684v-1q-13-1-26 1c7 2 19 2 26 0"/><path fill="#1d1f0f" d="M833 691q1-3-2-5c-5 2-19 12-23 16l7 1 1-3 2 4 4 1 3 3 1-1-1-1 2-4-2-4q0-6 8-7"/><path fill="#06659a" d="M254 688h-3v16l2 1c-2-2-1-13-1-16z"/><path fill="#026faf" d="m280 698-26-10-2 1c0 3-1 14 1 16l27 12 4-1-4-1z"/><path fill="#1a1a21" d="M837 699q-4-2-4-8-8 1-8 7l2 4-2 4 1 1z"/><path fill="#151616" d="m410 702-4-1v-2h-5q-2 3-5 2l-2-2h-11l-7-2 2-4-9 3-6 1-4 2-15 4-10 3c-3 2-13 5-16 5l-5-2q-5 0-9-4h-1l-5 2-3 1-1 3v3l-6 1-3 1h-1l-4 1-27-12-2-1-11-5-6-2-2 6-4 8h-5l3-3h-8l4 2-2 1 13 6 5 3 5 1 4 3 5 1 4 3 5 1 4 3 5 1 10 3q11 0 21-5l5-2h22l7-3 6-1 4-2 15-4 22-8 5-1 4-2q10-2 19-6"/><path fill="#b3a019" d="M792 696v-1h-21v1z"/><path fill="#121003" d="M792 696h-21c9 2 10 1 19 1v2z"/><path fill="#36a8e2" d="M281 699h-1v16h1z"/><path fill="#191b15" d="m825 708-3-3-4-1-2-4-1 3-7-1-19 13v1c5 2 8 9 11 9l15-10z"/><path d="M94 796v-27c-1-5-3-5-3-8v-43c0-6-4-10-2-16l-4 1v2q-2 11-1 22v49l1 15-2 5z" class="B"/><path fill="#f8f9fa" d="M884 745v-20l-1-5 1-5c-2-4-5-1-3-8l-2-2v5l-6 3 3 4v10q-1 14 1 28v1l-3 3 3 4c3 2 10-2 11-5q2-7-2-15z"/><path d="m764 722 3-7-16-3-5-2-5-1-5-2-5-1-9 4-16 2v1l4 1-3 1q3 4 8 4l3-4c1 3 7 7 7 9l-1 5v33q5 2 9 7c-4 7 0 24-3 27h14c0-8-3-20 4-26q2 2 6 1c4-2 1-6 1-10l2-4q-3-2-1-6h10v-2q3 2 5 0l-1-3q-5 2-9-1l-4-4c-2-4 4-16 7-19" class="G"/><path fill="#5f5e63" d="M706 712h-17q8 2 17 1z"/><path fill="#1c1c19" d="M800 725c-3 0-6-7-11-9l-9 6 8 3-4 1 5 2-3 7q8-3 14-10"/><path fill="#191a18" d="M775 724h-2l-2-4-1 4-1-4-3 4-2-2c-3 3-9 15-7 19l4 4q4 3 9 1l16-11 3-7-5-2 4-1-8-3-4 3z"/><path d="M176 796v-24l3-1 1 1 4-2v-23h-3l-1-20-5 1 1 14v2l-3 4v14l-2-4v5h-7q-1 17 1 33z" class="C"/><path fill="#f8f9f8" d="M251 796v-46l-4-8-2-8-6-3q-4 3-6 7c-3 5 2 10-4 15v14l-1 7 1 12-1 10z"/><path d="M323 796c0-5-3-4-3-9l1-18v-12l2-8-4-9-5-1v3l-4 4q-3 7-3 13l2-2v30l-2-2v5l2-2v8z" class="B"/><path d="M809 796v-20l1-4-2-3v-25l-8-3v14l1 6-1 5v9l3 9v12z" class="E"/><path d="M229 753q0-6-6-10l-4 2v40l-1 11h10l1-10-1-12 1-7z" class="B"/><path d="M301 796c0-13-2-35 2-47l-5-5q-1 5-7 5v29l-2 1v6l2 1v10zm-269 0v-1h-2c-1-3-3-10-2-13l3-5v-18l1-5q-1-5-6-7c-4-1-5 5-5 8v23l2 1v17z" class="C"/><path d="m788 796 1-6-1-7v-22l-2-2q-3-4-1-10l-4-1c-2 5-2 18-1 23l1 6v19z" class="E"/><path d="M155 796v-36l-2-4q-6-3-8 3v20l-1 6v11zm780 0c3-5 1-18 1-24q4 0 4-4l-6-5-5 2c-2 2-1 15-2 18l-4-1v14z" class="C"/></svg>
   <span class="sub">proxy cache dashboard</span></h1>
  <div id="meta"><span id="version"></span><span id="model"></span><span id="uptime"></span><span id="live">connecting&hellip;</span></div>
</header>
<main>
  <section class="filters">
    <span class="flbl">time</span>
    <select id="filter" class="fsel" aria-label="time range filter">
      <optgroup label="presets">
        <option value="30">30 seconds</option>
        <option value="60">1 minute</option>
        <option value="300" selected>5 minutes</option>
        <option value="900">15 minutes</option>
      </optgroup>
      <optgroup label="other">
        <option value="custom">custom time</option>
        <option value="all">all time</option>
      </optgroup>
    </select>
    <span id="custom-wrap" hidden>
      <input id="custom-secs" type="number" min="1" step="1" placeholder="seconds">
      <button type="button" id="custom-apply">apply</button>
    </span>
    <span class="flbl">backend</span>
    <select id="backend" class="fsel" aria-label="backend filter"><option value="">all</option></select>
    <span class="flbl">chart</span>
    <span class="seg" id="chartmode" aria-label="chart style">
      <button type="button" data-mode="bar" class="on">bars</button>
      <button type="button" data-mode="line">line</button>
    </span>
  </section>
  <section class="cards">
    <div class="card"><div class="lbl">requests</div><div class="v" id="c-req-v">&ndash;</div><div class="s" id="c-req-s"></div></div>
    <div class="card"><div class="lbl">success</div><div class="v" id="c-succ-v">&ndash;</div><div class="s" id="c-succ-s"></div></div>
    <div class="card"><div class="lbl">cache hits</div><div class="v" id="c-hit-v">&ndash;</div><div class="s" id="c-hit-s"></div></div>
    <div class="card"><div class="lbl">kv restores</div><div class="v" id="c-rest-v">&ndash;</div><div class="s" id="c-rest-s"></div></div>
    <div class="card"><div class="lbl">slots in flight</div><div class="v" id="c-slot-v">&ndash;</div><div class="s" id="c-slot-s"></div></div>
    <div class="card"><div class="lbl">coalesced groups</div><div class="v" id="c-grp-v">&ndash;</div><div class="s" id="c-grp-s"></div></div>
    <div class="card"><div class="lbl">request rate</div><div class="v" id="c-rate-v">&ndash;</div><div class="s" id="c-rate-s">req/s &middot; window avg</div></div>
    <div class="card"><div class="lbl">token rate</div><div class="v" id="c-tok-v">&ndash;</div><div class="s" id="c-tok-s">completion tok/s</div></div>
    <div class="card"><div class="lbl">kv meta files</div><div class="v" id="c-meta-v">&ndash;</div><div class="s" id="c-meta-s"></div></div>
    <div class="card"><div class="lbl">avg duration</div><div class="v" id="c-dur-v">&ndash;</div><div class="s">end to end</div></div>
    <div class="card"><div class="lbl">avg ttft</div><div class="v" id="c-ttft-v">&ndash;</div><div class="s">streaming only</div></div>
    <div class="card"><div class="lbl">avg gen rate</div><div class="v" id="c-gtps-v">&ndash;</div><div class="s">tok/s (backend)</div></div>
    <div class="card"><div class="lbl">avg cpu</div><div class="v" id="c-cpu-v">&ndash;</div><div class="s" id="c-cpu-s">proxy process</div></div>
    <div class="card"><div class="lbl">disk read</div><div class="v" id="c-dr-v">&ndash;</div><div class="s" id="c-dr-s">proxy process</div></div>
    <div class="card"><div class="lbl">disk write</div><div class="v" id="c-dw-v">&ndash;</div><div class="s" id="c-dw-s">proxy process</div></div>
    <div class="card"><div class="lbl">peak ram</div><div class="v" id="c-ram-v">&ndash;</div><div class="s" id="c-ram-s">proxy process</div></div>
  </section>
  <section class="tabs">
    <div class="tabbar" role="tablist">
      <button type="button" class="tabbtn on" data-tab="general" role="tab" aria-controls="tab-general">General</button>
      <button type="button" class="tabbtn" data-tab="backends" role="tab" aria-controls="tab-backends">Backends</button>
      <button type="button" class="tabbtn" data-tab="slots" role="tab" aria-controls="tab-slots">Slots</button>
      <button type="button" class="tabbtn" data-tab="recent" role="tab" aria-controls="tab-recent">Recent requests</button>
      <button type="button" class="tabbtn" data-tab="kv" role="tab" aria-controls="tab-kv">KV Cache</button>
    </div>
    <div class="tabpane" id="tab-general" role="tabpanel">
      <div class="generow">
        <section class="panel chartpanel">
          <h2>throughput</h2>
          <div class="chartrow">
            <div class="chartwrap"><div class="cap"><span>requests per bucket</span><span id="cap-req"></span></div><canvas id="chart-req"></canvas></div>
            <div class="chartwrap"><div class="cap"><span>completion tokens per bucket</span><span id="cap-tok"></span></div><canvas id="chart-tok"></canvas></div>
            <div class="chartwrap"><div class="cap"><span>cached (restored) prompt tokens per bucket</span><span id="cap-cached"></span></div><canvas id="chart-cached"></canvas></div>
          </div>
        </section>
        <section class="panel chartpanel">
          <h2>resources</h2>
          <div class="resgrid">
            <div class="chartwrap"><div class="cap"><span>cpu ms per bucket</span><span id="cap-cpu"></span></div><canvas id="chart-cpu"></canvas></div>
            <div class="chartwrap"><div class="cap"><span>peak ram (MB) per bucket</span><span id="cap-ram"></span></div><canvas id="chart-ram"></canvas></div>
            <div class="chartwrap"><div class="cap"><span>disk read (MB) per bucket</span><span id="cap-dr"></span></div><canvas id="chart-dr"></canvas></div>
            <div class="chartwrap"><div class="cap"><span>disk write (MB) per bucket</span><span id="cap-dw"></span></div><canvas id="chart-dw"></canvas></div>
          </div>
        </section>
      </div>
    </div>
    <div class="tabpane" id="tab-backends" role="tabpanel" hidden><section class="panel"><h2>backends</h2><div id="backends"></div></section></div>
    <div class="tabpane" id="tab-slots" role="tabpanel" hidden><section class="panel"><h2>slots</h2><div id="slots" class="slotgroups"></div></section></div>
    <div class="tabpane" id="tab-recent" role="tabpanel" hidden><section class="panel"><h2>recent requests</h2><div id="recent"></div></section></div>
    <div class="tabpane" id="tab-kv" role="tabpanel" hidden><section class="panel"><h2>kv cache &mdash; most restored keys</h2><div id="kv-cache"></div></section></div>
  </section>
</main>
<footer id="foot"></footer>
"##;
const PAGE_SCRIPT: &str = r##"
<script>
const REFRESH = __REFRESH_MS__;
const STATS = "__STATS_PATH__";
const $ = (id) => document.getElementById(id);
// Time filter: "30" | "60" | "300" | "900" | "custom" | "all". The
// selection scopes the cards, charts and recent table: every poll is
// sent to `{stats}?since=<unix seconds>` (`?since=0` = all time; with
// no `?since` the server returns only the trailing default window,
// which goes empty once the proxy idles past it).
let FILTER = "300";
let CUSTOM_SECS = 600;
// Backend filter: null = all backends (no filtering — every statistic
// includes all backends); a number = one backend index; "cached" = the
// records served from the result cache (they never touch a backend);
// "coalesced" = the coalesced followers (they joined an in-flight
// group and never touch a backend); "coalesced_groups" = the leaders
// and followers of the coalesced groups.
let BE = null;
// Chart style: "bar" (default — one bar per bucket) or "line" (a
// polyline through the per-bucket values with point dots); the chart
// switch in the filter bar re-renders every chart in the selected
// style (hover state is kept per chart).
let CHART_MODE = "bar";
function rangeSecs(){
  if(FILTER==="all") return null;
  if(FILTER==="custom") return CUSTOM_SECS;
  return parseInt(FILTER, 10);
}
function rangeLabel(){
  if(FILTER==="all") return "all time";
  if(FILTER==="custom") return "custom time (last "+CUSTOM_SECS+" s)";
  const m = {"30":"30 seconds","60":"1 minute","300":"5 minutes","900":"15 minutes"};
  return "last "+(m[FILTER] || FILTER+" s");
}
function statsUrl(){
  const q = [];
  if(FILTER==="all") q.push("since=0");
  else {
    const rs = rangeSecs();
    if(rs!=null) q.push("since="+Math.max(0, Math.floor(Date.now()/1000)-rs));
  }
  if(BE!=null) q.push("backend="+BE);
  return q.length ? STATS+"?"+q.join("&") : STATS;
}
// Runtime per-backend drain control: POST to the proxy's own operator
// endpoint (`/_control/backends/<i>/drain|resume`); on success re-poll
// immediately so the badge/button flips without waiting for the next tick.
async function beAction(i, act){
  const r = await fetch("/_control/backends/"+i+"/"+act, {method:"POST", cache:"no-store"});
  if(r.ok) poll();
}
// KV cache pin control: POST the row's full 64-hex key to the proxy's
// own operator endpoint (`/_control/meta/pin|unpin` — the flag is
// persisted in the key's meta file, survives proxy restarts, and excludes
// the entry from every cleanup path); on success re-poll immediately so
// the marker flips without waiting for the next tick. The normal path is
// prechecked at render time (a row whose meta file was cleaned up shows a
// DISABLED button, so this only runs while the entry exists); the error
// handling below covers the race where cleanup lands between the poll and
// the click (the server's message is surfaced in the alert) and any
// network failure (no unhandled promise rejection).
async function kvPin(key, pin){
  const verb = pin ? "pin" : "unpin";
  try {
    const r = await fetch(pin ? "/_control/meta/pin" : "/_control/meta/unpin", {method:"POST", cache:"no-store", headers:{"Content-Type":"application/json"}, body:JSON.stringify({key:key})});
    if(!r.ok){
      let msg = verb + " failed: HTTP " + r.status;
      try { const j = await r.json(); if(j && j.error) msg += " \u2014 " + j.error; } catch(e){}
      alert(msg); return;
    }
    poll();
  } catch(e){
    alert(verb + " failed: " + e);
  }
}
function fmtN(v){ return v==null ? "\u2013" : Math.round(v).toLocaleString(); }
function fmtDur(v){ if(v==null) return "\u2013"; if(v<1) return Math.round(v*1000)+" ms"; if(v<120) return v.toFixed(1)+" s"; if(v<7200) return Math.floor(v/60)+" m "+Math.round(v%60)+" s"; return Math.floor(v/3600)+" h "+Math.floor((v%3600)/60)+" m"; }
function fmtMB(v){ if(v==null) return "\u2013"; return (v/1048576).toFixed(2)+" MB"; }
// Suffix-less MB figure for the byte charts (the chart caption already
// carries the "(MB)" unit — keeps the on-bar figures short and uncluttered).
function fmtMBn(v){ if(v==null) return "\u2013"; return (v/1048576).toFixed(2); }
function fmtMs(v){ if(v==null) return "\u2013"; if(v<1000) return (v<10 ? v.toFixed(2) : v.toFixed(1))+" ms"; return (v/1000).toFixed(2)+" s"; }
function fmtUp(v){ if(v==null) return "\u2013"; const s=Math.floor(v); if(s<3600) return Math.floor(s/60)+" m "+(s%60)+" s"; if(s<86400) return Math.floor(s/3600)+" h "+Math.floor((s%3600)/60)+" m"; return Math.floor(s/86400)+" d "+Math.floor((s%86400)/3600)+" h"; }
function pct(v){ return v==null ? "\u2013" : (v*100).toFixed(1)+" %"; }
function card(id, v, s){ $(id+"-v").textContent=v; if(s!=null) $(id+"-s").textContent=s; }
function esc(s){ const d=document.createElement("span"); d.textContent=s==null?"":s; return d.innerHTML; }
function statusBadge(st){ const cls = st<400 ? "b-ok" : (st<500 ? "b-warn" : "b-err"); return '<span class="badge '+cls+'">'+st+'</span>'; }
// Re-align sparse buckets onto a gapless timeline (missing = zero).
// The synthesized zero buckets carry the percentile fields as null (no
// ticks to draw for a gap).
function fillSeries(buckets, bucketSecs){
  if(!buckets || !buckets.length) return [];
  const out = [];
  const first = buckets[0].t, last = buckets[buckets.length-1].t;
  for(let t=first; t<=last; t+=bucketSecs){
    let b = null;
    for(const x of buckets){ if(x.t===t){ b=x; break; } }
    out.push(b || {t:t, reqs:0, completions:0, cached_tokens:0, cpu_ms:0, disk_read_bytes:0, disk_write_bytes:0, ram_bytes:0, cpu_ms_p50:null, cpu_ms_p95:null, disk_read_p50:null, disk_read_p95:null, disk_write_p50:null, disk_write_p95:null, ram_p50:null, ram_p95:null});
  }
  return out;
}
// Per-bucket percentile overlay ticks (the resource charts): solid =
// p50, dashed = p95 of the per-request values (all-backend scope — the
// backend-filtered views carry no percentile fields and draw none).
const P50C = "#e6edf3", P95C = "#d29922", AGGC = "#a5d6ff";
// ---- shared hover tooltip (one element for all the charts) ---------------
let tip = null;
function ensureTip(){
  if(!tip){ tip = document.createElement("div"); tip.className = "bartip"; document.body.appendChild(tip); }
  return tip;
}
function fmtVal(v){ return v==null ? "\u2013" : Math.round(v).toLocaleString(); }
function showTip(cx, cy, label, time, val, color, extra){
  const el = ensureTip();
  let html = '<div class="tt-h"><span>'+esc(label)+'</span><span>'+esc(time)+'</span></div><div class="tt-v" style="color:'+color+'">'+esc(val)+'</div>';
  if(extra && extra.length){
    for(const ex of extra){ html += '<div class="tt-x" style="color:'+ex[1]+'">'+esc(ex[0])+'</div>'; }
  }
  el.innerHTML = html;
  el.style.display = "block";
  const r = el.getBoundingClientRect(), pad = 14;
  let left = cx + pad, top = cy - r.height - pad;
  if(left + r.width > window.innerWidth - 4) left = cx - r.width - pad;
  if(left < 4) left = 4;
  if(top < 4) top = cy + pad;
  if(top + r.height > window.innerHeight - 4) top = window.innerHeight - r.height - 4;
  el.style.left = left + "px";
  el.style.top = top + "px";
}
function hideTip(){ if(tip) tip.style.display = "none"; }

// Draw one bar chart. `series` are aligned bucket objects ({t, reqs,
// completions, cached_tokens, cpu_ms, disk_read_bytes, disk_write_bytes,
// ram_bytes, and — all-backend scope only — the per-request resource
// `p50`/`p95` fields}); `key` picks the field to plot,
// `label`/`color` feed the on-bar figures and the hover tooltip, `fmt`
// formats the figures and tooltip value (default `fmtVal`; the byte
// charts pass `fmtMBn` so the figures read as plain MB numbers — the
// caption carries the unit), `hl` is the
// currently hovered bar index (-1 for none), and `p50Key`/`p95Key` (the
// resource charts) name the point fields of the per-request percentile
// overlay: when the points carry them, each bar gets a solid p50 tick
// and a dashed p95 tick at the per-request value (plus a small legend
// right-aligned in the top strip, which reserves a blank row below it so
// the bar figures can never overlap the legend text),
// and the tooltip lists them on one line ("p50 X / p95 Y"). Each legend
// item is clickable and toggles its related lines (hidden items are
// drawn faded and dropped from the scale). `ovP50`/`ovP95`
// per-request percentile values (all scopes — the points' fields carry
// the scope's own histogram) — when not null they are drawn as
// full-width lines across the whole plot (solid p50 / dashed p95) and
// listed in the legend. `agP50`/`agP95` are the window-wide p50/p95 of
// the drawn per-bucket aggregate values (the bars themselves) — when
// not null they are drawn as a second full-width line pair (solid p50 /
// dashed p95, in the bars color) and the two-row legend carries the bars
// pair ("bars p50" / "bars p95" + "bars X / Y") on its second row (the
// per-request "p50" / "p95" pair sits on the first). The figure of each bar is
// drawn on top of it; an adaptive stride skips labels when buckets are dense
// so the figures never overlap. Chart geometry is cached on the canvas
// (cv._chart) so the hover handlers can re-render on mousemove.
function drawBars(cv, series, key, label, color, hl, fmt, p50Key, p95Key, ovP50, ovP95, agP50, agP95, showTotal){ fmt = fmt || fmtVal;
  const dpr = window.devicePixelRatio || 1;
  const w = cv.clientWidth || 700, h = cv.clientHeight || 132;
  cv.width = w*dpr; cv.height = h*dpr;
  const ctx = cv.getContext("2d");
  ctx.setTransform(1,0,0,1,0,0);
  ctx.scale(dpr,dpr);
  ctx.clearRect(0,0,w,h);
  const values = (series||[]).map(b => (b==null || b[key]==null ? 0 : b[key]));
  // The per-bucket percentile ticks: p50/p95 of the per-request values,
  // read from the point fields named by p50Key/p95Key (null when the
  // view doesn't track percentiles — the backend-filtered ones — or the
  // bucket has no data for the metric).
  const p50s = p50Key ? (series||[]).map(b => (b==null || b[p50Key]==null ? null : b[p50Key])) : null;
  const p95s = p95Key ? (series||[]).map(b => (b==null || b[p95Key]==null ? null : b[p95Key])) : null;
  // The window-wide percentile values (all scopes) — full-width lines
  // across the whole plot; agP50/agP95 are the p50/p95 of the drawn
  // per-bucket aggregate values (the bars themselves) — the second
  // line pair.
  ovP50 = ovP50==null ? null : ovP50;
  ovP95 = ovP95==null ? null : ovP95;
  agP50 = agP50==null ? null : agP50;
  agP95 = agP95==null ? null : agP95;
  // Legend toggle state: clicking a legend item hides its related lines
  // (persisted on cv._chart across redraws and data updates).
  const hide = (cv._chart && cv._chart.hide) || {};
  const hasPct = !!(p50s && p50s.some(v=>v!=null)) || !!(p95s && p95s.some(v=>v!=null));
  const hasAgg = (agP50||0)>0 || (agP95||0)>0;
  const n = values.length;
  if(!n){ ctx.fillStyle="#8b949e"; ctx.font="11px sans-serif"; ctx.fillText("no traffic yet", 2, 14); cv._chart = null; return; }
  let max = 1;
  for(const v of values){ if(v>max) max=v; }
  // A per-request value never exceeds its bucket's sum (peak for RAM),
  // but fold the visible ticks into the scale anyway so they can never
  // draw outside the plot (hidden ones are dropped, so hiding a high
  // line brings the bars back into view).
  if(!hide.p50 && p50s){ for(const v of p50s){ if(v!=null && v>max) max=v; } }
  if(!hide.p95 && p95s){ for(const v of p95s){ if(v!=null && v>max) max=v; } }
  // An overall p95 can sit above every per-bucket p95 (a small bucket of
  // large values) — fold the visible lines into the scale as well.
  if(!hide.p50 && ovP50!=null && ovP50>max) max=ovP50;
  if(!hide.p95 && ovP95!=null && ovP95>max) max=ovP95;
  if(!hide.barsP50 && agP50!=null && agP50>max) max=agP50;
  if(!hide.barsP95 && agP95!=null && agP95>max) max=agP95;
  const bw = w/n, baseY = h-5;
  // The percentile legend (below) sits in the top strip on up to two rows
  // (row 1: the per-request p50/p95 pair; row 2: the drawn-bars p50/p95
  // pair), each right-aligned. Push the plot down one 16px row per legend
  // row so the figure of the tallest bar (drawn 4px above its top) always
  // keeps a blank row clear of the legend text instead of overlapping it.
  const legendRows = (hasPct?1:0) + (hasAgg?1:0),
        padTop = 24 + legendRows*16, maxH = Math.max(10, baseY-padTop);
  ctx.font = "700 11px sans-serif";
  const charW = Math.max(4, ctx.measureText("0").width);
  const stride = Math.max(1, Math.ceil((String(max).length*charW + 6) / bw));
  const lineMode = CHART_MODE === "line";
  values.forEach((v,i)=>{
    const bh = v>0 ? Math.max(2, Math.round((v/max)*maxH)) : 0;
    const x = i*bw+1, bwid = Math.max(1, bw-2);
    const hov = (i===hl);
    if(!lineMode){
      ctx.fillStyle = color;
      ctx.fillRect(x, baseY-bh, bwid, bh);
      if(hov && bh>0){ ctx.save(); ctx.globalAlpha=.28; ctx.fillStyle="#ffffff"; ctx.fillRect(x, baseY-bh, bwid, bh); ctx.restore(); }
      if(hasPct){
      // a solid p50 / dashed p95 tick across the bar at the per-request
      // value (skipped for buckets without data for the metric)
      const tick = (val, col, dash)=>{
        if(val==null || val<=0) return;
        const ty = baseY - Math.max(2, Math.round((val/max)*maxH));
        ctx.save(); ctx.strokeStyle=col; ctx.lineWidth=2; ctx.setLineDash(dash);
        ctx.beginPath(); ctx.moveTo(x+.5, ty+.5); ctx.lineTo(x+bwid-.5, ty+.5); ctx.stroke();
        ctx.restore();
      };
      if(!hide.p50) tick(p50s ? p50s[i] : null, P50C, []);
      if(!hide.p95) tick(p95s ? p95s[i] : null, P95C, [3,2]);
      }
    }
    if((i % stride === 0 && v>0) || hov){
      const txt = fmt(v);
      ctx.font = "700 11px sans-serif";
      const tw = ctx.measureText(txt).width;
      const lx = Math.max(1, Math.min(w-tw-1, x + bwid/2 - tw/2));
      ctx.fillStyle = hov ? "#ffffff" : "#e6edf3";
      // bar mode: the figure sits 4px above the bar top; line mode:
      // 4px above the point (the value's y on the line)
      ctx.fillText(txt, lx, lineMode ? baseY-(v>0?(v/max)*maxH:0)-4 : baseY-bh-4);
    }
  });
  if(lineMode){
    // Line mode: a polyline through the per-bucket values (points at
    // each bucket's centre) with a dot per point while the buckets are
    // sparse enough to stay readable (the per-bar percentile ticks are
    // skipped — the window-wide percentile lines below still apply).
    ctx.strokeStyle = color; ctx.lineWidth = 1.5; ctx.lineJoin = "round";
    ctx.beginPath();
    values.forEach((v,i)=>{
      const x = i*bw + bw/2, y = baseY - (v>0 ? (v/max)*maxH : 0);
      if(i===0) ctx.moveTo(x,y); else ctx.lineTo(x,y);
    });
    ctx.stroke();
    if(bw >= 6){
      ctx.fillStyle = color;
      values.forEach((v,i)=>{
        const x = i*bw + bw/2, y = baseY - (v>0 ? (v/max)*maxH : 0);
        ctx.beginPath(); ctx.arc(x, y, 2, 0, Math.PI*2); ctx.fill();
      });
    }
  }
  if(ovP50!=null || ovP95!=null){
    // The window-wide percentile lines: full-width across the whole plot
    // (unlike the per-bar ticks) at the p50/p95 of every request in the
    // window (values of 0 or below are skipped, like the ticks).
    const line = (val, col, dash)=>{
      if(val==null || val<=0) return;
      const y = baseY - Math.max(2, Math.round((val/max)*maxH));
      ctx.save(); ctx.strokeStyle=col; ctx.lineWidth=1.5; ctx.setLineDash(dash);
      ctx.beginPath(); ctx.moveTo(0,y); ctx.lineTo(w,y); ctx.stroke();
      ctx.restore();
    };
    if(!hide.p50) line(ovP50, P50C, []);
    if(!hide.p95) line(ovP95, P95C, [3,2]);
  }
  if(agP50!=null || agP95!=null){
    // The p50/p95 of the drawn per-bucket aggregate values (the bars
    // themselves — sums, per-bucket peak for RAM) — the second
    // full-width line pair, so it reads against the bar heights
    // (values of 0 or below are skipped, like the lines above).
    const agline = (val, dash)=>{
      if(val==null || val<=0) return;
      const y = baseY - Math.max(2, Math.round((val/max)*maxH));
      ctx.save(); ctx.strokeStyle=AGGC; ctx.lineWidth=1.5; ctx.setLineDash(dash);
      ctx.beginPath(); ctx.moveTo(0,y); ctx.lineTo(w,y); ctx.stroke();
      ctx.restore();
    };
    if(!hide.barsP50) agline(agP50, []);
    if(!hide.barsP95) agline(agP95, [6,3]);
  }
  if(hl!=null && hl>=0 && hl<n){
    const v = values[hl], bh = v>0 ? Math.max(2, Math.round((v/max)*maxH)) : 0;
    if(lineMode){
      // line mode: a dashed guide through the bucket centre plus a
      // filled ring on the hovered point
      const x = hl*bw + bw/2, y = baseY - (v>0 ? (v/max)*maxH : 0);
      ctx.strokeStyle = "#e6edf3"; ctx.lineWidth = 1; ctx.setLineDash([3,3]);
      ctx.beginPath(); ctx.moveTo(x+.5, padTop-6); ctx.lineTo(x+.5, baseY); ctx.stroke();
      ctx.setLineDash([]);
      ctx.fillStyle = "#e6edf3";
      ctx.beginPath(); ctx.arc(x, y, 3.5, 0, Math.PI*2); ctx.fill();
    } else {
      const x = hl*bw+1, bwid = Math.max(1, bw-2);
      ctx.strokeStyle = "#e6edf3"; ctx.lineWidth = 1;
      if(bh>0) ctx.strokeRect(x+.5, baseY-bh+.5, bwid-1, bh-1);
      else { ctx.fillStyle="#e6edf3"; ctx.fillRect(x, baseY-1, bwid, 1); }
    }
  }
  ctx.font = "700 11px sans-serif";
  ctx.fillStyle = "#e6edf3";
  // The additive charts (cpu ms, disk read, disk write) also carry the
  // window total — the sum of the drawn per-bucket values — right of the
  // max; the non-additive charts (request count, token sums, peak RAM)
  // keep the max alone.
  const tot = values.reduce((s, v) => s + v, 0);
  ctx.fillText(showTotal ? "max "+fmt(max)+" \u00b7 total "+fmt(tot) : "max "+fmt(max), 2, 12);
  let legItems = [];
  if(hasPct || hasAgg){
    // legend for the percentile overlays, right-aligned in the top strip on
    // up to TWO rows (solid = p50, dashed = p95; "all X / Y" = the
    // window-wide per-request values drawn as full-width lines across the
    // plot; "bars X / Y" = the p50/p95 of the drawn per-bucket aggregate
    // values — the second line pair). Row 1 carries the per-request pair
    // ("p50" / "p95"); row 2 carries the bars pair ("bars p50" / "bars
    // p95"). Each row right-aligns independently, so the wide trailing
    // values never crowd the "max" figure on the left, and the plot (see
    // padTop) is pushed below both rows. Each item is clickable: it
    // toggles the related lines (hidden items are drawn faded and dropped
    // from the scale).
    ctx.font = "700 10px sans-serif";
    const SW = 11, G1 = 6, G2 = 12, ROWH = 16;
    const wTxt = t => ctx.measureText(t).width;
    const allTxt = (ovP50>0 || ovP95>0)
      ? "all "+fmt(ovP50||0)+" / "+fmt(ovP95||0) : "";
    const barsTxt = "bars "+fmt(agP50||0)+" / "+fmt(agP95||0);
    // [toggle key, swatch color, dash, label, trailing text]
    const items = [];
    if(hasPct){
      items.push(["p50", P50C, [], "p50", ""]);
      items.push(["p95", P95C, [3,2], "p95", allTxt]);
    }
    if(hasAgg){
      items.push(["barsP50", AGGC, [], "bars p50", ""]);
      items.push(["barsP95", AGGC, [6,3], "bars p95", barsTxt]);
    }
    // the per-request pair (keys not starting with "b") sits on row 1, the
    // bars pair on row 2; each row is right-aligned on its own.
    const rowOf = it => (it[0].charAt(0)==="b" ? 1 : 0);
    const rowW = [0, 0];
    for(const it of items){
      rowW[rowOf(it)] += SW+G1+wTxt(it[3]) + (it[4] ? G2+wTxt(it[4]) : 0) + G2;
    }
    ctx.lineWidth = 2; ctx.fillStyle = "#c9d1d9";
    for(let r=0; r<2; r++){
      const yBase = 12 + r*ROWH;   // text baseline: row 1 -> 12, row 2 -> 28
      let lx = Math.max(2, w - rowW[r] - 6);
      for(const it of items){
        if(rowOf(it)!==r) continue;
        ctx.save(); ctx.globalAlpha = hide[it[0]] ? .35 : 1;
        ctx.strokeStyle = it[1]; ctx.setLineDash(it[2]);
        ctx.beginPath(); ctx.moveTo(lx, yBase-3); ctx.lineTo(lx+SW, yBase-3); ctx.stroke();
        ctx.setLineDash([]);
        ctx.fillText(it[3], lx+SW+G1, yBase);
        ctx.restore();
        legItems.push({k: it[0], x: lx, y: yBase-10, w: SW+G1+wTxt(it[3]), h: 14});
        lx += SW+G1+wTxt(it[3]);
        if(it[4]){ ctx.fillText(it[4], lx+G2, yBase); lx += G2+wTxt(it[4]); }
        lx += G2;
      }
    }
  }
  ctx.strokeStyle = "#30363d";
  ctx.beginPath(); ctx.moveTo(0,h-3.5); ctx.lineTo(w,h-3.5); ctx.stroke();
  cv._chart = { series, key, label, color, w, h, bw, baseY, maxH, max, hl: hl==null?-1:hl, fmt, p50Key: p50Key||null, p95Key: p95Key||null, ovP50, ovP95, agP50, agP95, showTotal: !!showTotal, hide: hide, legItems: legItems };
}
function redrawChart(cv){
  const c = cv._chart;
  if(!c) return;
  drawBars(cv, c.series, c.key, c.label, c.color, c.hl, c.fmt, c.p50Key, c.p95Key, c.ovP50, c.ovP95, c.agP50, c.agP95, c.showTotal);
}
// Wire up hover + tooltip and the clickable legend on a chart canvas
// (call once per canvas).
function attachChart(cv){
  cv.addEventListener("mousemove", e=>{
    const c = cv._chart;
    if(!c || !c.series.length){ hideTip(); cv.style.cursor = "default"; return; }
    const rect = cv.getBoundingClientRect();
    const x = e.clientX - rect.left, y = e.clientY - rect.top;
    // legend items are clickable (they toggle their related lines)
    cv.style.cursor = (c.legItems||[]).some(li=>x>=li.x && x<=li.x+li.w && y>=li.y && y<=li.y+li.h) ? "pointer" : "default";
    let i = Math.floor(x / c.bw);
    if(i<0 || i>=c.series.length){ hideTip(); if(c.hl!==-1){ c.hl=-1; redrawChart(cv); } return; }
    if(i!==c.hl){ c.hl = i; redrawChart(cv); }
    const b = c.series[i];
    const val = (b==null || b[c.key]==null) ? 0 : b[c.key];
    // the per-request percentile values of the bucket (the resource
    // charts, all-backend scope) — one combined "p50 X / p95 Y" line
    const extra = [];
    if(c.p50Key || c.p95Key){
      const parts = [];
      if(c.p50Key && b[c.p50Key]!=null) parts.push("p50 "+(c.fmt||fmtVal)(b[c.p50Key]));
      if(c.p95Key && b[c.p95Key]!=null) parts.push("p95 "+(c.fmt||fmtVal)(b[c.p95Key]));
      if(parts.length) extra.push([parts.join(" / "), P50C]);
    }
    showTip(e.clientX, e.clientY, c.label, new Date(b.t*1000).toLocaleTimeString(), (c.fmt || fmtVal)(val), c.color, extra);
  });
  cv.addEventListener("mouseleave", ()=>{
    hideTip();
    cv.style.cursor = "default";
    const c = cv._chart;
    if(c && c.hl!==-1){ c.hl=-1; redrawChart(cv); }
  });
  // Clicking a legend item toggles the related lines (the item is drawn
  // faded while hidden and its values are dropped from the scale).
  cv.addEventListener("click", e=>{
    const c = cv._chart;
    if(!c || !c.legItems || !c.legItems.length) return;
    const rect = cv.getBoundingClientRect();
    const x = e.clientX - rect.left, y = e.clientY - rect.top;
    for(const li of c.legItems){
      if(x>=li.x && x<=li.x+li.w && y>=li.y && y<=li.y+li.h){
        if(!c.hide) c.hide = {};
        c.hide[li.k] = !c.hide[li.k];
        redrawChart(cv);
        return;
      }
    }
  });
}
// Keep the backend filter's options in sync with the proxy's backend
// list (rebuild only when the list changes; preserve a still-valid
// selection and keep the BE state in step with the dropdown). A
// deep-linked ?backend= param on the page's own URL seeds the first
// build (the options don't exist yet when the URL is read).
let DEEP_BE = (function(){
  const be = new URLSearchParams(location.search).get("backend");
  return be!==null && be!=="" && (be==="cached" || be==="coalesced" || be==="coalesced_groups" || /^\d+$/.test(be)) ? be : null;
})();
function renderBackendSel(p){
  const sel = $("backend");
  const list = p.backends || [];
  const sig = list.map(b=>b.url).join("\u0001");
  if(sig !== sel._sig){
    sel._sig = sig;
    let cur = sel.value;
    if(cur==="" && DEEP_BE!==null){ cur = DEEP_BE; DEEP_BE = null; }
    sel.innerHTML = '<option value="">all</option>' +
      list.map((b,i)=>'<option value="'+i+'">backend '+i+' \u00b7 '+esc(b.url)+'</option>').join("") +
      '<option value="cached">cached results \u00b7 no backend</option>' +
      '<option value="coalesced">coalesced followers \u00b7 no backend</option>' +
      '<option value="coalesced_groups">coalesced groups \u00b7 leader + followers</option>';
    const valid = cur==="" || cur==="cached" || cur==="coalesced" || cur==="coalesced_groups" || parseInt(cur,10) < list.length;
    sel.value = valid ? cur : "";
    BE = sel.value==="" ? null : (["cached","coalesced","coalesced_groups"].indexOf(sel.value)>=0 ? sel.value : parseInt(sel.value, 10));
  }
}
function render(d){
  const p=d.proxy, s=d.series;
  renderBackendSel(p);
  // The selection scopes the cards/charts: with `?since` the payload
  // carries `range.counters` for the selected range (fall back to the
  // lifetime counters only if the server predates the range endpoint).
  const ranged = d.range != null;
  const c = ranged ? d.range.counters : d.counters;
  const secs = ranged ? (rangeSecs()==null ? Math.max(1, Math.floor(d.uptime_secs)||1) : Math.max(1, rangeSecs())) : Math.max(1, d.window_secs);
  $("version").textContent = "v"+d.version;
  $("model").textContent = d.model;
  $("uptime").textContent = "up "+fmtUp(d.uptime_secs);
  card("c-req", fmtN(c.total), "ok "+fmtN(c.ok)+" \u00b7 4xx "+fmtN(c.client_errors)+" \u00b7 5xx "+fmtN(c.server_errors));
  card("c-succ", pct(c.success_rate), "errors "+fmtN(c.client_errors+c.server_errors));
  card("c-hit", pct(c.cache_hit_rate), "hits "+fmtN(c.cache_hits)+" of "+fmtN(c.total));
  card("c-rest", fmtN(c.restored), "cached tokens "+fmtN(c.tokens.cached));
  card("c-slot", p.in_flight+" / "+p.total_slots, "held / total slots");
  card("c-grp", p.active_groups, "coalesce "+(p.coalesce_requests?"on":"off")+" \u00b7 followers "+fmtN(c.coalesced_followers));
  const rps = ranged ? c.total/secs : s.req_per_sec;
  const tps = ranged ? c.tokens.completion/secs : s.tok_per_sec;
  card("c-rate", rps.toFixed(2), "req/s \u00b7 "+rangeLabel());
  card("c-tok", tps.toFixed(1), "completion tok/s \u00b7 "+rangeLabel());
  card("c-meta", p.meta_files, p.meta_max>0 ? "lru max "+p.meta_max : "unlimited");
  card("c-dur", fmtDur(c.avg_duration_secs));
  card("c-ttft", c.avg_ttft_ms==null ? "\u2013" : Math.round(c.avg_ttft_ms)+" ms");
  card("c-gtps", c.avg_gen_tps==null ? "\u2013" : c.avg_gen_tps.toFixed(1));
  const res = c.resources || {};
  card("c-cpu", fmtMs(res.avg_cpu_ms), "total "+fmtMs(res.cpu_ms)+" \u00b7 proxy process");
  card("c-dr", fmtMB(res.disk_read_bytes), "total \u00b7 "+rangeLabel());
  card("c-dw", fmtMB(res.disk_write_bytes), "total \u00b7 "+rangeLabel());
  card("c-ram", fmtMB(res.ram_max_bytes), "max \u00b7 "+rangeLabel());
  const series = fillSeries(s.buckets, s.bucket_secs);
  // The per-request p50/p95 of each metric (completion tokens; cached
  // prompt tokens — a request that restored nothing counts as 0) is
  // overlaid on the token charts and of each resource metric on the
  // resource charts — per scope (the filtered views' points carry
  // their scope's own fields, null where the scope has no data in the
  // bucket). The window-wide p50/p95 of the selected scope's requests
  // is drawn as a full-width line pair ("all"), and the p50/p95 of
  // the drawn per-bucket aggregate values (the bars themselves) as a
  // second full-width line pair ("bars"). The request-count chart has
  // no per-request scalar, so it stays plain bars.
  const ov = s.pct_overall || null;
  const ag = s.pct_overall_agg || null;
  drawBars($("chart-req"), series, "reqs", "requests", "#58a6ff", -1);
  drawBars($("chart-tok"), series, "completions", "completion tokens", "#3fb950", -1, fmtVal, "completion_tokens_p50", "completion_tokens_p95", ov ? ov.completion_tokens_p50 : null, ov ? ov.completion_tokens_p95 : null, ag ? ag.completion_tokens_p50 : null, ag ? ag.completion_tokens_p95 : null);
  drawBars($("chart-cached"), series, "cached_tokens", "cached tokens", "#d29922", -1, fmtVal, "cached_tokens_p50", "cached_tokens_p95", ov ? ov.cached_tokens_p50 : null, ov ? ov.cached_tokens_p95 : null, ag ? ag.cached_tokens_p50 : null, ag ? ag.cached_tokens_p95 : null);
  drawBars($("chart-cpu"), series, "cpu_ms", "cpu ms", "#bc8cff", -1, fmtVal, "cpu_ms_p50", "cpu_ms_p95", ov ? ov.cpu_ms_p50 : null, ov ? ov.cpu_ms_p95 : null, ag ? ag.cpu_ms_p50 : null, ag ? ag.cpu_ms_p95 : null, true);
  drawBars($("chart-dr"), series, "disk_read_bytes", "disk read (MB)", "#39c5cf", -1, fmtMBn, "disk_read_p50", "disk_read_p95", ov ? ov.disk_read_p50 : null, ov ? ov.disk_read_p95 : null, ag ? ag.disk_read_p50 : null, ag ? ag.disk_read_p95 : null, true);
  drawBars($("chart-dw"), series, "disk_write_bytes", "disk write (MB)", "#db61a2", -1, fmtMBn, "disk_write_p50", "disk_write_p95", ov ? ov.disk_write_p50 : null, ov ? ov.disk_write_p95 : null, ag ? ag.disk_write_p50 : null, ag ? ag.disk_write_p95 : null, true);
  drawBars($("chart-ram"), series, "ram_bytes", "peak ram (MB)", "#f85149", -1, fmtMBn, "ram_p50", "ram_p95", ov ? ov.ram_p50 : null, ov ? ov.ram_p95 : null, ag ? ag.ram_p50 : null, ag ? ag.ram_p95 : null);
  const span = series.length ? series.length*s.bucket_secs : 0;
  const spanLabel = span ? (ranged ? rangeLabel() : span+" s window")+" \u00b7 "+s.bucket_secs+" s buckets" : "";
  $("cap-req").textContent = spanLabel;
  $("cap-tok").textContent = spanLabel;
  $("cap-cached").textContent = spanLabel;
  $("cap-cpu").textContent = spanLabel;
  $("cap-dr").textContent = spanLabel;
  $("cap-dw").textContent = spanLabel;
  $("cap-ram").textContent = spanLabel;
  let bt = "<table><tr><th>url</th><th>model</th><th>role</th><th>pools</th><th>state</th><th>cooldown</th><th>fail streak</th><th>slots</th><th>action</th></tr>";
  p.backends.forEach((b,i)=>{
    const st = b.drained ? '<span class="badge b-warn">DRAINED</span>' : (b.down ? '<span class="badge b-err">DOWN</span>' : '<span class="badge b-ok">UP</span>');
    // PD role badge: the specialized roles (prefill/decode) in the accent
    // color, the general-purpose `both` default dimmed.
    const role = b.role || "both";
    const roleB = '<span class="badge '+(role==="both"?"b-dim":"b-acc")+'" title="PD role \u2014 which PD pool(s) this backend is tagged for (prefill | decode | both)">'+esc(role)+'</span>';
    // PD pool membership, derived with the slot manager's pool gate (the
    // role allows the phase AND kv_cache): a kv_cache=false backend is
    // excluded from both pools - reachable only on the fused/fallback path.
    const pools = b.kv_cache===false
      ? '<span class="badge b-dim" title="kv_cache=false \u2014 excluded from both PD pools; reachable only on the fused/fallback path">fused/fallback only</span>'
      : (role==="prefill" ? "prefill" : role==="decode" ? "decode" : "prefill + decode");
    const act = b.drained
      ? '<button type="button" class="bebtn resume" title="Clear the drain and re-join this backend: one GET /v1/models now \u2014 if it answers it re-joins immediately, otherwise the 1 s probe keeps checking until it does" onclick="beAction('+i+',\'resume\')">Resume</button>'
      : '<button type="button" class="bebtn drain" title="Take this backend out of rotation: no new request is assigned to it (in-flight requests finish normally). Hit Resume to re-join" onclick="beAction('+i+',\'drain\')">Drain</button>';
    bt += "<tr><td>"+esc(b.url)+"</td><td>"+esc(b.model_id||"\u2013")+"</td><td>"+roleB+"</td><td>"+pools+"</td><td>"+st+"</td><td>"+(b.cooldown_secs>0 ? b.cooldown_secs.toFixed(0)+" s" : "\u2013")+"</td><td>"+(b.failure_streak||"\u2013")+"</td><td>"+b.busy_slots+" / "+b.n_slots+"</td><td>"+act+"</td></tr>";
  });
  bt += "</table>";
  $("backends").innerHTML = bt;
  let sl = "";
  {
    // Group the slot cells under their parent backend: one row per backend
    // (label = "backend <i> · <url>") followed by that backend's slots.
    const cellsByBe = {};
    p.slots.forEach(g=>{
      const be = p.backends[g.be];
      const down = be && be.down;
      const cls = down ? "slot down" : (g.busy ? "slot busy" : "slot");
      const age = g.last_used_secs==null ? "never used" : ("used "+Math.round(g.last_used_secs)+" s ago");
      cellsByBe[g.be] = (cellsByBe[g.be]||"") + '<div class="'+cls+'" title="backend '+g.be+" slot "+g.slot+" \u00b7 "+(g.busy?"busy":"idle")+" \u00b7 "+age+'">'+g.slot+'</div>';
    });
    const beIdx = [...new Set(p.backends.map((b,i)=>i).concat(Object.keys(cellsByBe).map(Number)))].sort((a,b)=>a-b);
    beIdx.forEach(i=>{
      const b = p.backends[i];
      const label = b ? "backend "+i+" \u00b7 "+esc(b.url) : "backend "+i;
      sl += '<div class="slotgroup"><div class="slotlabel" title="'+(b?esc(b.url):"")+'">'+label+'</div><div class="slots">'+(cellsByBe[i]||"")+'</div></div>';
    });
  }
  $("slots").innerHTML = sl || '<div class="empty">no slots</div>';
  let rows = (d.recent||[]).slice().reverse();
  if(ranged) rows = rows.filter(r=>r.ts >= (d.range.since==null ? 0 : d.range.since));
  if(!rows.length){ $("recent").innerHTML = '<div class="empty">no finished requests yet</div>'; }
  else {
    let rt = "<table><tr><th>time</th><th>status</th><th>backend / slot</th><th>duration</th><th>model</th><th>key</th><th>pd</th><th>restore</th><th>restore ms</th><th>save ms</th><th>flags</th><th>tokens (prompt/compl/cached)</th><th>ttft</th><th>gen tps</th><th>cpu</th><th>disk r/w (MB)</th><th>ram (MB)</th><th>note</th></tr>";
    rows.forEach(r=>{
      const flags = [];
      if(r.cache_hit) flags.push('<span class="badge b-acc">cache</span>');
      if(r.restore_call==="ok") flags.push('<span class="badge b-ok">restore</span>');
      else if(r.restore_call==="skipped") flags.push('<span class="badge b-dim">warm</span>');
      else if(r.restore_call==="rejected") flags.push('<span class="badge b-err">restore-rej</span>');
      else if(r.restore_call==="failed") flags.push('<span class="badge b-err">restore-fail</span>');
      // the KV save API call indicator: `save` when the backend's
      // action=save call was made for this request (its duration is in
      // the save ms cell); `save-skip` when a big request whose restore
      // succeeded (cold or warm) carries no save — the save was
      // suppressed by the skip rules (self-restore / similarity
      // threshold) or every save attempt errored (the note column then
      // says save_failed); no badge when the save was not applicable
      // (small request, kv_cache disabled, prefilter hit, coalesced
      // follower).
      if(r.save_ms!=null) flags.push('<span class="badge b-ok" title="the backend action=save API call was made for this request">save</span>');
      else if(r.is_big===true && (r.restore_call==="ok"||r.restore_call==="skipped")) flags.push('<span class="badge b-dim" title="no action=save call: the save was skipped (self-restore or similarity threshold) or every save attempt errored">save-skip</span>');
      if(r.coalesced) flags.push('<span class="badge b-dim">follower</span>');
      if(r.stream) flags.push('<span class="badge b-dim">stream</span>');
      const when = new Date(r.ts*1000).toLocaleString();
      const toks = r.prompt_tokens!=null ? r.prompt_tokens+" / "+(r.completion_tokens!=null?r.completion_tokens:"?")+" / "+(r.cached_tokens!=null?r.cached_tokens:0) : "\u2013";
      const cpu = r.cpu_ms!=null ? r.cpu_ms.toFixed(1)+" ms" : "\u2013";
      const diow = (r.disk_read_bytes!=null || r.disk_write_bytes!=null) ? fmtMB(r.disk_read_bytes||0)+" / "+fmtMB(r.disk_write_bytes||0) : "\u2013";
      const ram = r.ram_bytes!=null ? fmtMB(r.ram_bytes) : "\u2013";
      // restore cell: the save-skip similarity of the best restore
      // candidate (the shared prefix's share of the request's own blocks
      // — the metric SKIP_SAVE_SIMILARITY_TH compares against, the one
      // the save / save-skip badge is decided from), plus the candidate
      // key when it differs from the request key (a closest-prefix match;
      // an exact-key repeat shows the similarity only).
      const rst = r.save_sim!=null ? r.save_sim.toFixed(3)+((r.restore_candidate && r.restore_candidate!==r.key)?" \u2192 "+esc(r.restore_candidate):"") : "\u2013";
      // restore API call duration (ms) — \u2013 when no backend
      // action=restore call was made (skipped / no restore).
      const rsm = fmtMs(r.restore_ms);
      // KV cache save API call duration (ms) — \u2013 when no action=save
      // call was made (small request / kv_cache disabled / save skipped —
      // see the save / save-skip flags badge).
      const svms = fmtMs(r.save_ms);
      // PD disaggregation cell: how the request was served (pd/sticky/
      // fallback), the slot that ran the prefill task and the KV save
      // handoff duration — missing for requests PD did not serve.
      const pdc = r.pd_mode ? r.pd_mode+(r.prefill_slot!=null?" · pf"+r.prefill_slot:"")+(r.kv_transfer_ms!=null?" · "+r.kv_transfer_ms.toFixed(1)+" ms":"") : "–";
      rt += "<tr><td>"+when+"</td><td>"+statusBadge(r.status)+"</td><td>"+(r.backend==null&&r.slot==null?"\u2013":(r.backend==null?"\u2013":r.backend)+" / "+(r.slot==null?"\u2013":r.slot))+"</td><td>"+fmtDur(r.duration_secs)+"</td><td>"+esc(r.model)+"</td><td>"+(r.key?esc(r.key):"\u2013")+"</td><td>"+pdc+"</td><td>"+rst+"</td><td>"+rsm+"</td><td>"+svms+"</td><td>"+flags.join(" ")+"</td><td>"+toks+"</td><td>"+(r.ttft_ms!=null?Math.round(r.ttft_ms)+" ms":"\u2013")+"</td><td>"+(r.gen_tps!=null?r.gen_tps.toFixed(1):"\u2013")+"</td><td>"+cpu+"</td><td>"+diow+"</td><td>"+ram+"</td><td>"+(r.reason?esc(r.reason):"")+"</td></tr>";
    });
    rt += "</table>";
    $("recent").innerHTML = rt;
  }
  // KV Cache tab: the per-key KV tally, sorted by the highest
  // restored count (the server sends it pre-sorted; re-assert the order
  // defensively). Lifetime — every distinct key restored or saved since
  // proxy start (bounded server-side to the top N by count).
  {
    const kv = (d.kv_cache||[]).slice().sort((a,b)=> (b.count-a.count) || (a.key<b.key?-1:(a.key>b.key?1:0)));
    const ksum = $("kv-cache");
    if(!kv.length){
      ksum.innerHTML = '<div class="empty">no KV restores yet</div>';
    } else {
      const totalRestores = kv.reduce((s,r)=> s + r.count, 0);
      const totalWarm = kv.reduce((s,r)=> s + (r.warm||0), 0);
      const totalRestoreMs = kv.reduce((s,r)=> s + (r.restore_ms||0), 0);
      const totalSaveMs = kv.reduce((s,r)=> s + (r.save_ms||0), 0);
      let kt = "<table><tr><th>#</th><th>key</th><th>pin</th><th>restored</th><th>warm</th><th>restore total (ms)</th><th>save total (ms)</th><th>created</th><th>last active</th><th>backend</th><th>slot</th><th>live</th></tr>";
      kv.forEach((r,i)=>{
        const created = r.created_ts!=null ? new Date(r.created_ts*1000).toLocaleString() : "\u2013";
        const last = r.last_ts!=null ? new Date(r.last_ts*1000).toLocaleString() : "\u2013";
        // pin column: an active Pin / Unpin button when the row carries
        // the key's full form AND its meta file still exists (the
        // `meta_exists` precheck — from the proxy's mirror of META_DIR;
        // it POSTs the full key to the proxy's own /_control operator
        // endpoint, see `kvPin`); a DISABLED button when the row carries
        // the full form but the entry has already been cleaned up
        // (clicking it would only 404 — the row becomes pinnable again
        // if the key is cached later); a bare star marker when the row
        // is pinned but carries no full form (no button to act with).
        const pb = !r.key_full
          ? (r.pinned?'\u2B50':'\u2013')
          : !r.meta_exists
          ? '<button type="button" class="pinbtn pin" disabled title="Meta file for this key was cleaned up (META_MAX LRU / chain depth) \u2014 nothing left to pin; the row becomes pinnable again if the key is cached again \u00b7 full key: '+r.key_full+'">Pin</button>'
          : '<button type="button" class="pinbtn '+(r.pinned?"unpin":"pin")+'" title="'+(r.pinned?"Release the pin \u2014 the entry takes part in cleanup again (META_MAX LRU + chain depth) from the next cleanup round":"Pin the entry \u2014 exclude it from every cleanup path (META_MAX LRU + chain depth); the pin is persisted in its meta file and survives proxy restarts")+' \u00b7 full key: '+r.key_full+'" onclick="kvPin(\''+r.key_full+'\','+(r.pinned?0:1)+')">'+(r.pinned?'\u2B50 Unpin':'Pin')+'</button>';
        kt += "<tr><td class=\"num\">"+(i+1)+"</td><td class=\"key\">"+esc(r.key)+"</td><td class=\"num\">"+pb+"</td><td class=\"num\">"+fmtN(r.count)+"</td><td class=\"num\">"+fmtN(r.warm||0)+"</td><td class=\"num\">"+fmtMs(r.restore_ms)+"</td><td class=\"num\">"+fmtMs(r.save_ms)+"</td><td>"+created+"</td><td>"+last+"</td><td class=\"num\">"+(r.backend==null?"\u2013":r.backend)+"</td><td class=\"num\">"+(r.slot==null?"\u2013":r.slot)+"</td><td class=\"num\">"+(r.live_backend==null?"\u2013":r.live_backend+" / "+r.live_slot)+"</td></tr>";
      });
      kt += "</table>";
      ksum.innerHTML = "<div class=\"kvsum\">"+kv.length+" distinct key(s)\u00b7 restored "+fmtN(totalRestores)+" (warm "+fmtN(totalWarm)+")\u00b7 restore API total "+fmtMs(totalRestoreMs)+"\u00b7 save API total "+fmtMs(totalSaveMs)+" \u2192 all time</div>"+kt;
    }
  }
  $("foot").textContent = "filter "+rangeLabel()+(BE==null?"":(BE=="cached"?" \u00b7 cached results":(BE=="coalesced"?" \u00b7 coalesced followers":(BE=="coalesced_groups"?" \u00b7 coalesced groups":" \u00b7 backend "+BE))))+" \u00b7 buckets "+s.bucket_secs+" s \u00b7 poll "+d.refresh_ms+" ms";
  $("live").textContent = "\u25cf live";
  $("live").className = "";
}
async function poll(){
  try {
    const r = await fetch(statsUrl(), {cache:"no-store"});
    if(!r.ok) throw new Error("HTTP "+r.status);
    render(await r.json());
  } catch(e) {
    $("live").textContent = "\u25cf offline ("+e+")";
    $("live").className = "down";
  }
}
async function tick(){
  await poll();
  setTimeout(tick, REFRESH);
}
// Time filter dropdown: changing it re-renders immediately (the
// periodic tick above keeps running on its own schedule).
function setFilter(r){
  FILTER = r;
  $("filter").value = r;
  $("custom-wrap").hidden = (r!=="custom");
  if(r==="custom") $("custom-secs").focus();
}
$("filter").addEventListener("change", ()=>{ setFilter($("filter").value); poll(); });
function applyCustom(){
  const v = parseInt($("custom-secs").value, 10);
  if(isNaN(v) || v<1) return;
  CUSTOM_SECS = v;
  $("custom-secs").value = v;
  setFilter("custom");
  poll();
}
$("custom-apply").addEventListener("click", applyCustom);
$("custom-secs").addEventListener("keydown", e=>{ if(e.key==="Enter") applyCustom(); });
// Backend filter dropdown: the empty value means all backends (no
// filtering); an index or the "cached"/"coalesced"/"coalesced_groups"
// options re-render immediately.
$("backend").addEventListener("change", ()=>{
  const v = $("backend").value;
  BE = v==="" ? null : (["cached","coalesced","coalesced_groups"].indexOf(v)>=0 ? v : parseInt(v, 10));
  poll();
});
["chart-req","chart-tok","chart-cached","chart-cpu","chart-dr","chart-dw","chart-ram"].forEach(id=>attachChart($(id)));
// The chart-style switch (bars / line) in the filter bar re-renders
// every chart in the selected style (the per-chart hover state and
// legend toggles are kept — they live on cv._chart).
$("chartmode").addEventListener("click", e=>{
  const b = e.target.closest("button[data-mode]");
  if(!b || b.dataset.mode===CHART_MODE) return;
  CHART_MODE = b.dataset.mode;
  $("chartmode").querySelectorAll("button").forEach(btn=>btn.classList.toggle("on", btn===b));
  ["chart-req","chart-tok","chart-cached","chart-cpu","chart-dr","chart-dw","chart-ram"].forEach(id=>redrawChart($(id)));
});
// The tabbed panel: clicking a tab shows its pane and hides the rest.
// Re-drawing the General tab's charts on activation lets their canvases
// pick up the now-correct width (a canvas in a hidden pane reports a
// zero clientWidth, so a chart first drawn while hidden would be blank).
document.querySelectorAll(".tabbtn").forEach(btn=>{
  btn.addEventListener("click", ()=>{
    const tab = btn.dataset.tab;
    if(!tab) return;
    document.querySelectorAll(".tabbtn").forEach(b=>b.classList.toggle("on", b===btn));
    document.querySelectorAll(".tabpane").forEach(pane=>{
      if(pane.id === "tab-"+tab) pane.removeAttribute("hidden");
      else pane.setAttribute("hidden","");
    });
    if(tab==="general"){
      ["chart-req","chart-tok","chart-cached","chart-cpu","chart-dr","chart-dw","chart-ram"].forEach(id=>redrawChart($(id)));
    }
  });
});
tick();
</script>
</body>
</html>
"##;

/// The full dashboard page template (assembled from the parts above).
fn page_html() -> String {
    let mut s = String::with_capacity(PAGE_HEAD.len() + PAGE_BODY.len() + PAGE_SCRIPT.len());
    s.push_str(PAGE_HEAD);
    s.push_str(PAGE_BODY);
    s.push_str(PAGE_SCRIPT);
    s
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn params(p: Value) -> DashboardParams {
        let mut base = DashboardParams::default();
        if let Some(v) = p.get("path") {
            base.path = v.as_str().unwrap().to_string();
        }
        if let Some(v) = p.get("refresh_ms") {
            base.refresh_ms = v.as_u64().unwrap();
        }
        if let Some(v) = p.get("window_secs") {
            base.window_secs = v.as_u64().unwrap();
        }
        if let Some(v) = p.get("bucket_secs") {
            base.bucket_secs = v.as_u64().unwrap();
        }
        if let Some(v) = p.get("max_recent") {
            base.max_recent = v.as_u64().unwrap() as usize;
        }
        base
    }

    fn record(status: u16) -> RequestLogRecord {
        RequestLogRecord {
            method: Some("POST".into()),
            uri: Some("/v1/chat/completions".into()),
            duration_secs: Some(1.5),
            status: Some(status),
            model: Some("llama.cpp".into()),
            stream: Some(false),
            key: Some("ab12cd34ef56ab78".into()),
            n_words: Some(900),
            is_big: Some(true),
            restored: Some(true),
            cache_hit: Some(false),
            coalesced: Some("follower"),
            prompt_tokens: Some(100),
            completion_tokens: Some(50),
            cached_tokens: Some(80),
            ttft_ms: Some(120.0),
            gen_tps: Some(25.0),
            prefill_tps: Some(500.0),
            cpu_ms: Some(12.5),
            disk_read_bytes: Some(1024),
            disk_write_bytes: Some(2048),
            ram_bytes: Some(1_048_576),
            peak_ram_bytes: Some(2_097_152),
            ..Default::default()
        }
    }

    fn proxy() -> ProxyStatus {
        ProxyStatus {
            version: "test".into(),
            uptime_secs: 42.0,
            model_id: "llama.cpp".into(),
            port: 8081,
            coalesce_requests: true,
            slot_routing_policy: "key_affinity".into(),
            big_threshold_words: 500,
            words_per_block: 100,
            skip_save_similarity_th: 0.8,
            meta_max: 10,
            meta_files: 3,
            in_flight: 1,
            total_slots: 2,
            active_groups: 0,
            backends: vec![crate::api::BackendStatus {
                url: "http://127.0.0.1:8000".into(),
                n_slots: 2,
                busy_slots: 1,
                down: false,
                cooldown_secs: 0.0,
                failure_streak: 0,
                drained: false,
                model_id: Some("test-model".into()),
                role: "both".into(),
                kv_cache: true,
            }],
            slots: vec![
                crate::api::SlotStatus {
                    be: 0,
                    slot: 0,
                    busy: true,
                    last_used_secs: Some(5.0),
                },
                crate::api::SlotStatus {
                    be: 0,
                    slot: 1,
                    busy: false,
                    last_used_secs: None,
                },
            ],
            live_kv: vec![crate::api::LiveKv {
                key: "ab12cd34ef56ab78".into(),
                backend: 0,
                slot: 1,
            }],
            pinned_keys: vec!["ab12cd34ef56ab78".into()],
            // The meta mirror carries the test key in full (so the KV
            // Cache tab row passes the pin precheck: `meta_exists` true).
            meta_keys: vec!["ab12cd34ef56ab789a0b1c2d3e4f5a6b7c8d9e0f1a2b3c4d".into()],
        }
    }

    #[test]
    fn factory_defaults_and_validation() {
        let f = DashboardPluginFactory;
        let d = match f.create_dashboard(&json!({})) {
            Ok(Some(d)) => d,
            _ => panic!("expected a dashboard with default params"),
        };
        assert_eq!(d.name(), NAME);
        assert_eq!(d.path(), "/dashboard");
        assert!(d.html().contains("lpcache"));
        // `dyn Dashboard` is not `Debug`, so match instead of unwrap_err.
        let err = match f.create_dashboard(&json!({ "path": "nope" })) {
            Err(e) => e,
            Ok(_) => panic!("expected an error"),
        };
        assert_eq!(
            err.to_string(),
            "invalid params for plugin \"dashboard\": `path` must start with '/' (got \"nope\")"
        );
        // an unknown field is rejected
        let err = match f.create_dashboard(&json!({ "nope": 1 })) {
            Err(e) => e,
            Ok(_) => panic!("expected an error"),
        };
        assert!(err.to_string().contains("invalid params"));
    }

    #[test]
    fn stats_path_joins_correctly() {
        let d = DashboardPlugin::new(params(json!({}))).unwrap();
        assert_eq!(d.stats_path(), "/dashboard/api/stats");
        let d = DashboardPlugin::new(params(json!({ "path": "/stats/" }))).unwrap();
        assert_eq!(d.stats_path(), "/stats/api/stats");
    }

    /// The geometric midpoint of the [`Pct`] bin containing `v` (what
    /// `Pct::quantile` reports for a value in that bin; `0.0` below the
    /// floor).
    fn pct_mid(v: f64) -> f64 {
        if v < PCT_FLOOR {
            return 0.0;
        }
        let i = Pct::bin_of(v);
        PCT_FLOOR * 10f64.powf((i as f64 + 0.5) / 3.0)
    }

    #[test]
    fn pct_hist_quantiles_are_bounded_and_merge() {
        // empty: no values → no quantile
        let p = Pct::default();
        assert!(p.quantile(50.0).is_none());
        assert!(p.quantile(95.0).is_none());
        // zeros, sub-floor values and negative sampling noise land in
        // the zero bin
        let mut p = Pct::default();
        p.add(0.0);
        p.add(0.05);
        p.add(-1.0);
        assert_eq!(p.quantile(50.0), Some(0.0));
        assert_eq!(p.quantile(95.0), Some(0.0));
        // a single value: every percentile is its bin's midpoint
        let mut p = Pct::default();
        p.add(1234.5);
        assert_eq!(p.quantile(50.0), Some(pct_mid(1234.5)));
        assert_eq!(p.quantile(95.0), Some(pct_mid(1234.5)));
        // many values: a reported percentile is within one bin of the
        // true rank's value (a bin spans a factor of 10^(1/3), so the
        // midpoint is within a factor of 10^(1/6) ≈ 1.47 of any value
        // in the bin)
        let mut p = Pct::default();
        for i in 1..=100 {
            p.add(i as f64);
        }
        for (q, want) in [(50.0, 50.0f64), (95.0, 95.0f64)] {
            let got = p.quantile(q).unwrap();
            assert!(
                (got / want - 1.0).abs() < 1.5,
                "p{q}: got {got}, want ≈ {want}"
            );
        }
        // merge is bin-wise addition (series coarsening relies on it)
        let mut a = Pct::default();
        a.add(10.0);
        let mut b = Pct::default();
        b.add(1000.0);
        a.merge(&b);
        assert_eq!(a.quantile(50.0), Some(pct_mid(10.0)));
        assert_eq!(a.quantile(95.0), Some(pct_mid(1000.0)));
        // merging an empty histogram changes nothing
        let mut c = Pct::default();
        c.add(7.0);
        c.merge(&Pct::default());
        assert_eq!(c.quantile(50.0), Some(pct_mid(7.0)));
    }

    #[test]
    fn series_buckets_track_per_request_percentiles() {
        let d = DashboardPlugin::new(params(
            json!({ "window_secs": 30, "bucket_secs": 10, "max_recent": 2 }),
        ))
        .unwrap();
        // Bucket 100: two requests, cpu 10/100 ms (an order of
        // magnitude apart → distinct bins), ram 1e6/1e7; bucket 120:
        // one request, cpu 1000.
        let mut r1 = record(200);
        r1.cpu_ms = Some(10.0);
        r1.ram_bytes = Some(1_000_000);
        d.record_at(100.0, &r1).unwrap();
        let mut r2 = record(200);
        r2.cpu_ms = Some(100.0);
        r2.ram_bytes = Some(10_000_000);
        d.record_at(109.0, &r2).unwrap();
        let mut r3 = record(200);
        r3.cpu_ms = Some(1000.0);
        d.record_at(125.0, &r3).unwrap();

        // All-backend scope: the points carry the per-request p50/p95
        // of each resource metric.
        let v = d.stats(&proxy(), Some(0), BackendScope::All);
        let b0 = &v["series"]["buckets"][0];
        let b1 = &v["series"]["buckets"][1];
        // bucket 100: p50 = the lower value's bin, p95 the higher's
        assert_eq!(b0["cpu_ms_p50"], pct_mid(10.0));
        assert_eq!(b0["cpu_ms_p95"], pct_mid(100.0));
        assert!(b0["cpu_ms_p50"].as_f64().unwrap() < b0["cpu_ms_p95"].as_f64().unwrap());
        // the equal per-request disk values: p50 == p95 == that bin's
        // midpoint
        assert_eq!(b0["disk_read_p50"], pct_mid(1024.0));
        assert_eq!(b0["disk_read_p95"], pct_mid(1024.0));
        assert_eq!(b0["disk_write_p50"], pct_mid(2048.0));
        assert_eq!(b0["disk_write_p95"], pct_mid(2048.0));
        assert_eq!(b0["ram_p50"], pct_mid(1_000_000.0));
        assert_eq!(b0["ram_p95"], pct_mid(10_000_000.0));
        // the single-request bucket: p50 == p95
        assert_eq!(b1["cpu_ms_p50"], pct_mid(1000.0));
        assert_eq!(b1["cpu_ms_p95"], pct_mid(1000.0));
        // the scoped views track their own percentiles (the cached
        // view's points carry the fields too — null, since none of
        // these records was a cache hit)
        let v = d.stats(&proxy(), Some(0), BackendScope::Cached);
        assert_eq!(v["series"]["buckets"][0]["cpu_ms_p50"], Value::Null);
        assert_eq!(v["series"]["buckets"][0]["ram_p95"], Value::Null);
        // a backend index with no traffic in the bucket has no
        // sub-histograms at all (its points lack the fields, so the
        // page draws no ticks)
        let v = d.stats(&proxy(), Some(0), BackendScope::Backend(0));
        assert!(v["series"]["buckets"][0].get("disk_read_p50").is_none());
    }

    #[test]
    fn series_scoped_percentiles_track_each_backend() {
        let d = DashboardPlugin::new(params(
            json!({ "window_secs": 30, "bucket_secs": 10, "max_recent": 2 }),
        ))
        .unwrap();
        // Bucket 100 gets two records on different backends (cpu an
        // order of magnitude apart) plus one cache hit on backend 0 —
        // each scope's percentiles must see only its own records.
        let mut r1 = record(200);
        r1.backend = Some(0);
        r1.cpu_ms = Some(10.0);
        r1.completion_tokens = Some(10);
        r1.cached_tokens = Some(20);
        d.record_at(100.0, &r1).unwrap();
        let mut r2 = record(200);
        r2.backend = Some(1);
        r2.cpu_ms = Some(1000.0);
        r2.completion_tokens = Some(1000);
        r2.cached_tokens = Some(0);
        d.record_at(105.0, &r2).unwrap();
        let mut r3 = record(200);
        r3.backend = Some(0);
        r3.cache_hit = Some(true);
        r3.cpu_ms = Some(50.0);
        r3.completion_tokens = Some(50);
        r3.cached_tokens = Some(800);
        d.record_at(108.0, &r3).unwrap();
        // backend 0's view: only its two records (10, 50)
        let v = d.stats(&proxy(), Some(0), BackendScope::Backend(0));
        let b0 = &v["series"]["buckets"][0];
        assert_eq!(b0["cpu_ms_p50"], pct_mid(10.0));
        assert_eq!(b0["cpu_ms_p95"], pct_mid(50.0));
        // the token metrics percentilize the same per scope (completion
        // 10/50; cached 20/800)
        assert_eq!(b0["completion_tokens_p50"], pct_mid(10.0));
        assert_eq!(b0["completion_tokens_p95"], pct_mid(50.0));
        assert_eq!(b0["cached_tokens_p50"], pct_mid(20.0));
        assert_eq!(b0["cached_tokens_p95"], pct_mid(800.0));
        // backend 1's view: only its single record (1000)
        let v = d.stats(&proxy(), Some(0), BackendScope::Backend(1));
        let b1 = &v["series"]["buckets"][0];
        assert_eq!(b1["cpu_ms_p50"], pct_mid(1000.0));
        assert_eq!(b1["cpu_ms_p95"], pct_mid(1000.0));
        // that record restored nothing → its cached-token percentiles
        // are 0 (the zero bin), not null
        assert_eq!(b1["completion_tokens_p50"], pct_mid(1000.0));
        assert_eq!(b1["cached_tokens_p50"], 0.0);
        assert_eq!(b1["cached_tokens_p95"], 0.0);
        // the cached view: only the cache-hit record (50)
        let v = d.stats(&proxy(), Some(0), BackendScope::Cached);
        let bc = &v["series"]["buckets"][0];
        assert_eq!(bc["cpu_ms_p50"], pct_mid(50.0));
        assert_eq!(bc["cpu_ms_p95"], pct_mid(50.0));
        assert_eq!(bc["completion_tokens_p50"], pct_mid(50.0));
        assert_eq!(bc["cached_tokens_p95"], pct_mid(800.0));
        // the all-backend view still sees everything (10, 50, 1000):
        // p50 = the second value, p95 the largest
        let v = d.stats(&proxy(), Some(0), BackendScope::All);
        assert_eq!(v["series"]["buckets"][0]["cpu_ms_p50"], pct_mid(50.0));
        assert_eq!(v["series"]["buckets"][0]["cpu_ms_p95"], pct_mid(1000.0));
        // the token metrics the same way (completion 10/50/1000; cached
        // 0/20/800 — the zero stays in the zero bin)
        assert_eq!(
            v["series"]["buckets"][0]["completion_tokens_p50"],
            pct_mid(50.0)
        );
        assert_eq!(
            v["series"]["buckets"][0]["completion_tokens_p95"],
            pct_mid(1000.0)
        );
        assert_eq!(
            v["series"]["buckets"][0]["cached_tokens_p50"],
            pct_mid(20.0)
        );
        assert_eq!(
            v["series"]["buckets"][0]["cached_tokens_p95"],
            pct_mid(800.0)
        );
        // every scope's `pct_overall` covers its own window (the merge
        // of the scope's sub-histograms)
        let v = d.stats(&proxy(), Some(0), BackendScope::Backend(1));
        assert_eq!(v["series"]["pct_overall"]["cpu_ms_p50"], pct_mid(1000.0));
        assert_eq!(v["series"]["pct_overall"]["cached_tokens_p50"], 0.0);
        let v = d.stats(&proxy(), Some(0), BackendScope::Cached);
        assert_eq!(v["series"]["pct_overall"]["cpu_ms_p95"], pct_mid(50.0));
        assert_eq!(
            v["series"]["pct_overall"]["cached_tokens_p95"],
            pct_mid(800.0)
        );
        let v = d.stats(&proxy(), Some(0), BackendScope::All);
        assert_eq!(v["series"]["pct_overall"]["cpu_ms_p50"], pct_mid(50.0));
        assert_eq!(v["series"]["pct_overall"]["cpu_ms_p95"], pct_mid(1000.0));
        assert_eq!(
            v["series"]["pct_overall"]["completion_tokens_p95"],
            pct_mid(1000.0)
        );
        assert_eq!(
            v["series"]["pct_overall"]["cached_tokens_p50"],
            pct_mid(20.0)
        );
        // every scope's `pct_overall_agg` is the percentile of its own
        // drawn bars (one bucket → p50 = p95 = the bar's aggregate)
        let v = d.stats(&proxy(), Some(0), BackendScope::Backend(1));
        assert_eq!(v["series"]["pct_overall_agg"]["cpu_ms_p50"], 1000.0);
        // that single bar restored nothing → its cached-token
        // aggregate is 0 (a zero bar still counts as a sample)
        assert_eq!(v["series"]["pct_overall_agg"]["cached_tokens_p50"], 0.0);
        let v = d.stats(&proxy(), Some(0), BackendScope::All);
        assert_eq!(v["series"]["pct_overall_agg"]["cpu_ms_p50"], 1060.0);
        assert_eq!(
            v["series"]["pct_overall_agg"]["completion_tokens_p95"],
            1060.0
        );
        assert_eq!(v["series"]["pct_overall_agg"]["cached_tokens_p95"], 820.0);
        // a backend that never served a request in the window has no
        // sub-histograms → no pct fields, no `pct_overall`; its drawn
        // bars are zero, so `pct_overall_agg` is present, all zeros
        let v = d.stats(&proxy(), Some(0), BackendScope::Backend(3));
        assert!(v["series"]["buckets"][0].get("cpu_ms_p50").is_none());
        assert!(v["series"].get("pct_overall").is_none());
        assert_eq!(v["series"]["pct_overall_agg"]["cpu_ms_p50"], 0.0);
        assert_eq!(v["series"]["pct_overall_agg"]["cached_tokens_p95"], 0.0);
    }

    #[test]
    fn series_coarsening_merges_percentiles() {
        // 400 five-second buckets → more than MAX_SERIES_POINTS →
        // coarsened (step 10 s); the merged points must carry the
        // percentiles merged across the buckets they fold.
        let mut buckets = Vec::new();
        for i in 0..400u64 {
            let mut b = Bucket::new(i * 5);
            let mut r = record(200);
            // one record per bucket; cpu grows with the index so the
            // merged percentiles differ from any single bucket's
            r.cpu_ms = Some(i as f64 + 1.0);
            b.add(&r);
            buckets.push(b);
        }
        let (step, pts) = DashboardPlugin::series_points(&buckets, 5, BackendScope::All);
        assert_eq!(step, 10);
        assert!(pts.len() <= MAX_SERIES_POINTS);
        // every coarsened point carries the merged percentile fields
        for p in &pts {
            assert!(p["cpu_ms_p50"].is_number());
            assert!(p["cpu_ms_p95"].is_number());
            assert!(p["disk_read_p50"].is_number());
            assert!(p["ram_p95"].is_number());
            // the token metrics merge the same way (every record in the
            // fixture carries completion/cached token counts)
            assert!(p["completion_tokens_p50"].is_number());
            assert!(p["cached_tokens_p95"].is_number());
        }
        // the last merged point absorbed the two highest per-request
        // values (399, 400): its p95 is within one bin of 400
        let last = &pts[pts.len() - 1];
        let got = last["cpu_ms_p95"].as_f64().unwrap();
        assert!(
            (got / 400.0 - 1.0).abs() < 1.5,
            "coarsened p95: got {got}, want ≈ 400"
        );
        // and its p50 sits at or below it
        let mid = last["cpu_ms_p50"].as_f64().unwrap();
        assert!(mid > 0.0 && mid <= got);
        // the scoped views coarsen the same buckets with their own
        // percentiles (null here — none of these records was a cache
        // hit, so the cached sub-histograms stay empty)
        let (_, scoped) = DashboardPlugin::series_points(&buckets, 5, BackendScope::Cached);
        assert!(scoped.len() == pts.len());
        for p in &scoped {
            assert_eq!(p["cpu_ms_p50"], Value::Null);
            assert_eq!(p["ram_p95"], Value::Null);
        }
        // the percentiles of the drawn (coarsened) bars themselves:
        // each merged bar is one sample, and all twelve fields are
        // numbers (every bar carries every metric)
        let agg = point_agg_percentiles(&pts).unwrap();
        assert_eq!(agg.as_object().unwrap().len(), 12);
        for (k, q) in agg.as_object().unwrap() {
            assert!(q.is_number(), "field {k}");
        }
        let p50 = agg["cpu_ms_p50"].as_f64().unwrap();
        let p95 = agg["cpu_ms_p95"].as_f64().unwrap();
        assert!(p50 > 0.0 && p50 <= p95);
        // the cached scope's bars are all-zero (no cache hit ever):
        // zero bars still count as samples (0, not null)
        let agg = point_agg_percentiles(&scoped).unwrap();
        assert_eq!(agg["cpu_ms_p50"], 0.0);
        assert_eq!(agg["cpu_ms_p95"], 0.0);
    }

    #[test]
    fn point_agg_percentiles_nearest_rank() {
        // empty series → None
        assert!(point_agg_percentiles(&[]).is_none());
        // three points → the nearest-rank percentiles pick the second
        // (rank ceil(0.5*3) = 2) and the third (ceil(0.95*3) = 3)
        // values of each metric
        let pts = vec![
            json!({
                "cpu_ms": 10.0,
                "disk_read_bytes": 100,
                "disk_write_bytes": 200,
                "ram_bytes": 300,
                "completions": 40,
                "cached_tokens": 50
            }),
            json!({
                "cpu_ms": 100.0,
                "disk_read_bytes": 1_000,
                "disk_write_bytes": 2_000,
                "ram_bytes": 3_000,
                "completions": 400,
                "cached_tokens": 500
            }),
            json!({
                "cpu_ms": 1_000.0,
                "disk_read_bytes": 10_000,
                "disk_write_bytes": 20_000,
                "ram_bytes": 30_000,
                "completions": 4_000,
                "cached_tokens": 5_000
            }),
        ];
        let v = point_agg_percentiles(&pts).unwrap();
        // the same twelve field names as `pct_overall_json`
        assert_eq!(v.as_object().unwrap().len(), 12);
        assert_eq!(v["cpu_ms_p50"], 100.0);
        assert_eq!(v["cpu_ms_p95"], 1_000.0);
        assert_eq!(v["disk_read_p50"], 1_000.0);
        assert_eq!(v["disk_read_p95"], 10_000.0);
        assert_eq!(v["disk_write_p95"], 20_000.0);
        assert_eq!(v["ram_p50"], 3_000.0);
        assert_eq!(v["completion_tokens_p50"], 400.0);
        assert_eq!(v["cached_tokens_p95"], 5_000.0);
        // a point missing the field is skipped, but a zero value still
        // counts (unlike the per-request histogram's zero bin)
        let pts = vec![
            json!({ "cpu_ms": 0.0 }),
            json!({}),
            json!({ "cpu_ms": 9.0 }),
        ];
        let v = point_agg_percentiles(&pts).unwrap();
        assert_eq!(v["cpu_ms_p50"], 0.0);
        assert_eq!(v["cpu_ms_p95"], 9.0);
        // a metric missing from every point is null (not absent)
        assert_eq!(v["ram_p50"], Value::Null);
        assert_eq!(v["ram_p95"], Value::Null);
    }

    #[test]
    fn series_overall_percentiles_cover_the_window() {
        let d = DashboardPlugin::new(params(
            json!({ "window_secs": 30, "bucket_secs": 10, "max_recent": 2 }),
        ))
        .unwrap();
        // cpu 10/100 ms in bucket 100, cpu 1000 in bucket 120 — the
        // overall set sees all three values across the two buckets.
        let mut r1 = record(200);
        r1.cpu_ms = Some(10.0);
        d.record_at(100.0, &r1).unwrap();
        let mut r2 = record(200);
        r2.cpu_ms = Some(100.0);
        d.record_at(109.0, &r2).unwrap();
        let mut r3 = record(200);
        r3.cpu_ms = Some(1000.0);
        d.record_at(125.0, &r3).unwrap();
        // The range path: p50 is the second of the three cpu values
        // (rank ceil(0.5*3) = 2), p95 the largest (rank ceil(0.95*3) =
        // 3); the helper's default disk/ram values (identical in
        // every record) come out at their own bin midpoint.
        let v = d.stats(&proxy(), Some(0), BackendScope::All);
        assert_eq!(v["series"]["pct_overall"]["cpu_ms_p50"], pct_mid(100.0));
        assert_eq!(v["series"]["pct_overall"]["cpu_ms_p95"], pct_mid(1000.0));
        assert_eq!(v["series"]["pct_overall"]["disk_read_p50"], pct_mid(1024.0));
        assert_eq!(v["series"]["pct_overall"]["ram_p95"], pct_mid(1_048_576.0));
        // the token percentiles cover the window the same way (the
        // fixture's completion/cached token counts are identical in
        // every record)
        assert_eq!(
            v["series"]["pct_overall"]["completion_tokens_p50"],
            pct_mid(50.0)
        );
        assert_eq!(
            v["series"]["pct_overall"]["cached_tokens_p95"],
            pct_mid(80.0)
        );
        // `pct_overall_agg` is the percentile of the drawn bars
        // themselves: two buckets here (100: cpu 10+100, completions
        // 100, cached 160, read 2048, write 4096; 120: cpu 1000, the
        // rest halved), so p50 is the smaller bar, p95 the larger
        let agg = &v["series"]["pct_overall_agg"];
        assert_eq!(agg["cpu_ms_p50"], 110.0);
        assert_eq!(agg["cpu_ms_p95"], 1000.0);
        assert_eq!(agg["completion_tokens_p50"], 50.0);
        assert_eq!(agg["completion_tokens_p95"], 100.0);
        assert_eq!(agg["cached_tokens_p50"], 80.0);
        assert_eq!(agg["disk_read_p50"], 1024.0);
        assert_eq!(agg["disk_read_p95"], 2048.0);
        assert_eq!(agg["disk_write_p95"], 4096.0);
        // the RAM gauge is identical in every record → both bars equal
        assert_eq!(agg["ram_p50"], 1_048_576.0);
        assert_eq!(agg["ram_p95"], 1_048_576.0);
        // a metric with no data in the window carries nulls (not
        // absent fields)
        let d2 = DashboardPlugin::new(params(
            json!({ "window_secs": 30, "bucket_secs": 10, "max_recent": 2 }),
        ))
        .unwrap();
        let mut r0 = record(200);
        r0.disk_read_bytes = None;
        d2.record_at(100.0, &r0).unwrap();
        let v = d2.stats(&proxy(), Some(0), BackendScope::All);
        assert_eq!(v["series"]["pct_overall"]["disk_read_p50"], Value::Null);
        assert_eq!(v["series"]["pct_overall"]["disk_read_p95"], Value::Null);
        assert!(v["series"]["pct_overall"]["cpu_ms_p50"].is_number());
        // unlike the per-request histogram (null for a metric without
        // data), the drawn bar of a missing metric is 0 — a zero bar
        // still counts as a sample
        assert_eq!(v["series"]["pct_overall_agg"]["disk_read_p50"], 0.0);
        assert_eq!(v["series"]["pct_overall_agg"]["disk_read_p95"], 0.0);
        // The legacy trailing-window path merges the same way (records
        // near the wall clock fall inside the 30 s window).
        let now = now_secs() as f64;
        let mut r4 = record(200);
        r4.cpu_ms = Some(50.0);
        d.record_at(now - 20.0, &r4).unwrap();
        let mut r5 = record(200);
        r5.cpu_ms = Some(500.0);
        d.record_at(now - 5.0, &r5).unwrap();
        let v = d.stats(&proxy(), None, BackendScope::All);
        assert_eq!(v["series"]["pct_overall"]["cpu_ms_p50"], pct_mid(50.0));
        assert_eq!(v["series"]["pct_overall"]["cpu_ms_p95"], pct_mid(500.0));
        // the window path aggregates the same way — two bars (cpu 50,
        // 500)
        assert_eq!(v["series"]["pct_overall_agg"]["cpu_ms_p50"], 50.0);
        assert_eq!(v["series"]["pct_overall_agg"]["cpu_ms_p95"], 500.0);
        // The backend-filtered views have their own `pct_overall` (the
        // backend index never served a request, so no sub-histograms →
        // the key is absent; the cached scope has sub-histograms, so
        // the key is present with null metrics).
        let v = d.stats(&proxy(), Some(0), BackendScope::Backend(0));
        assert!(v["series"].get("pct_overall").is_none());
        let v = d.stats(&proxy(), None, BackendScope::Cached);
        assert_eq!(v["series"]["pct_overall"]["cpu_ms_p50"], Value::Null);
        assert!(v["series"]["pct_overall"]["cpu_ms_p95"].is_null());
    }

    #[test]
    fn record_updates_counters_series_and_recent() {
        let d = DashboardPlugin::new(params(
            json!({ "window_secs": 30, "bucket_secs": 10, "max_recent": 2 }),
        ))
        .unwrap();
        // t=100 -> bucket 100; t=109 -> still bucket 100; t=125 -> bucket 120
        // (the RAM gauges vary per record to prove the max — not a sum —
        // aggregation)
        let mut r1 = record(200);
        r1.ram_bytes = Some(100_000_000);
        r1.peak_ram_bytes = Some(400_000_000);
        d.record_at(100.0, &r1).unwrap();
        let mut r2 = record(200);
        r2.ram_bytes = Some(150_000_000);
        r2.peak_ram_bytes = Some(400_000_000);
        r2.backend = Some(0);
        r2.slot = Some(1);
        r2.restore_call = Some("ok");
        // the restore decision made the backend's action=restore call
        r2.restore_ms = Some(123.4);
        // r2 also completed a KV cache save (its action=save call took
        // 45.6 ms)
        r2.save_ms = Some(45.6);
        // r2's restore candidate differs from its own key (a
        // closest-prefix match covering 85.7% of the prompt)
        r2.restore_candidate = Some("cd34ef56ab78ab12".to_string());
        r2.lcp_ratio = Some(0.857);
        // the save-skip-rule similarity of that candidate (75% of r2's own
        // blocks — the metric SKIP_SAVE_SIMILARITY_TH compares against)
        r2.save_sim = Some(0.75);
        // r2 was served by PD disaggregation: the prefill task ran on
        // prefill slot 1 and the KV save handoff took 14.5 ms
        r2.pd_mode = Some("pd");
        r2.prefill_slot = Some(1);
        r2.kv_transfer_ms = Some(14.5);
        // r2's record carries the key's full 64-hex form (r1's did not):
        // the tally entry created by r1 is upgraded with it.
        r2.key_full = Some("ab12cd34ef56ab789a0b1c2d3e4f5a6b7c8d9e0f1a2b3c4d".into());
        d.record_at(109.0, &r2).unwrap();
        let mut r3 = record(400);
        r3.ram_bytes = Some(120_000_000);
        r3.peak_ram_bytes = Some(420_000_000);
        // r3 is a small request (the page derives the save-skip badge
        // from is_big + save_ms, so Some(false) must reach the row).
        r3.is_big = Some(false);
        d.record_at(125.0, &r3).unwrap();
        // `since=0` = the whole retained history (the "all time" filter).
        let v = d.stats(&proxy(), Some(0), BackendScope::All);
        assert_eq!(v["counters"]["total"], 3);
        assert_eq!(v["counters"]["ok"], 2);
        assert_eq!(v["counters"]["client_errors"], 1);
        assert_eq!(v["counters"]["cache_hits"], 0);
        assert_eq!(v["counters"]["restored"], 3);
        assert_eq!(v["counters"]["coalesced_followers"], 3);
        // the per-key KV restore tally (the "KV Cache" tab): all three
        // restored records share the test key, so it has a count of 3; the
        // entry records the last restore's time — r3 (t=125) is the latest,
        // so its (null) backend/slot win over r2's
        let kv0 = v["kv_cache"].as_array().unwrap();
        assert_eq!(kv0.len(), 1);
        assert_eq!(kv0[0]["key"], "ab12cd34ef56ab78");
        assert_eq!(kv0[0]["count"], 3);
        // the key's restore API call total sums the calls that were
        // actually made (only r2's — r1/r3 attempted no restore)
        assert_eq!(kv0[0]["restore_ms"], 123.4);
        // the key's save API call total (only r2 completed a save)
        assert_eq!(kv0[0]["save_ms"], 45.6);
        assert_eq!(kv0[0]["created_ts"], 100);
        assert_eq!(kv0[0]["last_ts"], 125);
        assert!(kv0[0]["backend"].is_null());
        assert!(kv0[0]["slot"].is_null());
        // the live-slot tag (from ProxyStatus::live_kv) is merged in:
        // the key is currently believed to run on backend 0, slot 1
        assert_eq!(kv0[0]["live_backend"], 0);
        assert_eq!(kv0[0]["live_slot"], 1);
        // the operator pin (from ProxyStatus::pinned_keys) is merged in:
        // the test proxy pins this key (16-char prefix match)
        assert_eq!(kv0[0]["pinned"], true);
        // the row carries the key's full 64-hex form (the 16-char `key`
        // is its prefix) — the pin control POSTs it to
        // /_control/meta/pin|unpin; r1 created the entry without it and
        // r2's record upgraded it.
        assert_eq!(
            kv0[0]["key_full"],
            "ab12cd34ef56ab789a0b1c2d3e4f5a6b7c8d9e0f1a2b3c4d"
        );
        assert!(
            kv0[0]["key_full"]
                .as_str()
                .unwrap()
                .starts_with(kv0[0]["key"].as_str().unwrap())
        );
        // the pin precheck (from ProxyStatus::meta_keys — the proxy's
        // mirror of META_DIR): the test proxy's mirror carries the key
        // in full, so the row's meta file still exists and the pin
        // button renders active (exact full-key match).
        assert_eq!(kv0[0]["meta_exists"], true);
        assert_eq!(v["counters"]["tokens"]["completion"], 150);
        assert_eq!(v["counters"]["avg_ttft_ms"], 120.0);
        // process resource metrics (the per-request deltas)
        assert_eq!(v["counters"]["resources"]["cpu_ms"], 37.5);
        assert_eq!(v["counters"]["resources"]["avg_cpu_ms"], 12.5);
        assert_eq!(v["counters"]["resources"]["disk_read_bytes"], 3072);
        assert_eq!(v["counters"]["resources"]["disk_write_bytes"], 6144);
        // the memory gauges are maxed over the range, not summed
        assert_eq!(v["counters"]["resources"]["ram_max_bytes"], 150_000_000);
        assert_eq!(v["counters"]["resources"]["peak_ram_bytes"], 420_000_000);
        // the series carries the per-bucket resource fields
        assert_eq!(v["series"]["buckets"][0]["cpu_ms"], 25.0);
        assert_eq!(v["series"]["buckets"][1]["cpu_ms"], 12.5);
        assert_eq!(v["series"]["buckets"][0]["disk_read_bytes"], 2048);
        assert_eq!(v["series"]["buckets"][0]["disk_write_bytes"], 4096);
        assert_eq!(v["series"]["buckets"][1]["disk_read_bytes"], 1024);
        assert_eq!(v["series"]["buckets"][1]["disk_write_bytes"], 2048);
        // the series carries the per-bucket peak RAM (bucket 0 holds r1+r2)
        assert_eq!(v["series"]["buckets"][0]["ram_bytes"], 150_000_000);
        assert_eq!(v["series"]["buckets"][1]["ram_bytes"], 120_000_000);
        // the all-backend series points carry the per-request p50/p95 of
        // the resource values (bucket 0: r1+r2 — equal cpu/disk values,
        // ram 1e8/1.5e8 in the same bin; bucket 1: r3 alone)
        assert_eq!(v["series"]["buckets"][0]["cpu_ms_p50"], pct_mid(12.5));
        assert_eq!(v["series"]["buckets"][0]["cpu_ms_p95"], pct_mid(12.5));
        assert_eq!(v["series"]["buckets"][1]["cpu_ms_p95"], pct_mid(12.5));
        assert_eq!(v["series"]["buckets"][0]["ram_p50"], pct_mid(100_000_000.0));
        assert_eq!(v["series"]["buckets"][0]["ram_p95"], pct_mid(100_000_000.0));
        // the recent ring carries the per-request resource fields
        assert_eq!(v["recent"][0]["cpu_ms"], 12.5);
        assert_eq!(v["recent"][1]["disk_read_bytes"], 1024);
        assert_eq!(v["recent"][1]["disk_write_bytes"], 2048);
        assert_eq!(v["recent"][0]["ram_bytes"], 150_000_000);
        assert_eq!(v["recent"][1]["peak_ram_bytes"], 420_000_000);
        // the recent ring carries the per-request backend index / slot
        // (r2 ran on backend 0 slot 1; r3 never reached a backend)
        assert_eq!(v["recent"][0]["backend"], 0);
        assert_eq!(v["recent"][0]["slot"], 1);
        assert!(v["recent"][1]["backend"].is_null());
        assert!(v["recent"][1]["slot"].is_null());
        // the recent ring carries the restore-call indicator (r2's restore
        // API call succeeded; r3 never attempted a restore)
        assert_eq!(v["recent"][0]["restore_call"], "ok");
        assert!(v["recent"][1]["restore_call"].is_null());
        // the recent ring carries the restore API call duration (r2's call
        // took 123.4 ms; r3's row has no field — no call was made)
        assert_eq!(v["recent"][0]["restore_ms"], 123.4);
        assert!(v["recent"][1].get("restore_ms").is_none());
        // the recent ring carries the save API call duration (r2's save
        // took 45.6 ms; r3's row has no field — no save completed)
        assert_eq!(v["recent"][0]["save_ms"], 45.6);
        assert!(v["recent"][1].get("save_ms").is_none());
        // the recent ring carries the PD disaggregation fields (r2 was
        // served by PD — mode, prefill slot, KV-transfer duration; r3 was
        // not, so its row omits all three)
        assert_eq!(v["recent"][0]["pd_mode"], "pd");
        assert_eq!(v["recent"][0]["prefill_slot"], 1);
        assert_eq!(v["recent"][0]["kv_transfer_ms"], 14.5);
        assert!(v["recent"][1].get("pd_mode").is_none());
        assert!(v["recent"][1].get("prefill_slot").is_none());
        assert!(v["recent"][1].get("kv_transfer_ms").is_none());
        // the recent ring carries the is_big flag (r2 is big — its row
        // gets the save badge; r3 was forced small to prove Some(false)
        // serializes as false rather than being omitted)
        assert_eq!(v["recent"][0]["is_big"], true);
        assert_eq!(v["recent"][1]["is_big"], false);
        // the recent ring carries the restore candidate + LCP ratio (r2
        // restored a closest prefix under another key; r3 had none)
        assert_eq!(v["recent"][0]["restore_candidate"], "cd34ef56ab78ab12");
        assert!((v["recent"][0]["lcp_ratio"].as_f64().unwrap() - 0.857).abs() < 1e-9);
        // ... and the save-skip-rule similarity (r2's candidate covered
        // 75% of its own blocks; r3's row has no field — no candidate)
        assert!((v["recent"][0]["save_sim"].as_f64().unwrap() - 0.75).abs() < 1e-9);
        assert!(v["recent"][1]["restore_candidate"].is_null());
        assert!(v["recent"][1]["lcp_ratio"].is_null());
        assert!(v["recent"][1].get("save_sim").is_none());
        assert_eq!(v["series"]["buckets"].as_array().unwrap().len(), 2);
        assert_eq!(v["series"]["buckets"][0]["t"], 100);
        assert_eq!(v["series"]["buckets"][0]["reqs"], 2);
        assert_eq!(v["series"]["buckets"][1]["t"], 120);
        assert_eq!(v["series"]["buckets"][1]["reqs"], 1);
        // the recent ring keeps the two newest (ring size 2)
        let recent = v["recent"].as_array().unwrap();
        assert_eq!(recent.len(), 2);
        assert_eq!(recent[0]["status"], 200);
        assert_eq!(recent[1]["status"], 400);
        // the proxy snapshot rides along
        assert_eq!(v["proxy"]["in_flight"], 1);
        assert_eq!(v["proxy"]["slots"][0]["busy"], true);
        assert_eq!(v["proxy"]["backends"][0]["drained"], Value::Bool(false));
        // the backends snapshot carries the PD role + the KV gate (the
        // backends tab shows the role and the PD pool membership it
        // implies — derived from these two fields)
        assert_eq!(
            v["proxy"]["backends"][0]["role"],
            Value::String("both".into())
        );
        assert_eq!(v["proxy"]["backends"][0]["kv_cache"], Value::Bool(true));
        // success_rate = 2/3
        let r = v["counters"]["success_rate"].as_f64().unwrap();
        assert!((r - 2.0 / 3.0).abs() < 1e-9);
    }

    #[test]
    fn stats_payload_carries_backend_drain_flag() {
        let d = DashboardPlugin::new(params(json!({}))).unwrap();
        let mut p = proxy();
        p.backends[0].drained = true;
        let v = d.stats(&p, Some(0), BackendScope::All);
        assert_eq!(v["proxy"]["backends"][0]["drained"], Value::Bool(true));
    }

    #[test]
    fn kv_cache_tab_tracks_per_key_restore_counts_sorted_and_bounded() {
        let d = DashboardPlugin::new(params(json!({ "max_recent": 0 }))).unwrap();
        // kA restored 3 times (2 warm — the slot already ran the KV, so the
        // restore API call was skipped), kB once, kC twice (all cold — each
        // made the API call).
        for (key, n, n_warm) in [("kA", 3, 2), ("kB", 1, 0), ("kC", 2, 0)] {
            for i in 0..n {
                let mut r = record(200);
                r.key = Some(key.to_string());
                r.restore_call = Some(if i < n_warm { "skipped" } else { "ok" });
                d.record_now(&r).unwrap();
            }
        }
        // A request that restored nothing must not enter the tally.
        let mut r = record(200);
        r.key = Some("kD".into());
        r.restored = Some(false);
        d.record_now(&r).unwrap();
        // A request that saved but did not restore enters the tally with
        // a restore count of 0 and its save total.
        let mut r = record(200);
        r.key = Some("kE".into());
        r.restored = Some(false);
        r.save_ms = Some(7.5);
        d.record_now(&r).unwrap();
        // An empty key must not enter the tally.
        let mut r = record(200);
        r.key = Some(String::new());
        r.restored = Some(true);
        d.record_now(&r).unwrap();
        let v = d.stats(&proxy(), Some(0), BackendScope::All);
        let kv = v["kv_cache"].as_array().unwrap().to_vec();
        // Sorted by the highest restored count: kA (3), kC (2), kB (1),
        // kE (0 — save only); kD (no restore, no save) and the empty key
        // are excluded.
        assert_eq!(kv.len(), 4);
        assert_eq!(kv[0]["key"], "kA");
        assert_eq!(kv[0]["count"], 3);
        assert_eq!(kv[1]["key"], "kC");
        assert_eq!(kv[1]["count"], 2);
        assert_eq!(kv[2]["key"], "kB");
        assert_eq!(kv[2]["count"], 1);
        assert_eq!(kv[3]["key"], "kE");
        assert_eq!(kv[3]["count"], 0);
        // the per-key warm restore count (kA: 2 warm of its 3 restores; the
        // others were all cold or never restored)
        assert_eq!(kv[0]["warm"], 2);
        assert_eq!(kv[1]["warm"], 0);
        assert_eq!(kv[2]["warm"], 0);
        assert_eq!(kv[3]["warm"], 0);
        // the per-key save API call total (kE saved once; the others
        // never completed a save)
        assert_eq!(kv[3]["save_ms"], 7.5);
        assert_eq!(kv[0]["save_ms"], 0.0);
        // no record carried a full key form, so the rows carry none (the
        // page shows no pin button for them)
        for row in &kv {
            assert!(row["key_full"].is_null());
        }
        // The tally is lifetime (present regardless of `since`).
        assert_eq!(
            d.stats(&proxy(), None, BackendScope::All)["kv_cache"]
                .as_array()
                .unwrap()
                .len(),
            4
        );

        // Bounded: bumping an existing key never evicts; a new key at the
        // cap evicts a lowest-count key, and a higher-count key survives.
        let mut e = Inner::default();
        for i in 0..MAX_KV_KEYS {
            e.touch_kv(
                format!("key-{i}"),
                None,
                0,
                None,
                None,
                true,
                Some("ok"),
                None,
                None,
            ); // each count 1, cold
        }
        assert_eq!(e.restore_counts.len(), MAX_KV_KEYS);
        e.touch_kv(
            "key-0".to_string(),
            None,
            5,
            Some(1),
            Some(2),
            true,
            Some("skipped"), // warm: the slot already ran the KV
            Some(12.5),
            Some(7.5),
        ); // existing -> bump to 2
        assert_eq!(e.restore_counts.len(), MAX_KV_KEYS);
        // an existing key's count bumps AND its last-activity fields update
        assert_eq!(e.restore_counts.get("key-0").unwrap().count, 2);
        // the warm bump is added to the first-seen (cold) count
        assert_eq!(e.restore_counts.get("key-0").unwrap().warm, 1);
        assert_eq!(e.restore_counts.get("key-0").unwrap().last_ts, 5);
        assert_eq!(e.restore_counts.get("key-0").unwrap().backend, Some(1));
        assert_eq!(e.restore_counts.get("key-0").unwrap().slot, Some(2));
        // the restore and save API call durations sum per key (no-call
        // events — `None` — add nothing)
        assert_eq!(
            e.restore_counts.get("key-0").unwrap().restore_ms_total,
            12.5
        );
        assert_eq!(e.restore_counts.get("key-0").unwrap().save_ms_total, 7.5);
        // a key's "created" time is its first-seen time and is NOT
        // updated by later activity
        assert_eq!(e.restore_counts.get("key-0").unwrap().created_ts, 0);
        e.touch_kv(
            "key-new".to_string(),
            Some("key-new-full-0123456789abcdef".into()),
            9,
            Some(0),
            Some(4),
            true,
            Some("ok"),
            Some(7.5),
            None,
        ); // new -> evicts a count-1 key
        assert_eq!(e.restore_counts.len(), MAX_KV_KEYS);
        assert_eq!(e.restore_counts.get("key-new").unwrap().count, 1);
        assert_eq!(e.restore_counts.get("key-new").unwrap().warm, 0);
        assert_eq!(e.restore_counts.get("key-0").unwrap().count, 2);
        // a brand-new key records its creation time as the current `now`
        assert_eq!(e.restore_counts.get("key-new").unwrap().created_ts, 9);
        // the new key's full form is remembered on the entry (the pin
        // control POSTs it); the key-0 bump carried no full form and the
        // entry keeps its (absent) one
        assert_eq!(
            e.restore_counts.get("key-new").unwrap().key_full.as_deref(),
            Some("key-new-full-0123456789abcdef")
        );
        assert!(e.restore_counts.get("key-0").unwrap().key_full.is_none());
        // a key that only saved (never restored) enters the tally with a
        // restore count of 0 and its save total — and, at the cap, is
        // evicted first (the lowest count)
        e.touch_kv(
            "key-save-only".to_string(),
            None,
            11,
            Some(2),
            Some(0),
            false,
            None,
            None,
            Some(30.0),
        );
        let so = e.restore_counts.get("key-save-only").unwrap();
        assert_eq!(so.count, 0);
        assert_eq!(so.warm, 0);
        assert_eq!(so.save_ms_total, 30.0);
        assert_eq!(so.restore_ms_total, 0.0);
        assert_eq!(so.created_ts, 11);
        assert_eq!(e.restore_counts.len(), MAX_KV_KEYS);
        e.touch_kv(
            "key-new2".to_string(),
            None,
            12,
            None,
            None,
            true,
            Some("ok"),
            None,
            None,
        );
        assert!(e.restore_counts.get("key-save-only").is_none());
        assert_eq!(e.restore_counts.get("key-new2").unwrap().count, 1);
        assert_eq!(e.restore_counts.len(), MAX_KV_KEYS);
    }

    #[test]
    fn kv_cache_rows_precheck_pinability_against_the_meta_mirror() {
        // The KV Cache tab's pin control is prechecked at render time:
        // each row's `meta_exists` is true only when the proxy's META_DIR
        // mirror (ProxyStatus::meta_keys) still carries the key's full
        // form. A row whose entry was already cleaned up (META_MAX LRU /
        // chain depth) renders a DISABLED button, so a click can never
        // hit the 404 pin (the button fires no handler at all).
        let d = DashboardPlugin::new(params(json!({ "max_recent": 0 }))).unwrap();
        // kA and kB carry a full 64-hex form; kC never saw one.
        let full_a = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let full_b = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        for (k, kf) in [("kA", Some(full_a)), ("kB", Some(full_b)), ("kC", None)] {
            let mut r = record(200);
            r.key = Some(k.to_string());
            r.key_full = kf.map(|s| s.to_string());
            d.record_now(&r).unwrap();
        }
        // The mirror keeps only kA's entry: kB's meta file was cleaned
        // up, and kC has no full form to check at all.
        let mut p = proxy();
        p.meta_keys = vec![full_a.to_string()];
        let v = d.stats(&p, Some(0), BackendScope::All);
        let kv = v["kv_cache"].as_array().unwrap().to_vec();
        assert_eq!(kv.len(), 3);
        let row = |k: &str| kv.iter().find(|r| r["key"] == k).unwrap();
        assert_eq!(row("kA")["meta_exists"], true); // pinnable
        assert_eq!(row("kB")["meta_exists"], false); // already cleaned up
        assert_eq!(row("kC")["meta_exists"], false); // no full form
        // The page gates the button on the flag (a disabled button fires
        // no handler) and styles the disabled state.
        let page = d.html();
        assert!(
            page.contains("meta_exists"),
            "precheck flag in the row render"
        );
        assert!(page.contains(".pinbtn:disabled"), "disabled pin style");
    }

    #[test]
    fn resource_metrics_empty_when_records_lack_them() {
        // Records without the resource fields (e.g. fed by an external
        // producer) leave the metrics zero/absent instead of erroring.
        let d = DashboardPlugin::new(params(json!({}))).unwrap();
        let mut rec = record(200);
        rec.cpu_ms = None;
        rec.disk_read_bytes = None;
        rec.disk_write_bytes = None;
        rec.ram_bytes = None;
        rec.peak_ram_bytes = None;
        d.record_now(&rec).unwrap();
        let v = d.stats(&proxy(), None, BackendScope::All);
        assert_eq!(v["counters"]["resources"]["cpu_ms"], 0.0);
        assert!(v["counters"]["resources"]["avg_cpu_ms"].is_null());
        assert_eq!(v["counters"]["resources"]["disk_read_bytes"], 0);
        assert_eq!(v["counters"]["resources"]["disk_write_bytes"], 0);
        assert_eq!(v["counters"]["resources"]["ram_max_bytes"], 0);
        assert_eq!(v["counters"]["resources"]["peak_ram_bytes"], 0);
        assert!(v["recent"][0]["cpu_ms"].is_null());
        assert!(v["recent"][0]["disk_read_bytes"].is_null());
        assert!(v["recent"][0]["disk_write_bytes"].is_null());
        assert!(v["recent"][0]["ram_bytes"].is_null());
        assert!(v["recent"][0]["peak_ram_bytes"].is_null());
    }

    #[test]
    fn since_scopes_range_counters_and_series() {
        let d = DashboardPlugin::new(params(
            json!({ "window_secs": 30, "bucket_secs": 10, "max_recent": 0 }),
        ))
        .unwrap();
        d.record_at(100.0, &record(200)).unwrap();
        d.record_at(200.0, &record(400)).unwrap();
        // `since=150` covers only the bucket at 200 (t=100 starts before it).
        let v = d.stats(&proxy(), Some(150), BackendScope::All);
        assert_eq!(v["range"]["since"], 150);
        assert_eq!(v["range"]["counters"]["total"], 1);
        assert_eq!(v["range"]["counters"]["client_errors"], 1);
        // the resource totals are range-scoped like the other counters
        assert_eq!(v["range"]["counters"]["resources"]["cpu_ms"], 12.5);
        assert_eq!(v["range"]["counters"]["resources"]["disk_read_bytes"], 1024);
        assert_eq!(
            v["range"]["counters"]["resources"]["disk_write_bytes"],
            2048
        );
        assert_eq!(
            v["range"]["counters"]["resources"]["ram_max_bytes"],
            1_048_576
        );
        assert_eq!(
            v["range"]["counters"]["resources"]["peak_ram_bytes"],
            2_097_152
        );
        let buckets = v["series"]["buckets"].as_array().unwrap();
        assert_eq!(buckets.len(), 1);
        assert_eq!(buckets[0]["t"], 200);
        // max_recent 0 -> no recent list at all
        assert!(v["recent"].as_array().unwrap().is_empty());
        // counters are lifetime — still 2
        assert_eq!(v["counters"]["total"], 2);
        // `since` at or before the oldest bucket yields the lifetime counters
        let v = d.stats(&proxy(), Some(0), BackendScope::All);
        assert_eq!(v["range"]["counters"]["total"], 2);
        assert_eq!(v["series"]["buckets"].as_array().unwrap().len(), 2);
        // a future `since` is an empty range
        let v = d.stats(&proxy(), Some(2000), BackendScope::All);
        assert_eq!(v["range"]["counters"]["total"], 0);
        assert!(v["range"]["counters"]["success_rate"].is_null());
        assert!(v["series"]["buckets"].as_array().unwrap().is_empty());
    }

    #[test]
    fn backend_filter_scopes_counters_series_and_recent() {
        let d = DashboardPlugin::new(params(
            json!({ "window_secs": 30, "bucket_secs": 10, "max_recent": 10 }),
        ))
        .unwrap();
        // Two backends plus one record with no backend index (e.g. a
        // prefilter rejection): be0 @100 and be1 @105 (bucket 100),
        // be0 @125 (bucket 120), none @130 (bucket 130).
        let mut r1 = record(200);
        r1.backend = Some(0);
        r1.ram_bytes = Some(100_000_000);
        // The restore decision fields must survive the per-scope recent
        // rings as well (not only the all-backends ring).
        r1.restore_call = Some("ok");
        r1.restore_candidate = Some("ab12cd34ef56ab78".into());
        r1.lcp_ratio = Some(1.0);
        r1.save_sim = Some(0.8);
        d.record_at(100.0, &r1).unwrap();
        let mut r2 = record(200);
        r2.backend = Some(1);
        r2.ram_bytes = Some(150_000_000);
        d.record_at(105.0, &r2).unwrap();
        let mut r3 = record(400);
        r3.backend = Some(0);
        r3.ram_bytes = Some(120_000_000);
        d.record_at(125.0, &r3).unwrap();
        let r4 = record(200); // no backend
        d.record_at(130.0, &r4).unwrap();

        // Unfiltered (the default): everything, including the record
        // with no backend index.
        let v = d.stats(&proxy(), Some(0), BackendScope::All);
        assert_eq!(v["counters"]["total"], 4);
        assert_eq!(v["range"]["counters"]["total"], 4);
        let buckets = v["series"]["buckets"].as_array().unwrap();
        assert_eq!(buckets.len(), 3);
        assert_eq!(buckets[0]["reqs"], 2);
        assert_eq!(buckets[1]["reqs"], 1);
        assert_eq!(buckets[2]["reqs"], 1);
        assert_eq!(v["recent"].as_array().unwrap().len(), 4);
        // the restore decision fields ride on the all-backends rows
        assert_eq!(v["recent"][0]["restore_call"], "ok");
        assert_eq!(v["recent"][0]["restore_candidate"], "ab12cd34ef56ab78");
        assert_eq!(v["recent"][0]["lcp_ratio"], 1.0);
        assert_eq!(v["recent"][0]["save_sim"], 0.8);

        // Backend 0: its records only — counters, series and recent.
        let v = d.stats(&proxy(), Some(0), BackendScope::Backend(0));
        assert_eq!(v["counters"]["total"], 2);
        assert_eq!(v["range"]["counters"]["total"], 2);
        assert_eq!(v["range"]["counters"]["ok"], 1);
        assert_eq!(v["range"]["counters"]["client_errors"], 1);
        assert_eq!(v["range"]["counters"]["tokens"]["completion"], 100);
        assert_eq!(
            v["range"]["counters"]["resources"]["ram_max_bytes"],
            120_000_000
        );
        let buckets = v["series"]["buckets"].as_array().unwrap();
        assert_eq!(buckets.len(), 3);
        assert_eq!(buckets[0]["t"], 100);
        assert_eq!(buckets[0]["reqs"], 1);
        assert_eq!(buckets[0]["ram_bytes"], 100_000_000);
        assert_eq!(buckets[1]["reqs"], 1);
        assert_eq!(buckets[2]["reqs"], 0); // bucket 130: no be0 traffic
        let recent = v["recent"].as_array().unwrap();
        assert_eq!(recent.len(), 2);
        assert_eq!(recent[0]["backend"], 0);
        assert_eq!(recent[1]["backend"], 0);
        // the backend-scoped ring keeps the restore decision fields too
        // (regression: the filtered view must not drop the ratio/key)
        assert_eq!(recent[0]["restore_call"], "ok");
        assert_eq!(recent[0]["restore_candidate"], "ab12cd34ef56ab78");
        assert_eq!(recent[0]["lcp_ratio"], 1.0);
        assert_eq!(recent[0]["save_sim"], 0.8);

        // Backend 1: its single record.
        let v = d.stats(&proxy(), Some(0), BackendScope::Backend(1));
        assert_eq!(v["counters"]["total"], 1);
        assert_eq!(v["range"]["counters"]["total"], 1);
        assert_eq!(
            v["range"]["counters"]["resources"]["ram_max_bytes"],
            150_000_000
        );
        assert_eq!(v["recent"].as_array().unwrap().len(), 1);
        assert_eq!(v["recent"][0]["status"], 200);
        assert_eq!(v["recent"][0]["backend"], 1);

        // A backend that never got traffic: zero statistics (the series
        // keeps the full timeline, all zero).
        let v = d.stats(&proxy(), Some(0), BackendScope::Backend(2));
        assert_eq!(v["counters"]["total"], 0);
        assert!(v["range"]["counters"]["success_rate"].is_null());
        assert_eq!(v["range"]["counters"]["total"], 0);
        let buckets = v["series"]["buckets"].as_array().unwrap();
        assert_eq!(buckets.len(), 3);
        for b in buckets {
            assert_eq!(b["reqs"], 0);
        }
        assert!(v["recent"].as_array().unwrap().is_empty());
    }

    #[test]
    fn backend_filter_cached_scope_selects_cache_hits_only() {
        let d = DashboardPlugin::new(params(
            json!({ "window_secs": 10, "bucket_secs": 10, "max_recent": 10 }),
        ))
        .unwrap();
        // Two result-cache hits (no backend, cache_hit Some(true)), one
        // backend-0 request and one prefilter reject (both cache_hit
        // Some(false)).
        let mut h1 = record(200);
        h1.cache_hit = Some(true);
        h1.backend = None;
        d.record_at(100.0, &h1).unwrap();
        let mut h2 = record(200);
        h2.cache_hit = Some(true);
        h2.backend = None;
        d.record_at(105.0, &h2).unwrap();
        let mut b0 = record(200);
        b0.backend = Some(0);
        d.record_at(125.0, &b0).unwrap();
        let mut rej = record(429);
        rej.backend = None;
        rej.reason = Some("prefilter_reject".into());
        d.record_at(130.0, &rej).unwrap();

        // The cached scope selects the two cache hits only — lifetime
        // counters, range counters, series (bucket 100 = 2, the rest 0)
        // and the recent ring (both hits, no backend index).
        let v = d.stats(&proxy(), Some(0), BackendScope::Cached);
        assert_eq!(v["counters"]["total"], 2);
        assert_eq!(v["range"]["counters"]["total"], 2);
        let buckets = v["series"]["buckets"].as_array().unwrap();
        assert_eq!(buckets.len(), 3);
        assert_eq!(buckets[0]["reqs"], 2);
        assert_eq!(buckets[1]["reqs"], 0);
        assert_eq!(buckets[2]["reqs"], 0);
        let recent = v["recent"].as_array().unwrap();
        assert_eq!(recent.len(), 2);
        for r in recent {
            assert_eq!(r["cache_hit"], true);
            assert!(r["backend"].is_null());
        }

        // The backend scope excludes the cache hits (they carry no
        // backend index); the all scope keeps everything.
        let v = d.stats(&proxy(), Some(0), BackendScope::Backend(0));
        assert_eq!(v["counters"]["total"], 1);
        assert!(
            v["recent"]
                .as_array()
                .unwrap()
                .iter()
                .all(|r| r["cache_hit"] == false)
        );
        let v = d.stats(&proxy(), Some(0), BackendScope::All);
        assert_eq!(v["counters"]["total"], 4);
    }

    #[test]
    fn backend_filter_coalesced_scopes_select_group_records() {
        let d = DashboardPlugin::new(params(
            json!({ "window_secs": 10, "bucket_secs": 10, "max_recent": 10 }),
        ))
        .unwrap();
        // One coalesced group: the leader (ran on backend 0) and two
        // followers (no backend), all in bucket 100; plus a solo
        // backend-1 request (bucket 110) and a result-cache hit
        // (bucket 120), neither in a group.
        let mut leader = record(200);
        leader.backend = Some(0);
        leader.coalesced = Some("leader");
        d.record_at(100.0, &leader).unwrap();
        let mut f1 = record(200);
        f1.backend = None;
        d.record_at(101.0, &f1).unwrap(); // `record()` defaults to follower
        let mut f2 = record(200);
        f2.backend = None;
        f2.stream = Some(true);
        d.record_at(102.0, &f2).unwrap();
        let mut solo = record(200);
        solo.backend = Some(1);
        solo.coalesced = None;
        d.record_at(115.0, &solo).unwrap();
        let mut hit = record(200);
        hit.backend = None;
        hit.cache_hit = Some(true);
        hit.coalesced = None;
        d.record_at(125.0, &hit).unwrap();

        // The coalesced scope selects the two followers only — lifetime
        // counters, range counters, series (bucket 100 = 2, the rest 0)
        // and the recent ring (both followers, no backend index).
        let v = d.stats(&proxy(), Some(0), BackendScope::Coalesced);
        assert_eq!(v["counters"]["total"], 2);
        assert_eq!(v["counters"]["coalesced_followers"], 2);
        assert_eq!(v["range"]["counters"]["total"], 2);
        let buckets = v["series"]["buckets"].as_array().unwrap();
        assert_eq!(buckets.len(), 3);
        assert_eq!(buckets[0]["reqs"], 2);
        assert_eq!(buckets[1]["reqs"], 0);
        assert_eq!(buckets[2]["reqs"], 0);
        let recent = v["recent"].as_array().unwrap();
        assert_eq!(recent.len(), 2);
        for r in recent {
            assert_eq!(r["coalesced"], true);
            assert!(r["backend"].is_null());
        }

        // The coalesced_groups scope selects the whole group (the leader
        // plus its two followers); the leader is a backend-0 record too
        // (the scopes are views, not a partition) but only the followers
        // count into `coalesced_followers`.
        let v = d.stats(&proxy(), Some(0), BackendScope::CoalescedGroups);
        assert_eq!(v["counters"]["total"], 3);
        assert_eq!(v["counters"]["coalesced_followers"], 2);
        assert_eq!(v["range"]["counters"]["total"], 3);
        assert_eq!(v["series"]["buckets"][0]["reqs"], 3);
        let recent = v["recent"].as_array().unwrap();
        assert_eq!(recent.len(), 3);
        let backends: Vec<usize> = recent
            .iter()
            .filter_map(|r| r["backend"].as_u64().map(|b| b as usize))
            .collect();
        assert_eq!(backends, vec![0]); // only the leader carries an index

        // The other scopes are unaffected: the leader counts in its
        // backend's scope, the solo request in its own, the hit in the
        // cached scope, and the all scope keeps everything.
        let v = d.stats(&proxy(), Some(0), BackendScope::Backend(0));
        assert_eq!(v["counters"]["total"], 1);
        assert_eq!(v["recent"][0]["coalesced"], false); // leader: not flagged
        let v = d.stats(&proxy(), Some(0), BackendScope::Backend(1));
        assert_eq!(v["counters"]["total"], 1);
        let v = d.stats(&proxy(), Some(0), BackendScope::Cached);
        assert_eq!(v["counters"]["total"], 1);
        let v = d.stats(&proxy(), Some(0), BackendScope::All);
        assert_eq!(v["counters"]["total"], 5);
    }

    #[test]
    fn recent_rings_are_kept_per_scope() {
        // Regression: the recent table used to be a single shared ring
        // filtered by scope, so a filter's rows "disappeared" as soon
        // as they rotated out of the shared window (e.g. mostly
        // cache-hit traffic evicting a quiet backend's rows). Each
        // scope must keep its own `max_recent` rows.
        let d = DashboardPlugin::new(params(
            json!({ "window_secs": 30, "bucket_secs": 10, "max_recent": 2 }),
        ))
        .unwrap();
        let mk = |be: Option<usize>, hit: bool, ts: f64| {
            let mut r = record(200);
            r.backend = be;
            r.cache_hit = Some(hit);
            d.record_at(ts, &r).unwrap();
        };
        // Interleave the three scopes so every ring evicts old rows.
        mk(Some(0), false, 100.0);
        mk(Some(1), false, 105.0);
        mk(None, true, 110.0);
        mk(Some(0), false, 115.0);
        mk(Some(1), false, 120.0);
        mk(None, true, 125.0);

        // All scopes: only the two newest rows.
        let v = d.stats(&proxy(), Some(0), BackendScope::All);
        let recent = v["recent"].as_array().unwrap();
        assert_eq!(recent.len(), 2);
        assert_eq!(recent[0]["ts"], 120.0);
        assert_eq!(recent[1]["ts"], 125.0);

        // Backend 0: its two rows survive although both rotated out of
        // the all-backends ring (the reported "rows disappear" bug).
        let v = d.stats(&proxy(), Some(0), BackendScope::Backend(0));
        let recent = v["recent"].as_array().unwrap();
        assert_eq!(recent.len(), 2);
        assert_eq!(recent[0]["ts"], 100.0);
        assert_eq!(recent[1]["ts"], 115.0);
        assert_eq!(recent[1]["backend"], 0);

        // Backend 1: its two rows.
        let v = d.stats(&proxy(), Some(0), BackendScope::Backend(1));
        let recent = v["recent"].as_array().unwrap();
        assert_eq!(recent.len(), 2);
        assert_eq!(recent[0]["ts"], 105.0);
        assert_eq!(recent[1]["ts"], 120.0);

        // Cached: its two hits.
        let v = d.stats(&proxy(), Some(0), BackendScope::Cached);
        let recent = v["recent"].as_array().unwrap();
        assert_eq!(recent.len(), 2);
        assert_eq!(recent[0]["ts"], 110.0);
        assert_eq!(recent[1]["ts"], 125.0);
        for r in recent {
            assert_eq!(r["cache_hit"], true);
            assert!(r["backend"].is_null());
        }
    }

    #[test]
    fn long_range_series_is_coarsened() {
        let d = DashboardPlugin::new(params(
            json!({ "window_secs": 10, "bucket_secs": 1, "max_recent": 0 }),
        ))
        .unwrap();
        // 1000 one-second buckets — far more than MAX_SERIES_POINTS.
        for t in 0..1000u64 {
            d.record_at(t as f64, &record(200)).unwrap();
        }
        let v = d.stats(&proxy(), Some(0), BackendScope::All);
        assert_eq!(v["range"]["counters"]["total"], 1000);
        // step = 1 s * ceil(1000/360) = 3 s; groups 0, 3, ..., 999 -> 334
        assert_eq!(v["series"]["bucket_secs"], 3);
        let buckets = v["series"]["buckets"].as_array().unwrap();
        assert_eq!(buckets.len(), 334);
        assert!(buckets.len() <= MAX_SERIES_POINTS);
        let reqs: u64 = buckets.iter().map(|b| b["reqs"].as_u64().unwrap()).sum();
        assert_eq!(reqs, 1000);
    }

    #[test]
    fn oldest_buckets_are_capped() {
        // Feed the inner state directly (bypassing the wall clock):
        // past MAX_BUCKETS the oldest buckets are dropped while the
        // lifetime counters keep counting.
        let rec = record(200);
        let mut inner = Inner::default();
        for t in 0..(MAX_BUCKETS as u64 + 10) {
            inner.add_event(t, &rec, 1, 0);
        }
        assert_eq!(inner.buckets.len(), MAX_BUCKETS);
        assert_eq!(inner.buckets[0].t, 10);
        assert_eq!(inner.counters.total, MAX_BUCKETS as u64 + 10);
    }

    #[test]
    fn html_is_self_contained_and_configured() {
        let d = DashboardPlugin::new(params(json!({ "refresh_ms": 750 }))).unwrap();
        let page = d.html();
        assert!(page.contains("const REFRESH = 750;"));
        assert!(page.contains("const STATS = \"/dashboard/api/stats\";"));
        assert!(page.contains("<!doctype html>"));
        assert!(page.ends_with("</html>\n"));
        // the time filter dropdown and its custom-range control
        assert!(page.contains("<select id=\"filter\""));
        // options are grouped into presets and other
        assert!(page.contains("<optgroup label=\"presets\">"));
        assert!(page.contains("<optgroup label=\"other\">"));
        for r in ["30", "60", "300", "900", "custom", "all"] {
            assert!(page.contains(&format!("value=\"{r}\"")), "filter {r}");
        }
        assert!(page.contains("id=\"custom-secs\""));
        // the backend filter dropdown (options are filled from the
        // proxy's backend list at render time)
        assert!(page.contains("<select id=\"backend\""));
        assert!(page.contains("<option value=\"\">all</option>"));
        assert!(page.contains("renderBackendSel(p);"));
        // the tabbed panel: the KV Cache tab (the per-key restore tally)
        assert!(page.contains("data-tab=\"kv\""));
        assert!(page.contains("id=\"tab-kv\""));
        assert!(page.contains("id=\"kv-cache\""));
        // the backends table's per-backend drain control: the action
        // column, the DRAINED badge and the Drain/Resume buttons that
        // POST to the proxy's own /_control operator endpoint
        assert!(page.contains("<th>action</th>"));
        assert!(page.contains("badge b-warn\">DRAINED"));
        assert!(page.contains("beAction("));
        assert!(page.contains("/_control/backends/"));
        // the KV Cache tab's per-row pin control: the Pin / Unpin button
        // that POSTs the row's full key to the proxy's own /_control
        // operator endpoints
        assert!(page.contains("kvPin("));
        assert!(page.contains("/_control/meta/pin"));
        assert!(page.contains("/_control/meta/unpin"));
        assert!(page.contains(".pinbtn"));
        // the pin precheck: a row whose meta file was cleaned up renders
        // a DISABLED button (the `meta_exists` flag — the disabled state
        // is styled and fires no handler), and a failed pin surfaces the
        // server's message in an alert instead of throwing
        assert!(page.contains("meta_exists"), "pin precheck flag");
        assert!(page.contains(".pinbtn:disabled"), "disabled pin style");
        assert!(page.contains(" failed: HTTP "), "pin error alert");
        // inline favicon (prevents the browser's automatic /favicon.ico
        // request from surfacing as a 404 in the stats and request log)
        assert!(page.contains("<link rel=\"icon\" href=\"data:image/svg+xml"));
        // the `cached` option (records served from the result cache) is
        // added to the dropdown at render time
        assert!(page.contains("value=\"cached\""));
        // no external assets (the inline SVG's `xmlns` namespace is not a
        // load — strip it before checking)
        assert!(
            !page
                .replace("http://www.w3.org/2000/svg", "")
                .contains("http://")
        );
        assert!(!page.contains("__REFRESH_MS__"));
        assert!(!page.contains("__STATS_PATH__"));
    }

    #[test]
    fn throughput_charts_draw_bar_figures_and_baseline() {
        // Regression: the throughput panel's bar charts must render the
        // figure of each bar (with an adaptive stride so figures never
        // overlap) and the axis line under the charts.
        let d = DashboardPlugin::new(params(json!({}))).unwrap();
        let page = d.html();
        // one canvas per throughput series
        for id in [
            "chart-req",
            "chart-tok",
            "chart-cached",
            "chart-cpu",
            "chart-dr",
            "chart-dw",
            "chart-ram",
        ] {
            assert!(page.contains(&format!("canvas id=\"{id}\"")), "canvas {id}");
        }
        // per-bar figure with adaptive stride, drawn above each bar
        assert!(
            page.contains(
                "const stride = Math.max(1, Math.ceil((String(max).length*charW + 6) / bw));"
            ),
            "adaptive stride for the on-bar figures"
        );
        assert!(
            page.contains("if((i % stride === 0 && v>0) || hov)"),
            "figure drawn for each (stride-selected, non-zero) bar or the hovered bar"
        );
        assert!(
            page.contains(
                "ctx.fillText(txt, lx, lineMode ? baseY-(v>0?(v/max)*maxH:0)-4 : baseY-bh-4)"
            ),
            "figure above the bar (or the line point in line mode)"
        );
        // the axis line under the throughput charts
        assert!(
            page.contains("ctx.moveTo(0,h-3.5); ctx.lineTo(w,h-3.5); ctx.stroke();"),
            "baseline under the bars"
        );
        // the on-bar figures + the two-row legend need headroom: the canvas
        // is 148px tall (was 132)
        assert!(page.contains("canvas { width:100%; height:148px; display:block; }"));
        // hover highlight + tooltip wired to every chart canvas
        assert!(page.contains("function attachChart(cv)"));
        assert!(
            page.contains(
                "[\"chart-req\",\"chart-tok\",\"chart-cached\",\"chart-cpu\",\"chart-dr\",\"chart-dw\",\"chart-ram\"].forEach(id=>attachChart($(id)));"
            ),
            "hover handlers attached to all seven charts"
        );
        // the resource charts (cpu / disk read / disk write / peak ram)
        // live in their own panel, separate from the throughput panel
        let i_thr = page.find("<h2>throughput</h2>").unwrap();
        let i_res = page.find("<h2>resources</h2>").unwrap();
        let i_be = page.find("<h2>backends</h2>").unwrap();
        let thr = &page[i_thr..i_res];
        let res = &page[i_res..i_be];
        for id in ["chart-req", "chart-tok", "chart-cached"] {
            assert!(
                thr.contains(&format!("canvas id=\"{id}\"")),
                "canvas {id} in throughput"
            );
        }
        assert!(
            !thr.contains("chart-cpu"),
            "cpu chart in the resources panel"
        );
        for id in ["chart-cpu", "chart-dr", "chart-dw", "chart-ram"] {
            assert!(
                res.contains(&format!("canvas id=\"{id}\"")),
                "canvas {id} in resources"
            );
        }
        assert!(!res.contains("canvas id=\"chart-req\""));
    }

    #[test]
    fn throughput_charts_support_bar_line_toggle() {
        // The filter bar carries a bars/line chart-style switch that
        // re-renders every chart: bar mode draws one bar per bucket,
        // line mode a polyline through the per-bucket values (dots
        // while sparse) with a dashed guide + ring on hover.
        let d = DashboardPlugin::new(params(json!({}))).unwrap();
        let page = d.html();
        // the switch in the filter bar (bars selected by default)
        assert!(page.contains("id=\"chartmode\""), "switch element");
        assert!(
            page.contains("data-mode=\"bar\" class=\"on\""),
            "bars is the default"
        );
        assert!(page.contains("data-mode=\"line\""), "line option");
        // the style state, defaulting to bars
        assert!(
            page.contains("let CHART_MODE = \"bar\";"),
            "chart-style state"
        );
        // line-mode rendering in the shared chart renderer
        assert!(
            page.contains("const lineMode = CHART_MODE === \"line\";"),
            "line-mode branch"
        );
        assert!(
            page.contains("ctx.arc(x, y, 2, 0, Math.PI*2); ctx.fill();"),
            "point dots in line mode"
        );
        assert!(
            page.contains("ctx.setLineDash([3,3])"),
            "dashed hover guide in line mode"
        );
        // the switch re-renders all seven charts in the new style
        assert!(
            page.contains("$(\"chartmode\").addEventListener(\"click\""),
            "toggle handler wired"
        );
        // the switch styling
        assert!(
            page.contains(".seg { display:inline-flex"),
            "switch styling"
        );
        assert!(page.contains(".seg button.on"), "active switch styling");
    }

    #[test]
    fn backends_tab_shows_pd_role_and_pool_columns() {
        // The backends table carries the per-backend PD role (the
        // `BACKENDS` role tag) and the PD pool membership it implies —
        // derived with the slot manager's pool gate (the role allows the
        // phase AND `kv_cache`; a `kv_cache: false` backend is excluded
        // from both pools, fused/fallback path only).
        let d = DashboardPlugin::new(params(json!({}))).unwrap();
        let page = d.html();
        // the two new columns, between `model` and `state`
        assert!(
            page.contains("<th>url</th><th>model</th><th>role</th><th>pools</th><th>state</th>"),
            "role/pools columns after model"
        );
        // the role badge: the specialized roles (prefill/decode) in the
        // accent color, the general-purpose `both` default dimmed
        assert!(
            page.contains("(role===\"both\"?\"b-dim\":\"b-acc\")"),
            "role badge classes"
        );
        // the role cell escapes the configured role string
        assert!(page.contains("esc(role)"), "escaped role badge");
        // the pool labels: the three memberships + the kv_cache=false
        // exclusion badge, gated on the `kv_cache` flag
        assert!(page.contains("b.kv_cache===false"), "kv gate check");
        assert!(page.contains("prefill + decode"), "both-pools label");
        assert!(
            page.contains("fused/fallback only"),
            "kv_cache=false pool label"
        );
    }
}
