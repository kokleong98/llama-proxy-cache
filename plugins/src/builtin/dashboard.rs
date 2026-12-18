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
use std::collections::{BTreeMap, HashMap};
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
    /// Caller-identity tenant id recognized for this request; `anonymous`
    /// when no identity was authenticated for it (identity disabled on the
    /// proxy, or the request was rejected before authentication).
    pub tenant: String,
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
    /// Finished-request count per caller-identity tenant id (`anonymous`
    /// for requests without an authenticated identity — see
    /// [`ANONYMOUS_TENANT`]). Empty when no record was folded in.
    pub by_tenant: BTreeMap<String, u64>,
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
        let tenant = record
            .tenant
            .clone()
            .unwrap_or_else(|| ANONYMOUS_TENANT.to_string());
        *self.by_tenant.entry(tenant).or_insert(0) += 1;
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
        for (k, v) in &other.by_tenant {
            *self.by_tenant.entry(k.clone()).or_insert(0) += v;
        }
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
    let by_tenant: Value = c
        .by_tenant
        .iter()
        .map(|(k, v)| (k.clone(), json!(v)))
        .collect();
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
        "by_tenant": by_tenant,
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
                tenant: record
                    .tenant
                    .clone()
                    .unwrap_or_else(|| ANONYMOUS_TENANT.to_string()),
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
// The markup lives in `dashboard.html` next to this file and is embedded at
// compile time via `include_str!` — the binary stays self-contained (no
// runtime file lookup) while the page is maintained as a plain HTML file.
// `__REFRESH_MS__` / `__STATS_PATH__` are substituted at render time.
// ---------------------------------------------------------------------------

const PAGE_HTML: &str = include_str!("dashboard.html");

#[cfg(test)]
mod tests {

    #[test]
    fn tenant_recognized_or_anonymous() {
        let d = DashboardPlugin::new(params(json!({ "max_recent": 4 }))).unwrap();
        // One authenticated request and one without (identity disabled or
        // rejected before auth): the recognized id shows as-is, the other
        // defaults to `anonymous`.
        let mut r1 = record(200);
        r1.tenant = Some("team-a".to_string());
        d.record_at(100.0, &r1).unwrap();
        let mut r2 = record(401);
        r2.tenant = None;
        d.record_at(101.0, &r2).unwrap();

        let v = d.stats(&proxy(), Some(0), BackendScope::All);
        let mut tenants: Vec<&str> = v["recent"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["tenant"].as_str().unwrap())
            .collect();
        tenants.sort_unstable();
        assert_eq!(tenants, vec!["anonymous", "team-a"]);
        // The counters carry the per-tenant breakdown (lifetime and the
        // range-scoped view share `counters_json`).
        assert_eq!(v["counters"]["by_tenant"]["team-a"], 1);
        assert_eq!(v["counters"]["by_tenant"]["anonymous"], 1);
    }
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
        assert!(!e.restore_counts.contains_key("key-save-only"));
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
