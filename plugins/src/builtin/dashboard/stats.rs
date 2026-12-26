//! The in-memory aggregation state: the time-series [`Bucket`]s, the
//! recent-request ring rows ([`RecentRow`]), the per-scope [`Counters`]
//! and [`Inner`] — the mutable state the plugin updates on every
//! recorded request.

use std::collections::{BTreeMap, HashMap};

use crate::api::RequestLogRecord;

use super::params::KvEntry;
use super::percentiles::PctSet;
use super::{ANONYMOUS_TENANT, MAX_BUCKETS, MAX_KV_KEYS};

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
    pub(super) fn new(t: u64) -> Self {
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
    pub(super) fn add(&mut self, record: &RequestLogRecord) {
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
    pub(super) duration_sum: f64,
    pub(super) duration_n: u64,
    pub(super) ttft_sum: f64,
    pub(super) ttft_n: u64,
    pub(super) gen_tps_sum: f64,
    pub(super) gen_tps_n: u64,
    pub(super) prefill_tps_sum: f64,
    pub(super) prefill_tps_n: u64,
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
    pub(super) fn merge(&mut self, other: &Counters) {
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

    pub(super) fn avg(n: u64, sum: f64) -> Option<f64> {
        if n == 0 { None } else { Some(sum / n as f64) }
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
    pub(super) fn add_event(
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
    pub(super) fn touch_kv(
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
