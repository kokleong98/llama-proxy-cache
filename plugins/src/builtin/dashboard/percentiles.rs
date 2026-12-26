//! The percentile machinery: [`Pct`] — a bounded, mergeable log-spaced
//! histogram of non-negative values — and [`PctSet`], the per-scope
//! histogram set of one series bucket.

use crate::api::RequestLogRecord;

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
    pub(super) fn bin_of(v: f64) -> usize {
        let i = ((v / PCT_FLOOR).log10() * 3.0).floor() as usize;
        i.min(PCT_BINS - 1)
    }

    /// Fold one value in.
    pub(super) fn add(&mut self, v: f64) {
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
    pub(super) fn merge(&mut self, o: &Pct) {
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
    pub(super) fn quantile(&self, p: f64) -> Option<f64> {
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
    pub(super) fn add(&mut self, record: &RequestLogRecord) {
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
    pub(super) fn merge(&mut self, o: &PctSet) {
        self.cpu_ms.merge(&o.cpu_ms);
        self.disk_read.merge(&o.disk_read);
        self.disk_write.merge(&o.disk_write);
        self.ram.merge(&o.ram);
        self.completion_tokens.merge(&o.completion_tokens);
        self.cached_tokens.merge(&o.cached_tokens);
    }

    /// The `p50`/`p95` of each metric as the series-point fields (a
    /// metric without any value in the bucket yields `null`s).
    pub(super) fn point_fields(&self) -> [(&'static str, Option<f64>); 12] {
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
    pub(super) fn merge_all<'a>(sets: impl Iterator<Item = &'a PctSet>) -> Self {
        let mut out = Self::default();
        for s in sets {
            out.merge(s);
        }
        out
    }
}
