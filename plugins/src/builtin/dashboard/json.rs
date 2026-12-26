//! The stats-payload JSON assembly: the counter-set shapes, the series
//! points and percentile summaries, and the backend-scope selectors
//! over a [`Bucket`].

use crate::api::BackendScope;

use super::percentiles::PctSet;
use super::stats::{Bucket, Counters};
use serde_json::{Value, json};

/// The JSON shape of a counter set (shared by the lifetime `counters`
/// and the range-scoped `range.counters` of the stats payload).
pub(super) fn counters_json(c: &Counters) -> Value {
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
pub(super) fn counters_point(t: u64, c: &Counters, pct: Option<&PctSet>) -> Value {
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
pub(super) fn pct_overall_json(set: &PctSet) -> Value {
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
pub(super) fn point_agg_percentiles(points: &[Value]) -> Option<Value> {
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
pub(super) fn scope_pct_overall<'a>(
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
pub(super) fn bucket_counters(b: &Bucket, scope: BackendScope) -> Option<&Counters> {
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
pub(super) fn bucket_pct(b: &Bucket, scope: BackendScope) -> Option<&PctSet> {
    match scope {
        BackendScope::All => Some(&b.pct),
        BackendScope::Backend(i) => b.pct_by_be.get(i),
        BackendScope::Cached => Some(&b.pct_cached),
        BackendScope::Coalesced => Some(&b.pct_coalesced),
        BackendScope::CoalescedGroups => Some(&b.pct_coalesced_groups),
    }
}
