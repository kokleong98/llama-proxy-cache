use super::json::point_agg_percentiles;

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
