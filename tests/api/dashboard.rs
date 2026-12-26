//! Dashboard plugin e2e: the page + stats API, the counter/series
//! updates, the `?since`/`?backend` scoping, the coalesced scopes, the
//! log/aggregation exclusion, the custom path and the KV-cache rows.
//!
//! The shared harness (the `make_state*` builders, `ServedProxy`, the
//! request helpers) lives in the crate root (`tests/api.rs`); `use
//! crate::*` pulls it in.

use crate::request_log::parse_xlf;
use crate::*;

/// A state with the built-in `dashboard` plugin loaded from a `dashboard`
/// plugin spec with `params` — the same dynamic loading path the `lpcache`
/// binary uses (`load_dashboard`).
pub(crate) async fn make_state_dashboard(
    params: Value,
    skip_save_on_self_restore: bool,
    policy: RoutingPolicy,
) -> (AppState, MockLlama, tempfile::TempDir) {
    let mock = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("tempdir");
    let cfg = Config::new(
        vec![BackendConf {
            url: mock.url(),
            n_slots: 2,
            slot_save_path: None,
            kv_cache: true,
            model_id: None,
            role: BackendRole::Both,
        }],
        100, // words per block
        500, // big threshold words
        0.6, // LCP threshold
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0,
    )
    .with_skip_save_on_self_restore(skip_save_on_self_restore)
    // The similarity save-skip is pinned off: the dashboard tests exercise
    // save/restore timings on restored big requests, which the production
    // default (0.85) would skip.
    .with_skip_save_similarity_th(0.0);
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
    let sm = Arc::new(SlotManager::new(&cfg.backends, clients.clone()).with_routing_policy(policy));
    let spec = lpcache::plugins::PluginSpec::new("dashboard", params);
    let dashboard = lpcache::plugins::load_dashboard(
        &lpcache::plugins::Registry::with_builtins(),
        std::slice::from_ref(&spec),
    )
    .expect("load dashboard")
    .expect("dashboard spec present");
    let state = AppState {
        config: Arc::new(cfg),
        clients,
        sm,
        sf: Arc::new(SingleFlight::new()),
        prefilter: None,
        result_store: None,
        request_log: None,
        payload_log: None,
        dashboard: Some(dashboard),
        accounting: None,
        identity: None,
        meta_store: Arc::new(MetaStore::new()),
    };
    (state, mock, td)
}

/// Drain a response body without parsing it (error responses are not JSON).
async fn drain(resp: axum::http::Response<Body>) {
    let _ = to_bytes(resp.into_body(), usize::MAX).await.expect("body");
}

#[tokio::test]
async fn dashboard_page_and_stats_reachable() {
    let (state, mock, _td) = make_state_dashboard(json!({}), true, RoutingPolicy::default()).await;
    let app = router(state);

    // The stats API first (its polling never inflates the aggregates —
    // the dashboard's own routes are excluded): the proxy snapshot
    // (under `proxy`) + the plugin aggregates, as JSON.
    let resp = app
        .clone()
        .oneshot(get_req("/dashboard/api/stats"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert!(v["version"].is_string());
    assert!(v["uptime_secs"].as_f64().unwrap() >= 0.0);
    assert_eq!(v["model"], "llama.cpp");
    assert!(v["refresh_ms"].is_number());
    let p = &v["proxy"];
    assert_eq!(p["model_id"], "llama.cpp");
    assert_eq!(p["meta_files"], 0);
    assert_eq!(p["total_slots"], 2);
    assert_eq!(p["in_flight"], 0);
    assert_eq!(p["active_groups"], 0);
    assert_eq!(p["slot_routing_policy"], "key_affinity");
    assert_eq!(p["backends"][0]["url"], mock.url());
    assert_eq!(p["backends"][0]["n_slots"], 2);
    assert_eq!(p["backends"][0]["down"], false);
    assert_eq!(p["backends"][0]["busy_slots"], 0);
    // The PD role + KV gate ride along (the backends tab shows the role
    // and the PD pool membership it implies).
    assert_eq!(p["backends"][0]["role"], "both");
    assert_eq!(p["backends"][0]["kv_cache"], true);
    assert_eq!(p["slots"][0]["be"], 0);
    assert_eq!(p["slots"][0]["slot"], 0);
    assert_eq!(p["slots"][0]["busy"], false);
    // The plugin aggregates are empty until the first request.
    assert_eq!(v["counters"]["total"], 0);
    assert!(v["counters"]["success_rate"].is_null());
    assert!(v["series"]["buckets"].as_array().unwrap().is_empty());
    assert!(v["recent"].as_array().unwrap().is_empty());

    // The page: self-contained HTML at the configured path.
    let resp = app
        .clone()
        .oneshot(get_req("/dashboard"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("content-type")
            .map(|v| v.to_str().unwrap()),
        Some("text/html; charset=utf-8")
    );
    let bytes = to_bytes(resp.into_body(), usize::MAX).await.expect("body");
    let html = String::from_utf8(bytes.to_vec()).expect("utf8");
    assert!(html.starts_with("<!doctype html>"));
    assert!(html.contains("lpcache"), "page title");
    assert!(
        html.contains("/dashboard/api/stats"),
        "stats endpoint wired into the page"
    );
    // No external assets: no CDN links or scripts.
    assert!(!html.contains("https://"), "self-contained page");
    // The filter bar: the time presets plus the backend filter (the
    // default "all" option = no filtering — all statistics).
    assert!(html.contains("<select id=\"backend\""), "backend filter");
    assert!(
        html.contains("<option value=\"\">all</option>"),
        "default backend option"
    );
    // The `cached` option (result-cache records, no backend) is added to
    // the dropdown at render time by the page's JS.
    assert!(html.contains("value=\"cached\""), "cached backend option");
    // The resource charts (cpu / disk / ram) are grouped in their own
    // panel, separate from the throughput panel.
    assert!(html.contains("<h2>throughput</h2>"), "throughput panel");
    assert!(html.contains("<h2>resources</h2>"), "resources panel");

    // Anything else under the dashboard path is a 404.
    let resp = app.oneshot(get_req("/dashboard/nope")).await.expect("resp");
    assert_eq!(resp.status(), 404);
    drain(resp).await;
}

/// Regression: the page served over HTTP must ship the throughput bar
/// charts that draw the figure of each bar (adaptive stride, figures
/// above the bars) and the axis line under the charts — the browser
/// renders the canvas, so this guards the embedded script.
#[tokio::test]
async fn dashboard_page_charts_draw_bar_figures_and_baseline() {
    let (state, _mock, _td) = make_state_dashboard(json!({}), true, RoutingPolicy::default()).await;
    let app = router(state);

    let resp = app.oneshot(get_req("/dashboard")).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let bytes = to_bytes(resp.into_body(), usize::MAX).await.expect("body");
    let html = String::from_utf8(bytes.to_vec()).expect("utf8");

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
        assert!(html.contains(&format!("canvas id=\"{id}\"")), "canvas {id}");
    }
    // per-bar figure with adaptive stride, drawn above each bar
    assert!(
        html.contains(
            "const stride = Math.max(1, Math.ceil((String(max).length*charW + 6) / bw));"
        ),
        "adaptive stride for the on-bar figures"
    );
    assert!(
        html.contains("if((i % stride === 0 && v>0) || hov)"),
        "figure drawn for each (stride-selected, non-zero) bar or the hovered bar"
    );
    assert!(
        html.contains(
            "ctx.fillText(txt, lx, lineMode ? baseY-(v>0?(v/max)*maxH:0)-4 : baseY-bh-4)"
        ),
        "figure above the bar"
    );
    // the axis line under the throughput charts
    assert!(
        html.contains("ctx.moveTo(0,h-3.5); ctx.lineTo(w,h-3.5); ctx.stroke();"),
        "baseline under the bars"
    );
    // hover handlers attached to every chart canvas
    assert!(
        html.contains(
            "[\"chart-req\",\"chart-tok\",\"chart-cached\",\"chart-cpu\",\"chart-dr\",\"chart-dw\",\"chart-ram\"].forEach(id=>attachChart($(id)));"
        ),
        "hover handlers attached to all seven charts"
    );
    // the token charts overlay the per-request p50/p95 of each metric
    // (completion tokens; cached prompt tokens) and the resource charts
    // the per-request p50/p95 of each resource metric (a solid p50 /
    // dashed p95 tick per bar plus a legend; the percentile fields are
    // tracked per scope, so the filtered views' points carry their
    // scope's own fields) and the window-wide p50/p95 as full-width
    // lines — plus the p50/p95 of the drawn per-bucket aggregate
    // values (the bars themselves) as a second full-width line pair.
    // The additive resource charts (cpu ms, disk read, disk write)
    // additionally draw the window total next to the max.
    assert!(
        html.contains(
            "drawBars($(\"chart-tok\"), series, \"completions\", \"completion tokens\", \"#3fb950\", -1, fmtVal, \"completion_tokens_p50\", \"completion_tokens_p95\", ov ? ov.completion_tokens_p50 : null, ov ? ov.completion_tokens_p95 : null, ag ? ag.completion_tokens_p50 : null, ag ? ag.completion_tokens_p95 : null);"
        ),
        "completion-tokens chart overlays the per-request percentiles"
    );
    assert!(
        html.contains(
            "drawBars($(\"chart-cached\"), series, \"cached_tokens\", \"cached tokens\", \"#d29922\", -1, fmtVal, \"cached_tokens_p50\", \"cached_tokens_p95\", ov ? ov.cached_tokens_p50 : null, ov ? ov.cached_tokens_p95 : null, ag ? ag.cached_tokens_p50 : null, ag ? ag.cached_tokens_p95 : null);"
        ),
        "cached-tokens chart overlays the per-request percentiles"
    );
    assert!(
        html.contains(
            "drawBars($(\"chart-cpu\"), series, \"cpu_ms\", \"cpu ms\", \"#bc8cff\", -1, fmtVal, \"cpu_ms_p50\", \"cpu_ms_p95\", ov ? ov.cpu_ms_p50 : null, ov ? ov.cpu_ms_p95 : null, ag ? ag.cpu_ms_p50 : null, ag ? ag.cpu_ms_p95 : null, true);"
        ),
        "cpu chart overlays the per-request percentiles and shows the window total"
    );
    assert!(
        html.contains(
            "drawBars($(\"chart-dr\"), series, \"disk_read_bytes\", \"disk read (MB)\", \"#39c5cf\", -1, fmtMBn, \"disk_read_p50\", \"disk_read_p95\", ov ? ov.disk_read_p50 : null, ov ? ov.disk_read_p95 : null, ag ? ag.disk_read_p50 : null, ag ? ag.disk_read_p95 : null, true);"
        ),
        "disk-read chart overlays the per-request percentiles and shows the window total"
    );
    assert!(
        html.contains(
            "drawBars($(\"chart-dw\"), series, \"disk_write_bytes\", \"disk write (MB)\", \"#db61a2\", -1, fmtMBn, \"disk_write_p50\", \"disk_write_p95\", ov ? ov.disk_write_p50 : null, ov ? ov.disk_write_p95 : null, ag ? ag.disk_write_p50 : null, ag ? ag.disk_write_p95 : null, true);"
        ),
        "disk-write chart overlays the per-request percentiles and shows the window total"
    );
    assert!(
        html.contains(
            "drawBars($(\"chart-ram\"), series, \"ram_bytes\", \"peak ram (MB)\", \"#f85149\", -1, fmtMBn, \"ram_p50\", \"ram_p95\", ov ? ov.ram_p50 : null, ov ? ov.ram_p95 : null, ag ? ag.ram_p50 : null, ag ? ag.ram_p95 : null);"
        ),
        "ram chart overlays the per-request percentiles (no total — the peak gauge is not additive)"
    );
    assert!(
        html.contains("ctx.fillText(showTotal ? \"max \"+fmt(max)+\" \\u00b7 total \"+fmt(tot) : \"max \"+fmt(max), 2, 12);"),
        "the additive charts draw the window total next to the max"
    );
    assert!(
        html.contains("drawBars(cv, c.series, c.key, c.label, c.color, c.hl, c.fmt, c.p50Key, c.p95Key, c.ovP50, c.ovP95, c.agP50, c.agP95, c.showTotal);"),
        "the hover redraw keeps the window-total flag (cached on cv._chart)"
    );
    assert!(
        html.contains("const ov = s.pct_overall || null;"),
        "the window-wide percentile object feeds the resource charts"
    );
    assert!(
        html.contains("const ag = s.pct_overall_agg || null;"),
        "the window-wide aggregate-percentile object feeds the charts"
    );
    assert!(
        html.contains("line(ovP50, P50C, []);"),
        "the window-wide p50 line is drawn across the plot"
    );
    assert!(
        html.contains("agline(agP50, []);") && html.contains("agline(agP95, [6,3]);"),
        "the drawn-bars p50/p95 lines are drawn across the plot"
    );
    assert!(
        html.contains("const P50C = \"#e6edf3\", P95C = \"#d29922\", AGGC = \"#a5d6ff\";"),
        "percentile tick colors (solid p50, dashed p95, bars pair)"
    );
    assert!(
        html.contains("items.push([\"barsP95\", AGGC, [6,3], \"bars p95\", barsTxt]);"),
        "the drawn-bars pair joins the legend (its second row)"
    );
    assert!(
        html.contains("c.hide[li.k] = !c.hide[li.k];"),
        "clicking a legend item toggles the related lines"
    );
    assert!(
        html.contains("const legendRows = (hasPct?1:0) + (hasAgg?1:0),"),
        "the two-row legend counts its rows (per-request pair + bars pair)"
    );
    assert!(
        html.contains("padTop = 24 + legendRows*16, maxH = Math.max(10, baseY-padTop);"),
        "each legend row reserves 16px of headroom below the plot"
    );
    assert!(
        html.contains("new URLSearchParams(location.search).get(\"backend\")"),
        "the page deep-links the backend filter from its own ?backend= param"
    );
    // the resource charts live in their own panel: the throughput panel
    // holds only the request/token charts, the resources panel holds the
    // cpu / disk read / disk write / peak ram charts
    let i_thr = html.find("<h2>throughput</h2>").unwrap();
    let i_res = html.find("<h2>resources</h2>").unwrap();
    let i_be = html.find("<h2>backends</h2>").unwrap();
    let thr = &html[i_thr..i_res];
    let res = &html[i_res..i_be];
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

#[tokio::test]
async fn dashboard_counters_update_after_requests() {
    let (state, _mock, _td) =
        make_state_dashboard(json!({ "refresh_ms": 750 }), true, RoutingPolicy::default()).await;
    let app = router(state);

    // A successful chat request.
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hello world" }]
    });
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    read_body(resp).await; // dropping the body records the request

    // A failing request (unknown route → 404).
    let resp = app.clone().oneshot(get_req("/nope")).await.expect("resp");
    assert_eq!(resp.status(), 404);
    drain(resp).await;

    // The dashboard aggregates see both.
    let resp = app
        .clone()
        .oneshot(get_req("/dashboard/api/stats"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v["counters"]["total"], 2);
    assert_eq!(v["counters"]["ok"], 1);
    assert_eq!(v["counters"]["client_errors"], 1);
    assert_eq!(v["counters"]["server_errors"], 0);
    assert_eq!(v["counters"]["success_rate"], 0.5);
    assert_eq!(v["counters"]["big_requests"], 0);
    assert_eq!(v["counters"]["streamed"], 0);
    // Process resource metrics (CPU ms + disk bytes + RAM gauges) are
    // sampled per request by the proxy itself, so the totals are present.
    assert!(v["counters"]["resources"]["cpu_ms"].as_f64().unwrap() >= 0.0);
    assert!(v["counters"]["resources"]["avg_cpu_ms"].as_f64().is_some());
    assert!(v["counters"]["resources"]["disk_read_bytes"].is_u64());
    assert!(v["counters"]["resources"]["disk_write_bytes"].is_u64());
    assert!(v["counters"]["resources"]["ram_max_bytes"].is_u64());
    assert!(v["counters"]["resources"]["peak_ram_bytes"].is_u64());
    // The time series holds the bucket both requests fell in, with the
    // per-bucket resource fields (the proxy samples every request).
    let buckets = v["series"]["buckets"].as_array().unwrap();
    assert_eq!(buckets.len(), 1);
    assert_eq!(buckets[0]["reqs"], 2);
    assert!(buckets[0]["cpu_ms"].as_f64().unwrap() >= 0.0);
    assert!(buckets[0]["disk_read_bytes"].is_u64());
    assert!(buckets[0]["disk_write_bytes"].is_u64());
    // the per-bucket peak RAM gauge (the proxy samples RSS on Linux)
    assert!(buckets[0]["ram_bytes"].is_u64());
    // the all-backend series points carry the per-request p50/p95 of
    // the resource and token values (a number when the proxy sampled
    // the metric — always on Linux — null when the platform cannot
    // sample it)
    for f in [
        "cpu_ms_p50",
        "cpu_ms_p95",
        "disk_read_p50",
        "disk_read_p95",
        "disk_write_p50",
        "disk_write_p95",
        "ram_p50",
        "ram_p95",
        "completion_tokens_p50",
        "completion_tokens_p95",
        "cached_tokens_p50",
        "cached_tokens_p95",
    ] {
        assert!(
            buckets[0][f].is_number() || buckets[0][f].is_null(),
            "series bucket carries {f}"
        );
        // the all-backend series also carries the window-wide p50/p95
        // of each metric (the merge of the buckets' histograms)
        assert!(
            v["series"]["pct_overall"][f].is_number() || v["series"]["pct_overall"][f].is_null(),
            "series carries overall {f}"
        );
        // ... and the p50/p95 of the drawn per-bucket aggregate values
        // (the bars themselves — always a number, zero counts)
        assert!(
            v["series"]["pct_overall_agg"][f].is_number(),
            "series carries drawn-bars {f}"
        );
    }
    // The backend-filtered view carries its own per-bucket p50/p95 and
    // window-wide `pct_overall` (backend 0 served the chat request —
    // the 404 never reached a backend).
    let resp = app
        .clone()
        .oneshot(get_req("/dashboard/api/stats?backend=0"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    let vs = read_body(resp).await;
    let sb = &vs["series"]["buckets"];
    assert_eq!(sb.as_array().unwrap().len(), 1);
    for f in [
        "cpu_ms_p50",
        "cpu_ms_p95",
        "ram_p50",
        "ram_p95",
        "completion_tokens_p50",
        "completion_tokens_p95",
        "cached_tokens_p50",
        "cached_tokens_p95",
    ] {
        assert!(
            sb[0][f].is_number() || sb[0][f].is_null(),
            "backend-filtered series bucket carries {f}"
        );
        assert!(
            vs["series"]["pct_overall"][f].is_number() || vs["series"]["pct_overall"][f].is_null(),
            "backend-filtered series carries overall {f}"
        );
        // the backend-filtered view carries its own drawn-bars p50/p95
        // too (backend 0's bars — always a number, zero counts)
        assert!(
            vs["series"]["pct_overall_agg"][f].is_number(),
            "backend-filtered series carries drawn-bars {f}"
        );
    }
    assert_eq!(v["series"]["window_reqs"], 2);
    assert!(v["series"]["req_per_sec"].as_f64().unwrap() > 0.0);
    // Recent requests, oldest first (the page reverses them for display);
    // no `path` column: the 404 has no model, the chat request does. The
    // backend index and slot are present when a slot was acquired (the
    // 404 never reached a backend).
    let recent = v["recent"].as_array().unwrap();
    assert_eq!(recent.len(), 2);
    assert_eq!(recent[0]["status"], 200);
    assert_eq!(recent[0]["model"], "m1");
    assert_eq!(recent[0]["stream"], false);
    assert!(recent[0]["duration_secs"].as_f64().unwrap() >= 0.0);
    assert_eq!(recent[0]["backend"], 0);
    assert_eq!(recent[0]["slot"], 0);
    assert_eq!(recent[1]["status"], 404);
    assert!(recent[1]["model"].is_null());
    assert!(recent[1]["backend"].is_null());
    assert!(recent[1]["slot"].is_null());

    // The configured refresh interval reached the rendered page.
    let resp = app
        .clone()
        .oneshot(get_req("/dashboard"))
        .await
        .expect("resp");
    let bytes = to_bytes(resp.into_body(), usize::MAX).await.expect("body");
    let html = String::from_utf8(bytes.to_vec()).expect("utf8");
    assert!(html.contains("const REFRESH = 750;"), "refresh_ms in page");

    // The dashboard's own requests (the stats polls and the page fetch
    // above) are excluded from the aggregates: a final poll still sees
    // only the chat request and the 404.
    let resp = app
        .oneshot(get_req("/dashboard/api/stats"))
        .await
        .expect("resp");
    let v = read_body(resp).await;
    assert_eq!(v["counters"]["total"], 2);
    assert_eq!(v["counters"]["ok"], 1);
    assert_eq!(v["counters"]["client_errors"], 1);
    assert_eq!(v["series"]["window_reqs"], 2);
    let recent = v["recent"].as_array().unwrap();
    assert_eq!(recent.len(), 2);
}

#[tokio::test]
async fn dashboard_stats_since_scopes_the_range() {
    let (state, _mock, _td) = make_state_dashboard(json!({}), true, RoutingPolicy::default()).await;
    let app = router(state);

    // Two finished requests (a successful chat + a 404).
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hello world" }]
    });
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    read_body(resp).await; // dropping the body records the request
    let resp = app.clone().oneshot(get_req("/nope")).await.expect("resp");
    assert_eq!(resp.status(), 404);
    drain(resp).await;

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();

    // `?since=0` = all time: the range holds both requests, and so do
    // the lifetime counters; the series points sum to the range.
    let resp = app
        .clone()
        .oneshot(get_req("/dashboard/api/stats?since=0"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v["range"]["since"], 0);
    assert_eq!(v["range"]["counters"]["total"], 2);
    assert_eq!(v["range"]["counters"]["ok"], 1);
    assert_eq!(v["range"]["counters"]["client_errors"], 1);
    assert_eq!(v["counters"]["total"], 2);
    let buckets = v["series"]["buckets"].as_array().unwrap();
    assert!(!buckets.is_empty());
    let reqs: u64 = buckets.iter().map(|b| b["reqs"].as_u64().unwrap()).sum();
    assert_eq!(reqs, 2);
    // the recent ring is sent whole (the page filters it client-side)
    assert_eq!(v["recent"].as_array().unwrap().len(), 2);

    // A future `since` is an empty range; the lifetime counters and the
    // recent ring are unaffected by the filter.
    let resp = app
        .clone()
        .oneshot(get_req(&format!(
            "/dashboard/api/stats?since={}",
            now + 3600
        )))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v["range"]["counters"]["total"], 0);
    assert!(v["range"]["counters"]["success_rate"].is_null());
    assert!(v["series"]["buckets"].as_array().unwrap().is_empty());
    assert_eq!(v["counters"]["total"], 2);
    assert_eq!(v["recent"].as_array().unwrap().len(), 2);

    // The backend filter scopes the aggregates to one backend: only the
    // chat request ran on backend 0 (the 404 never acquired a slot), and
    // the lifetime counters follow the filter as well.
    let resp = app
        .clone()
        .oneshot(get_req("/dashboard/api/stats?since=0&backend=0"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v["counters"]["total"], 1);
    assert_eq!(v["range"]["counters"]["total"], 1);
    assert_eq!(v["range"]["counters"]["ok"], 1);
    assert_eq!(v["range"]["counters"]["client_errors"], 0);
    let buckets = v["series"]["buckets"].as_array().unwrap();
    let reqs: u64 = buckets.iter().map(|b| b["reqs"].as_u64().unwrap()).sum();
    assert_eq!(reqs, 1);
    let recent = v["recent"].as_array().unwrap();
    assert_eq!(recent.len(), 1);
    assert_eq!(recent[0]["backend"], 0);
    assert_eq!(recent[0]["slot"], 0);

    // A backend that never got traffic yields zero statistics (the
    // series keeps the full timeline, all zero).
    let resp = app
        .clone()
        .oneshot(get_req("/dashboard/api/stats?since=0&backend=7"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v["counters"]["total"], 0);
    assert_eq!(v["range"]["counters"]["total"], 0);
    let buckets = v["series"]["buckets"].as_array().unwrap();
    assert!(!buckets.is_empty());
    for b in buckets {
        assert_eq!(b["reqs"], 0);
    }
    assert!(v["recent"].as_array().unwrap().is_empty());

    // The `cached` scope selects the records served from the result
    // cache. None of this test's requests were cache hits (and the 404
    // never ran on a backend), so the scope is empty: zero counters, an
    // all-zero timeline, an empty recent ring.
    let resp = app
        .clone()
        .oneshot(get_req("/dashboard/api/stats?since=0&backend=cached"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v["counters"]["total"], 0);
    assert_eq!(v["range"]["counters"]["total"], 0);
    let buckets = v["series"]["buckets"].as_array().unwrap();
    assert!(!buckets.is_empty());
    for b in buckets {
        assert_eq!(b["reqs"], 0);
    }
    assert!(v["recent"].as_array().unwrap().is_empty());

    // A bad `since` value is rejected with a 400.
    let resp = app
        .clone()
        .oneshot(get_req("/dashboard/api/stats?since=abc"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 400);
    drain(resp).await;

    // The `coalesced` and `coalesced_groups` scopes are accepted like
    // `cached`. Nothing in this test coalesced, so both are empty.
    for scope in ["coalesced", "coalesced_groups"] {
        let resp = app
            .clone()
            .oneshot(get_req(&format!(
                "/dashboard/api/stats?since=0&backend={scope}"
            )))
            .await
            .expect("resp");
        assert_eq!(resp.status(), 200, "backend={scope} accepted");
        let v = read_body(resp).await;
        assert_eq!(v["counters"]["total"], 0, "scope {scope}");
        assert_eq!(v["range"]["counters"]["total"], 0, "scope {scope}");
        assert!(v["recent"].as_array().unwrap().is_empty(), "scope {scope}");
    }

    // A bad `backend` value is rejected with a 400 too.
    let resp = app
        .oneshot(get_req("/dashboard/api/stats?backend=abc"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 400);
    drain(resp).await;
}

#[tokio::test]
async fn dashboard_coalesced_scopes_track_group_records() {
    // A dashboard with coalescing enabled: two concurrent identical
    // requests form one group (a leader on backend 0 plus a follower).
    let mock = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("tempdir");
    let cfg = Config::new(
        vec![BackendConf {
            url: mock.url(),
            n_slots: 2,
            slot_save_path: None,
            kv_cache: true,
            model_id: None,
            role: BackendRole::Both,
        }],
        100, // words per block
        500, // big threshold words
        0.6, // LCP threshold
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0,
    )
    .with_coalesce_requests(true);
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
    let sm = Arc::new(SlotManager::new(&cfg.backends, clients.clone()));
    let spec = lpcache::plugins::PluginSpec::new("dashboard", json!({}));
    let dashboard = lpcache::plugins::load_dashboard(
        &lpcache::plugins::Registry::with_builtins(),
        std::slice::from_ref(&spec),
    )
    .expect("load dashboard")
    .expect("dashboard spec present");
    let state = AppState {
        config: Arc::new(cfg),
        clients,
        sm,
        sf: Arc::new(SingleFlight::new()),
        prefilter: None,
        result_store: None,
        request_log: None,
        payload_log: None,
        dashboard: Some(dashboard),
        accounting: None,
        identity: None,
        meta_store: Arc::new(MetaStore::new()),
    };
    let app = router(state);

    // Slow the backend so the two requests overlap, then fire them
    // concurrently: one leader, one follower, ONE backend call.
    mock.state.set_chat_body_delay(Duration::from_millis(400));
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "coalesce please" }]
    });
    let (r1, r2) = tokio::join!(
        app.clone().oneshot(post_json(&body)),
        app.clone().oneshot(post_json(&body))
    );
    let r1 = r1.expect("resp");
    let r2 = r2.expect("resp");
    assert_eq!(r1.status().as_u16(), 200);
    assert_eq!(r2.status().as_u16(), 200);
    to_bytes(r1.into_body(), usize::MAX).await.expect("body");
    to_bytes(r2.into_body(), usize::MAX).await.expect("body");
    assert_eq!(mock.state.calls.lock().await.chat_bodies.len(), 1);

    // `?backend=coalesced`: the single follower only (no backend index,
    // no slot — the follower never acquires one).
    let resp = app
        .clone()
        .oneshot(get_req("/dashboard/api/stats?backend=coalesced"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v["counters"]["total"], 1);
    assert_eq!(v["counters"]["coalesced_followers"], 1);
    let recent = v["recent"].as_array().unwrap();
    assert_eq!(recent.len(), 1);
    assert_eq!(recent[0]["coalesced"], true);
    assert!(recent[0]["backend"].is_null());
    assert!(recent[0]["slot"].is_null());

    // `?backend=coalesced_groups`: the whole group — the leader (backend
    // 0, unflagged) plus the follower (no backend, flagged).
    let resp = app
        .clone()
        .oneshot(get_req("/dashboard/api/stats?backend=coalesced_groups"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v["counters"]["total"], 2);
    assert_eq!(v["counters"]["coalesced_followers"], 1);
    let recent = v["recent"].as_array().unwrap();
    assert_eq!(recent.len(), 2);
    let followers = recent.iter().filter(|r| r["coalesced"] == true).count();
    let leaders = recent.iter().filter(|r| r["coalesced"] == false).count();
    assert_eq!(followers, 1, "exactly one follower row");
    assert_eq!(leaders, 1, "exactly one leader row");
    for r in recent {
        if r["coalesced"] == true {
            assert!(r["backend"].is_null());
            assert!(r["slot"].is_null());
        } else {
            assert_eq!(r["backend"], 0);
            assert_eq!(r["slot"], 0);
        }
    }

    // The unfiltered view keeps both requests and the follower count.
    let resp = app
        .clone()
        .oneshot(get_req("/dashboard/api/stats"))
        .await
        .expect("resp");
    let v = read_body(resp).await;
    assert_eq!(v["counters"]["total"], 2);
    assert_eq!(v["counters"]["coalesced_followers"], 1);
}

#[tokio::test]
async fn dashboard_routes_excluded_from_request_log_and_aggregates() {
    // State with both the request log and the dashboard enabled.
    let mock = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("tempdir");
    let log_path = td.path().join("req.log");
    let cfg = Config::new(
        vec![BackendConf {
            url: mock.url(),
            n_slots: 2,
            slot_save_path: None,
            kv_cache: true,
            model_id: None,
            role: BackendRole::Both,
        }],
        100, // words per block
        500, // big threshold words
        0.6, // LCP threshold
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0,
    )
    .with_request_log(log_path.clone(), 0, 5, None);
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
    let sm = Arc::new(SlotManager::new(&cfg.backends, clients.clone()));
    let specs = cfg.plugin_specs().expect("plugin specs");
    let request_log = lpcache::plugins::load_request_loggers(
        &lpcache::plugins::Registry::with_builtins(),
        &specs,
    )
    .expect("load request log")
    .expect("request log spec present");
    request_log.prepare().expect("prepare request log");
    let spec = lpcache::plugins::PluginSpec::new("dashboard", json!({}));
    let dashboard = lpcache::plugins::load_dashboard(
        &lpcache::plugins::Registry::with_builtins(),
        std::slice::from_ref(&spec),
    )
    .expect("load dashboard")
    .expect("dashboard spec present");
    let state = AppState {
        config: Arc::new(cfg),
        clients,
        sm,
        sf: Arc::new(SingleFlight::new()),
        prefilter: None,
        result_store: None,
        request_log: Some(request_log),
        payload_log: None,
        dashboard: Some(dashboard),
        accounting: None,
        identity: None,
        meta_store: Arc::new(MetaStore::new()),
    };
    let app = router(state);

    // The dashboard's own routes, polled the way the page would.
    for _ in 0..3 {
        let resp = app
            .clone()
            .oneshot(get_req("/dashboard/api/stats"))
            .await
            .expect("resp");
        assert_eq!(resp.status(), 200);
        drain(resp).await;
    }
    let resp = app
        .clone()
        .oneshot(get_req("/dashboard"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    drain(resp).await;

    // One real request.
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hello world" }]
    });
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    read_body(resp).await; // dropping the body records the request

    // The aggregates see only the chat request.
    let resp = app
        .clone()
        .oneshot(get_req("/dashboard/api/stats"))
        .await
        .expect("resp");
    let v = read_body(resp).await;
    assert_eq!(v["counters"]["total"], 1);
    assert_eq!(v["counters"]["ok"], 1);
    assert_eq!(v["recent"].as_array().unwrap().len(), 1);

    // The request log holds exactly one record (the chat request) — the
    // dashboard's page/stats requests were never logged.
    let content = std::fs::read_to_string(&log_path).expect("read log");
    let (_, records) = parse_xlf(&content);
    assert_eq!(records.len(), 1);
    assert_eq!(
        records[0].get("cs-uri"),
        Some(&"/v1/chat/completions".to_string())
    );
}

#[tokio::test]
async fn dashboard_custom_path() {
    let (state, _mock, _td) =
        make_state_dashboard(json!({ "path": "/stats" }), true, RoutingPolicy::default()).await;
    let app = router(state);

    let resp = app.clone().oneshot(get_req("/stats")).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let bytes = to_bytes(resp.into_body(), usize::MAX).await.expect("body");
    let html = String::from_utf8(bytes.to_vec()).expect("utf8");
    assert!(
        html.contains("/stats/api/stats"),
        "custom stats path in page"
    );

    let resp = app
        .clone()
        .oneshot(get_req("/stats/api/stats"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    assert!(read_body(resp).await["counters"]["total"].is_number());

    // The default path is not mounted.
    let resp = app.oneshot(get_req("/dashboard")).await.expect("resp");
    assert_eq!(resp.status(), 404);
    drain(resp).await;
}

#[tokio::test]
async fn dashboard_restores_report_the_api_call_duration() {
    // Self-restore save-skip is pinned OFF: this test exercises the save
    // timing of *both* requests (the second is a self-restore, which the
    // default configuration would skip saving).
    let (state, mock, _td) = make_state_dashboard(json!({}), false, RoutingPolicy::Lru).await;
    let app = router(state);

    // The same big request (600 words > the 500-word threshold) twice: the
    // first finds no saved KV cache to restore (no candidate), runs a full
    // prefill, and saves the KV cache to its slot on completion; the second
    // finds the saved cache as a restore candidate, lands on the other
    // (never used) slot, and issues the restore API call to load it there.
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": words(600) }]
    });
    for _ in 0..2 {
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        assert_eq!(resp.status(), 200);
        read_body(resp).await; // dropping the body records the request
    }
    let restores = mock.state.restores().await;
    assert_eq!(restores.len(), 1, "only the second request restored");

    let resp = app
        .clone()
        .oneshot(get_req("/dashboard/api/stats"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    let recent = v["recent"].as_array().unwrap();
    assert_eq!(recent.len(), 2);
    // req1 (the older row): no restore candidate existed, so no restore
    // call was made and the duration field is absent from the JSON.
    assert_eq!(recent[0]["restored"], false);
    assert!(recent[0].get("restore_ms").is_none());
    // req2 (the newer row): the restore API call was made and its duration
    // is reported as a non-negative number.
    assert_eq!(recent[1]["restored"], true);
    assert_eq!(recent[1]["restore_call"], "ok");
    assert!(
        recent[1]["restore_ms"].as_f64().is_some_and(|ms| ms >= 0.0),
        "restore_ms missing on row {:?}",
        recent[1]
    );
    // Both requests are big, so both completed a KV cache save — each row
    // reports the total duration of its action=save API call.
    let s1 = recent[0]
        .get("save_ms")
        .and_then(Value::as_f64)
        .expect("save_ms on req1");
    let s2 = recent[1]
        .get("save_ms")
        .and_then(Value::as_f64)
        .expect("save_ms on req2");
    assert!(s1 >= 0.0 && s2 >= 0.0);
    // The KV Cache tab's per-key entry tallies the restored requests and
    // sums their restore API call durations; its save total is the sum of
    // both requests' save durations (compared with a tolerance — both are
    // sums of wall-clock sub-millisecond durations, and exact f64 equality
    // has flaked by a ulp under parallel test load).
    let kv = v["kv_cache"].as_array().unwrap();
    assert_eq!(kv.len(), 1);
    assert_eq!(kv[0]["count"], 1);
    // The live-slot tag (the proxy's in-memory meta mirror): req2's
    // restore + save left the key's KV running on the second slot, so
    // the tag reports backend 0 / slot 1 (the merge keeps the newest
    // tag — req1's save had tagged slot 0 with the same key).
    assert_eq!(kv[0]["live_backend"], 0);
    assert_eq!(kv[0]["live_slot"], 1);
    assert!(
        kv[0]["restore_ms"].as_f64().is_some_and(|ms| ms >= 0.0),
        "kv restore total: {:?}",
        kv[0]
    );
    let total_save = kv[0]["save_ms"].as_f64().expect("kv save total");
    assert!(
        (total_save - (s1 + s2)).abs() <= 1e-6,
        "kv save total {total_save:?} != s1 + s2 = {s1:?} + {s2:?}"
    );
}

#[tokio::test]
async fn dashboard_kv_cache_rows_carry_the_full_key_for_pin_control() {
    // The KV Cache tab's pin control needs each row's key in its full
    // 64-hex form (the pin endpoint rejects the 16-char log form): the
    // stats payload carries `key_full` per row, and POSTing it to
    // `/_control/meta/pin|unpin` flips the row's `pinned` marker on the
    // next poll.
    let (state, _mock, _td) = make_state_dashboard(json!({}), true, RoutingPolicy::Lru).await;
    // `state` outlives the router (the cleanup simulation below resyncs
    // its meta store), so the router gets a clone.
    let app = router(state.clone());

    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": words(600) }]
    });
    for _ in 0..2 {
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        assert_eq!(resp.status(), 200);
        read_body(resp).await; // dropping the body records the request
    }

    // The KV Cache tab row carries the key in full: the 64-hex sha256 the
    // proxy computes for the conversation, and the row's `key` is its
    // first 16 hex chars.
    let resp = app
        .clone()
        .oneshot(get_req("/dashboard/api/stats"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    let kv = v["kv_cache"].as_array().unwrap();
    assert_eq!(kv.len(), 1);
    let key_full = kv[0]["key_full"]
        .as_str()
        .expect("key_full on row")
        .to_string();
    assert_eq!(key_full.len(), 64);
    assert_eq!(key_full, expected_key(&words(600)));
    assert_eq!(kv[0]["key"], &key_full[..16]);
    assert_eq!(kv[0]["pinned"], false);
    // the pin precheck: the row's meta file exists (the save wrote it),
    // so the page renders an active pin button (exact full-key match
    // against the proxy's mirror of META_DIR).
    assert_eq!(kv[0]["meta_exists"], true);

    // Pin via the operator endpoint with the row's full key (what the
    // page's `kvPin` does)...
    let resp = app
        .clone()
        .oneshot(post_req("/_control/meta/pin", &json!({ "key": key_full })))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    assert_eq!(read_body(resp).await["pinned"], true);

    // ...and the row's marker flips on the next poll (the page re-polls
    // right after a successful pin).
    let resp = app
        .clone()
        .oneshot(get_req("/dashboard/api/stats"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    assert_eq!(read_body(resp).await["kv_cache"][0]["pinned"], true);

    // Unpin restores cleanup eligibility.
    let resp = app
        .clone()
        .oneshot(post_req(
            "/_control/meta/unpin",
            &json!({ "key": key_full }),
        ))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    let resp = app
        .clone()
        .oneshot(get_req("/dashboard/api/stats"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    assert_eq!(read_body(resp).await["kv_cache"][0]["pinned"], false);

    // Simulate the entry being cleaned up (what the META_MAX LRU /
    // chain-depth passes do): remove the meta file and re-sync the
    // in-memory mirror. The row's pin precheck must flip to
    // `meta_exists: false` (the page renders a DISABLED button, so a
    // click can no longer throw), and pinning it now is a 404 with a
    // message explaining why.
    let meta_path =
        lpcache::hashing::locate_meta(&state.config.meta_dir, &state.config.model_id, &key_full)
            .expect("meta on disk");
    std::fs::remove_file(&meta_path).expect("remove meta");
    state.meta_store.resync(&state.config.meta_dir);

    let resp = app
        .clone()
        .oneshot(get_req("/dashboard/api/stats"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    assert_eq!(read_body(resp).await["kv_cache"][0]["meta_exists"], false);

    let resp = app
        .clone()
        .oneshot(post_req("/_control/meta/pin", &json!({ "key": key_full })))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 404);
    let v = read_body(resp).await;
    assert!(
        v["error"]
            .as_str()
            .unwrap()
            .starts_with("no meta file for this key"),
        "actionable 404 body"
    );

    // The page itself wires the pin control: the JS POSTs the row's full
    // key to the proxy's own operator endpoints (same-origin; `/_control/`
    // traffic is excluded from the request log and the aggregates).
    let resp = app
        .clone()
        .oneshot(get_req("/dashboard"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    let html = String::from_utf8(
        to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("body")
            .to_vec(),
    )
    .expect("utf8");
    assert!(html.contains("kvPin("), "pin control JS");
    assert!(html.contains("/_control/meta/pin"), "pin endpoint wired in");
    assert!(
        html.contains("/_control/meta/unpin"),
        "unpin endpoint wired in"
    );
}
