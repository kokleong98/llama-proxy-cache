//! Request-log plugin e2e: the W3C-XLF records (the pipeline
//! fields, the restore candidate + LCP ratio, the streaming perf and
//! delivered-bytes fields, failed requests, rotation and the keep
//! bound).
//!
//! The shared harness (the `make_state*` builders, `ServedProxy`, the
//! request helpers) lives in the crate root (`tests/api.rs`); `use
//! crate::*` pulls it in.

use crate::*;

/// Like [`make_state`], but with the built-in `request_log` plugin enabled
/// through the same config → spec → registry path the `lpcache` binary
/// uses (`with_request_log` synthesizes the spec, the registry
/// instantiates the logger, `prepare` runs at startup). Returns the state
/// plus the log file path.
async fn make_state_request_log(
    max_bytes: u64,
    keep: usize,
    policy: RoutingPolicy,
) -> (AppState, MockLlama, tempfile::TempDir, std::path::PathBuf) {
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
    .with_request_log(log_path.clone(), max_bytes, keep, None);
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
    let sm = Arc::new(SlotManager::new(&cfg.backends, clients.clone()).with_routing_policy(policy));
    let (prefilter, result_store) = load_prefilter(&cfg);
    let specs = cfg.plugin_specs().expect("plugin specs");
    let request_log = lpcache::plugins::load_request_loggers(
        &lpcache::plugins::Registry::with_builtins(),
        &specs,
    )
    .expect("load request log")
    .expect("request log spec present");
    request_log.prepare().expect("prepare request log");
    let state = AppState {
        config: Arc::new(cfg),
        clients,
        sm,
        sf: Arc::new(SingleFlight::new()),
        prefilter,
        result_store,
        request_log: Some(request_log),
        payload_log: None,
        dashboard: None,
        accounting: None,
        identity: None,
        meta_store: Arc::new(MetaStore::new()),
    };
    (state, mock, td, log_path)
}

/// A chat-completions POST with an explicit `User-Agent` and
/// `Content-Length` (in-process requests don't get one automatically;
/// the request log's `cs-bytes` is taken from the header).
fn post_json_ua(body: &Value, ua: &str) -> axum::http::Request<Body> {
    let raw = body.to_string();
    axum::http::Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("content-type", "application/json")
        .header("content-length", raw.len())
        .header("user-agent", ua)
        .body(Body::from(raw))
        .expect("request")
}

/// Parse one XLF file: validates the 4 header lines and returns the
/// `#Fields:` names plus one field → value map per record line.
pub(crate) fn parse_xlf(
    content: &str,
) -> (Vec<String>, Vec<std::collections::HashMap<String, String>>) {
    let mut lines = content.lines();
    let line1 = lines.next().expect("header line 1");
    assert!(line1.starts_with("#Software: lpcache-plugins/"), "{line1}");
    assert_eq!(lines.next().expect("header line 2"), "#Version: 1.0");
    assert_eq!(
        lines.next().expect("header line 3"),
        "#Date-format: %Y-%m-%dT%H:%M:%S.%fZ"
    );
    let fields_line = lines.next().expect("header line 4");
    let fields: Vec<String> = fields_line
        .strip_prefix("#Fields: ")
        .expect("#Fields: prefix")
        .split(' ')
        .map(str::to_string)
        .collect();
    let records = lines
        .map(|line| {
            let vals = line.split(' ').collect::<Vec<_>>();
            assert_eq!(vals.len(), fields.len(), "field count: {line}");
            fields
                .iter()
                .cloned()
                .zip(vals.into_iter().map(str::to_string))
                .collect()
        })
        .collect();
    (fields, records)
}

#[tokio::test]
async fn request_log_writes_xlf_record() {
    let (state, _mock, _td, log_path) =
        make_state_request_log(0, 5, RoutingPolicy::default()).await; // 0 = no rotation
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hello world" }]
    });
    let raw = body.to_string();
    let resp = app
        .clone()
        .oneshot(post_json_ua(&body, "lpcache-test/1.0"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    // Draining the body drops the pending record, writing it to the file.
    read_body(resp).await;

    let content = std::fs::read_to_string(&log_path).expect("log file");
    let (_fields, records) = parse_xlf(&content);
    assert_eq!(records.len(), 1, "one record per request: {content}");
    let rec = &records[0];
    // W3C fields.
    assert_eq!(rec["cs-method"], "POST");
    assert_eq!(rec["cs-uri"], "/v1/chat/completions");
    assert_eq!(rec["c-ip"], "-", "tower::oneshot carries no ConnectInfo");
    assert_eq!(rec["cs(User-Agent)"], "lpcache-test/1.0");
    let dt = &rec["datetime"];
    assert!(dt.ends_with('Z') && dt.len() == 24, "datetime: {dt}");
    let cs_time: f64 = rec["cs-time"].parse().expect("cs-time");
    assert!(cs_time >= 0.0);
    assert_eq!(
        rec["cs-bytes"],
        raw.len().to_string(),
        "from Content-Length"
    );
    assert_eq!(rec["sc-status"], "200");
    let sc_bytes: u64 = rec["sc-bytes"].parse().expect("sc-bytes");
    assert!(sc_bytes > 0, "response bytes counted");
    // lpcache pipeline fields (small request: no restore attempt, no
    // prefilter, no coalescing, no failure).
    assert_eq!(rec["lpcache-model"], "m1");
    assert_eq!(rec["lpcache-stream"], "false");
    assert_eq!(rec["lpcache-key"], &expected_key("hello world")[..16]);
    assert_eq!(rec["lpcache-n-words"], "2");
    assert_eq!(rec["lpcache-is-big"], "false");
    assert_eq!(rec["lpcache-backend"], "0");
    assert!(
        rec["lpcache-slot"] == "0" || rec["lpcache-slot"] == "1",
        "slot: {}",
        rec["lpcache-slot"]
    );
    assert_eq!(
        rec["lpcache-restored"], "-",
        "no restore attempt on small requests"
    );
    assert_eq!(
        rec["lpcache-restore-call"], "-",
        "no restore attempt on small requests"
    );
    assert_eq!(
        rec["lpcache-restore-candidate"], "-",
        "no restore attempt on small requests"
    );
    assert_eq!(
        rec["lpcache-lcp-ratio"], "-",
        "no restore attempt on small requests"
    );
    assert_eq!(rec["lpcache-cache-hit"], "-", "no prefilter enabled");
    assert_eq!(rec["lpcache-coalesced"], "-");
    assert_eq!(rec["lpcache-reason"], "-", "the request completed normally");
    // performance fields: the mock's fixed `usage`/`timings`.
    assert_eq!(rec["lpcache-prompt-tokens"], "10");
    assert_eq!(rec["lpcache-completion-tokens"], "5");
    assert_eq!(rec["lpcache-cached-tokens"], "8");
    assert_eq!(rec["lpcache-prefill-ms"], "25.00");
    assert_eq!(rec["lpcache-gen-ms"], "15.00");
    assert_eq!(rec["lpcache-prefill-tps"], "400.0");
    assert_eq!(rec["lpcache-gen-tps"], "333.3");
    assert_eq!(rec["lpcache-ttft-ms"], "-", "non-streaming has no ttft");
    // resource fields: the proxy process's own CPU time, disk I/O and
    // resident memory (numeric wherever the platform can sample; the
    // disk and memory counters fall back to `-` on systems where they
    // are unavailable; the memory fields are point-in-time gauges).
    let cpu_ms: f64 = rec["lpcache-cpu-ms"].parse().expect("cpu-ms");
    assert!(cpu_ms >= 0.0, "cpu-ms: {}", rec["lpcache-cpu-ms"]);
    for f in [
        "lpcache-disk-read-bytes",
        "lpcache-disk-write-bytes",
        "lpcache-ram-bytes",
        "lpcache-peak-ram-bytes",
    ] {
        assert!(
            rec[f] == "-" || rec[f].parse::<u64>().is_ok(),
            "{f}: {}",
            rec[f]
        );
    }
}

#[tokio::test]
async fn request_log_records_restore_candidate_and_lcp_ratio() {
    // The XLF record carries the restore decision the LCP scan made: the
    // best candidate key it picked (which differs from the request's own
    // key for a closest-prefix match), the LCP ratio (the selection
    // metric, `lcp / min(both)`) and the save-sim (the
    // `SKIP_SAVE_SIMILARITY_TH` metric, `lcp / len(request blocks)` —
    // below 1.0 for a prefix extension).
    let (state, _mock, _td, log_path) = make_state_request_log(0, 5, RoutingPolicy::Lru).await;
    let app = router(state);
    let a = words(600);
    let body1 = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": a.clone() }]
    });
    let resp = app
        .clone()
        .oneshot(post_json_ua(&body1, "lpcache-test/1.0"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    read_body(resp).await;

    // 2nd request: same prefix + a tail shorter than one block -> the LCP
    // scan finds the first request's key as the best candidate (all 6
    // blocks match, ratio 1.0).
    let b = format!("{a} tail x y z");
    let body2 = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": b.clone() }]
    });
    let resp = app
        .clone()
        .oneshot(post_json_ua(&body2, "lpcache-test/1.0"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    read_body(resp).await;

    let content = std::fs::read_to_string(&log_path).expect("log file");
    let (_fields, records) = parse_xlf(&content);
    assert_eq!(records.len(), 2, "one record per request: {content}");
    // 1st request: no meta existed yet -> no candidate.
    let rec1 = &records[0];
    assert_eq!(rec1["lpcache-key"], &expected_key(&a)[..16]);
    assert_eq!(rec1["lpcache-restored"], "-", "no restore attempt");
    assert_eq!(rec1["lpcache-restore-candidate"], "-", "no candidate yet");
    assert_eq!(rec1["lpcache-lcp-ratio"], "-", "no candidate yet");
    assert_eq!(rec1["lpcache-save-sim"], "-", "no candidate yet");
    // 2nd request: the candidate is the first request's key (differs from
    // the request's own key — a closest-prefix match), ratio 1.000.
    let rec2 = &records[1];
    assert_eq!(rec2["lpcache-key"], &expected_key(&b)[..16]);
    assert_ne!(
        rec2["lpcache-key"], rec2["lpcache-restore-candidate"],
        "closest-prefix match: candidate differs from the request key"
    );
    assert_eq!(rec2["lpcache-restore-candidate"], &expected_key(&a)[..16]);
    assert_eq!(rec2["lpcache-lcp-ratio"], "1.000");
    // The save-sim is the shared prefix's share of the REQUEST's blocks:
    // the candidate covers 6 of the request's 7 blocks (the request
    // extends it by a partial 7th block) -> 6/7 = 0.857, NOT 1.000 like
    // the selection ratio.
    assert_eq!(rec2["lpcache-save-sim"], "0.857");
    assert_eq!(rec2["lpcache-restored"], "true");
    assert_eq!(rec2["lpcache-restore-call"], "ok");
}

#[tokio::test]
async fn request_log_stream_writes_perf_fields() {
    // Streaming: the proxy-side ttft is measured by the reader; the
    // backend `usage`/`timings` arrive in the stream's final chunk.
    let (state, _mock, _td, log_path) =
        make_state_request_log(0, 5, RoutingPolicy::default()).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": true,
        "messages": [{ "role": "user", "content": "perf check stream" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _bytes = to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("stream body");

    let content = std::fs::read_to_string(&log_path).expect("log file");
    let (_fields, records) = parse_xlf(&content);
    assert_eq!(records.len(), 1);
    let rec = &records[0];
    assert_eq!(rec["lpcache-stream"], "true");
    let ttft: f64 = rec["lpcache-ttft-ms"].parse().expect("ttft-ms");
    assert!(
        ttft >= 0.0,
        "ttft measured by the proxy: {}",
        rec["lpcache-ttft-ms"]
    );
    assert_eq!(rec["lpcache-prompt-tokens"], "10");
    assert_eq!(rec["lpcache-completion-tokens"], "5");
    assert_eq!(rec["lpcache-cached-tokens"], "8");
    assert_eq!(rec["lpcache-prefill-ms"], "25.00");
    assert_eq!(rec["lpcache-gen-ms"], "15.00");
    assert_eq!(rec["lpcache-prefill-tps"], "400.0");
    assert_eq!(rec["lpcache-gen-tps"], "333.3");
}

#[tokio::test]
async fn request_log_stream_request_counts_delivered_bytes() {
    let (state, _mock, _td, log_path) =
        make_state_request_log(0, 5, RoutingPolicy::default()).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": true,
        "messages": [{ "role": "user", "content": "hi there" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let bytes = to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("stream body");
    let sse_len = bytes.len() as u64;
    assert!(sse_len > 0);

    let content = std::fs::read_to_string(&log_path).expect("log file");
    let (_fields, records) = parse_xlf(&content);
    assert_eq!(records.len(), 1);
    let rec = &records[0];
    assert_eq!(rec["lpcache-stream"], "true");
    assert_eq!(rec["sc-status"], "200");
    assert_eq!(
        rec["sc-bytes"],
        sse_len.to_string(),
        "every SSE byte counted"
    );
    assert_eq!(rec["lpcache-reason"], "-");
}

#[tokio::test]
async fn request_log_logs_failed_request_without_pipeline() {
    let (state, _mock, _td, log_path) =
        make_state_request_log(0, 5, RoutingPolicy::default()).await;
    let app = router(state);
    // Invalid JSON: the handler fails before it builds the pipeline view,
    // so the record still exists (the middleware logs it) with the
    // lpcache fields all `-`.
    let req = axum::http::Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("content-type", "application/json")
        .body(Body::from("{not json"))
        .expect("request");
    let resp = app.clone().oneshot(req).await.expect("resp");
    assert_eq!(resp.status(), 422);
    read_body(resp).await;

    let content = std::fs::read_to_string(&log_path).expect("log file");
    let (_fields, records) = parse_xlf(&content);
    assert_eq!(records.len(), 1);
    let rec = &records[0];
    assert_eq!(rec["sc-status"], "422");
    assert_eq!(rec["cs-method"], "POST");
    assert_eq!(rec["lpcache-model"], "-", "no pipeline view was attached");
    assert_eq!(rec["lpcache-reason"], "-");
}

#[tokio::test]
async fn request_log_rotates_and_bounds_keep() {
    // max_bytes small enough that a few records rotate the file (the 33
    // field names make each file header large, so the threshold sits
    // between one and a few records); keep=2 caps the rotated generations.
    let (state, _mock, _td, log_path) =
        make_state_request_log(2048, 2, RoutingPolicy::default()).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hello world" }]
    });
    // Send until two rotations happened (or give up).
    let gen2 = log_path.with_extension("log.2");
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    for _ in 0..50 {
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        assert_eq!(resp.status(), 200);
        read_body(resp).await;
        if gen2.exists() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "expected two rotations ({} bytes so far)",
            std::fs::metadata(&log_path).map(|m| m.len()).unwrap_or(0)
        );
    }
    let gen1 = log_path.with_extension("log.1");
    // One more request: a rotation leaves the current file missing until
    // the next record recreates it.
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    read_body(resp).await;
    assert!(gen1.exists(), "at least one rotation");
    assert!(gen2.exists(), "at least two rotations");
    // keep=2: no generation beyond `.2` survives.
    assert!(!log_path.with_extension("log.3").exists());
    // Every existing generation starts with a fresh XLF header and parses.
    for p in [log_path.clone(), gen1, gen2] {
        let content = std::fs::read_to_string(&p).expect("read generation");
        let (_fields, records) = parse_xlf(&content);
        if !records.is_empty() {
            for rec in &records {
                assert_eq!(rec["sc-status"], "200");
            }
        }
    }
    // The rotated generations hold the overflowed records.
    for p in [
        log_path.with_extension("log.1"),
        log_path.with_extension("log.2"),
    ] {
        let records = parse_xlf(&std::fs::read_to_string(&p).expect("read")).1;
        assert!(!records.is_empty(), "{p:?} must hold rotated records");
    }
}
