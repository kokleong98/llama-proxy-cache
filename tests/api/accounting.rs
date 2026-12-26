//! Accounting plugin e2e (`ACCOUNTING_DIR`): the JSONL usage spool,
//! the operator-route exclusion and the KV-restore/resource fields.
//!
//! The shared harness (the `make_state*` builders, `ServedProxy`, the
//! request helpers) lives in the crate root (`tests/api.rs`); `use
//! crate::*` pulls it in.

use crate::*;

/// A state with the built-in `accounting` plugin loaded from an
/// `accounting` plugin spec (the one synthesized from `ACCOUNTING_DIR`) —
/// the same dynamic loading path the `lpcache` binary uses
/// (`load_accounting`). The spool dir is created by `prepare` (the
/// binary does the same at startup).
async fn make_state_accounting(
    spool_dir: std::path::PathBuf,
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
    .with_accounting(Some(spool_dir.clone()), 64);
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
    let sm = Arc::new(SlotManager::new(&cfg.backends, clients.clone()));
    let (prefilter, result_store) = load_prefilter(&cfg);
    let specs = cfg.plugin_specs().expect("plugin specs");
    let accounting =
        lpcache::plugins::load_accounting(&lpcache::plugins::Registry::with_builtins(), &specs)
            .expect("load accounting")
            .expect("accounting spec present");
    accounting.prepare().expect("prepare accounting spool");
    accounting.start();
    let state = AppState {
        config: Arc::new(cfg),
        clients,
        sm,
        sf: Arc::new(SingleFlight::new()),
        prefilter,
        result_store,
        request_log: None,
        payload_log: None,
        dashboard: None,
        accounting: Some(accounting),
        identity: None,
        meta_store: Arc::new(MetaStore::new()),
    };
    (state, mock, td)
}

/// Wait (bounded, 5s) for the accounting writer thread to append the
/// first record to the day's spool file, returning its day and path. The
/// writer appends asynchronously after the response completes — and
/// creates the day file before flushing its first round — so tests poll
/// for the record itself, not just the file's existence.
async fn wait_for_spool_file(spool_dir: &std::path::Path) -> (String, std::path::PathBuf) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(entries) = std::fs::read_dir(spool_dir) {
            let mut files: Vec<std::path::PathBuf> = entries
                .filter_map(|e| e.ok())
                .map(|e| e.path())
                .filter(|p| {
                    p.file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.starts_with("accounting-") && n.ends_with(".jsonl"))
                })
                .collect();
            if !files.is_empty() {
                files.sort();
                let path = files.remove(0);
                if let Ok(content) = std::fs::read_to_string(&path)
                    && !content.trim().is_empty()
                {
                    let name = path
                        .file_name()
                        .expect("file name")
                        .to_string_lossy()
                        .to_string();
                    let day = name
                        .strip_prefix("accounting-")
                        .and_then(|n| n.strip_suffix(".jsonl"))
                        .unwrap_or("unknown")
                        .to_string();
                    return (day, path);
                }
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for a spool record in {}",
            spool_dir.display()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn accounting_spool_writes_jsonl_records() {
    let td = tempfile::tempdir().expect("tempdir");
    let spool_dir = td.path().join("spool");
    let (state, _mock, _td) = make_state_accounting(spool_dir.clone()).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hello world" }]
    });
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    // Draining the body drops the pending record, handing it to the
    // spool queue; the writer thread appends it asynchronously.
    read_body(resp).await;

    let (day, path) = wait_for_spool_file(&spool_dir).await;
    let content = std::fs::read_to_string(&path).expect("spool file");
    let lines: Vec<&str> = content.trim().lines().collect();
    assert_eq!(lines.len(), 1, "one record per request: {content}");
    let v: Value = serde_json::from_str(lines[0]).expect("json line");
    assert_eq!(v["v"], 1);
    assert_eq!(v["method"], "POST");
    assert_eq!(v["uri"], "/v1/chat/completions");
    assert_eq!(v["status"], 200);
    assert_eq!(v["model"], "m1");
    assert_eq!(v["stream"], false);
    assert_eq!(v["key"], &expected_key("hello world")[..16]);
    assert_eq!(v["backend"], 0);
    // The mock's fixed `usage`.
    assert_eq!(v["prompt_tokens"], 10);
    assert_eq!(v["completion_tokens"], 5);
    assert_eq!(v["cached_tokens"], 8);
    assert!(v["duration_ms"].as_f64().expect("duration_ms") >= 0.0);
    assert!(
        v["ts"].as_str().expect("ts").starts_with(&day),
        "ts: {} (day: {day})",
        v["ts"]
    );
    // tower::oneshot carries no ConnectInfo (like the request log's
    // `c-ip`).
    assert!(v.get("client_ip").is_none());
}

#[tokio::test]
async fn accounting_skips_operator_control_routes() {
    let td = tempfile::tempdir().expect("tempdir");
    let spool_dir = td.path().join("spool");
    let (state, _mock, _td) = make_state_accounting(spool_dir.clone()).await;
    let app = router(state);
    // Operator traffic (`/_control/...`) is excluded — an out-of-range
    // index keeps the 404 without changing backend state.
    let resp = app
        .clone()
        .oneshot(post_req("/_control/backends/99/drain", &json!({})))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 404);
    read_body(resp).await;
    // A normal request right after still produces exactly one record:
    // the control request was never handed to the accounting.
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hello world" }]
    });
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    read_body(resp).await;
    let (day, path) = wait_for_spool_file(&spool_dir).await;
    // Bounded grace for a (wrongly) queued control record to land.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let content = std::fs::read_to_string(&path).expect("spool file");
    let lines: Vec<&str> = content.trim().lines().collect();
    assert_eq!(
        lines.len(),
        1,
        "only the chat request is accounted: {content}"
    );
    let v: Value = serde_json::from_str(lines[0]).expect("json line");
    assert_eq!(v["uri"], "/v1/chat/completions");
    assert!(v["ts"].as_str().expect("ts").starts_with(&day));
}

#[tokio::test]
async fn accounting_records_kv_restore_and_resource_fields() {
    let td = tempfile::tempdir().expect("tempdir");
    let spool_dir = td.path().join("spool");
    let (state, _mock, _td) = make_state_accounting(spool_dir.clone()).await;
    let app = router(state);
    // 1st big request (> 500 words): no meta exists yet -> no restore
    // candidate, the KV is saved.
    let a = words(600);
    let body1 = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": a.clone() }]
    });
    let resp = app.clone().oneshot(post_json(&body1)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    read_body(resp).await; // dropping the body records the request
    // 2nd request: the same prefix plus a tail -> the closest-prefix
    // restore of the 1st request's KV (a wire restore under the free/LRU
    // tier, a zero-wire warm skip under the KeyAffinity default, which
    // picks the idle slot already running the candidate).
    let b = format!("{a} tail x y z");
    let body2 = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": b.clone() }]
    });
    let resp = app.clone().oneshot(post_json(&body2)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    read_body(resp).await;

    // Both records land in the day's file; poll for the second one (the
    // writer appends asynchronously).
    let (_day, path) = wait_for_spool_file(&spool_dir).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let lines: Vec<Value> = loop {
        let content = std::fs::read_to_string(&path).expect("spool file");
        let lines: Vec<Value> = content
            .trim()
            .lines()
            .map(|l| serde_json::from_str(l).expect("json line"))
            .collect();
        if lines.len() >= 2 || tokio::time::Instant::now() > deadline {
            break lines;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(lines.len(), 2, "one record per request: {lines:?}");

    // Record 1: big, saved (save_ms timed), no restore candidate existed.
    let key_a = expected_key(&a);
    let r1 = &lines[0];
    assert_eq!(r1["is_big"], true);
    assert_eq!(r1["n_words"], 600);
    assert_eq!(r1["key_full"].as_str().expect("key_full"), key_a);
    assert!(r1["save_ms"].as_f64().expect("save_ms on req1") >= 0.0);
    // No meta existed -> no restore candidate -> no restore attempt (the
    // dashboard's recent view coerces this to `false` for display).
    assert!(r1.get("restored").is_none(), "no restore attempt: {r1}");
    assert!(r1.get("restore_call").is_none());
    assert!(r1.get("restore_candidate").is_none());

    // Record 2: the tail request's restore decision picked the first
    // request's KV — either a wire restore (`ok`, free/LRU slot) or a
    // zero-wire warm skip (`skipped`, the KeyAffinity default picks the
    // idle slot already running the candidate). Either way the restore
    // diagnostics carry the candidate and the ratios.
    let key_b = expected_key(&b);
    let r2 = &lines[1];
    assert_eq!(r2["key_full"].as_str().expect("key_full"), key_b);
    assert_eq!(r2["restored"], true);
    let restore_call = r2["restore_call"].as_str().expect("restore_call on req2");
    assert!(
        restore_call == "ok" || restore_call == "skipped",
        "restore_call: {restore_call}"
    );
    if restore_call == "ok" {
        assert!(r2["restore_ms"].as_f64().expect("restore_ms on req2") >= 0.0);
    } else {
        assert!(
            r2.get("restore_ms").is_none(),
            "a skipped restore makes no wire call: {r2}"
        );
    }
    assert_eq!(
        r2["restore_candidate"].as_str().expect("restore_candidate"),
        &key_a[..16],
        "the closest cached prefix is the first request's key"
    );
    assert_eq!(r2["lcp_ratio"], 1.0, "prefix extension: selection ratio 1");
    // The save-skip similarity shares the candidate's blocks over the
    // request's own — within (0, 1] (the tail may add a partial block).
    let save_sim = r2["save_sim"].as_f64().expect("save_sim on req2");
    assert!(save_sim > 0.0 && save_sim <= 1.0, "save_sim: {save_sim}");

    // The per-request resource samples are present on every record.
    for r in [&lines[0], &lines[1]] {
        assert!(r["cpu_ms"].as_f64().expect("cpu_ms") >= 0.0);
        assert!(r["disk_read_bytes"].is_number(), "disk_read_bytes: {r}");
        assert!(r["disk_write_bytes"].is_number(), "disk_write_bytes: {r}");
        assert!(r["ram_bytes"].as_u64().expect("ram_bytes") > 0);
        assert!(r["peak_ram_bytes"].as_u64().expect("peak_ram_bytes") > 0);
    }
}
