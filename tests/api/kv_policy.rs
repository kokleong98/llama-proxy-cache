//! KV save-policy e2e: the self-restore and similarity save skips
//! (warm + cold), the meta-pin control endpoints and the
//! filesystem-safe filename contract.
//!
//! The shared harness (the `make_state*` builders, `ServedProxy`, the
//! request helpers) lives in the crate root (`tests/api.rs`); `use
//! crate::*` pulls it in.

use crate::dashboard::make_state_dashboard;
use crate::*;

#[tokio::test]
async fn self_restore_skips_the_kv_save_by_default() {
    // Default (`SKIP_SAVE_ON_SELF_RESTORE=true`): a big request that
    // successfully restores its own key does not re-save the KV cache —
    // the file already holds that key's state — so `action=save` happens
    // once for two identical requests, and the skipped row reports no
    // save duration.
    let (state, mock, _td) = make_state_dashboard(json!({}), true, RoutingPolicy::Lru).await;
    let app = router(state);

    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": words(600) }]
    });
    // req1: no saved cache exists yet -> full prefill -> KV save.
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    read_body(resp).await; // dropping the body records the request
    assert_eq!(mock.state.saves().await.len(), 1);
    // req2 (same key): the LCP scan finds its own saved cache and the
    // restore loads it successfully -> the redundant save is skipped.
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    read_body(resp).await;
    assert_eq!(mock.state.saves().await.len(), 1, "self-restore re-saved");
    assert_eq!(mock.state.restores().await.len(), 1);

    let resp = app
        .clone()
        .oneshot(get_req("/dashboard/api/stats"))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    let recent = v["recent"].as_array().unwrap();
    assert_eq!(recent.len(), 2);
    // req1 (the older row): no restore, one save.
    let s1 = recent[0]
        .get("save_ms")
        .and_then(Value::as_f64)
        .expect("save_ms on req1");
    assert!(recent[0].get("restore_ms").is_none());
    // req2 (the newer row): restored, but the save was skipped, so the row
    // reports the restore duration and no save duration.
    assert_eq!(recent[1]["restored"], true);
    assert!(
        recent[1]["restore_ms"].as_f64().is_some_and(|ms| ms >= 0.0),
        "restore_ms missing on row {:?}",
        recent[1]
    );
    assert!(
        recent[1].get("save_ms").is_none(),
        "skipped save must not report a duration: {:?}",
        recent[1]
    );
    // The KV Cache tab: one restored request; the save total is req1's
    // save only (the skipped save contributes nothing).
    let kv = v["kv_cache"].as_array().unwrap();
    assert_eq!(kv.len(), 1);
    assert_eq!(kv[0]["count"], 1);
    assert_eq!(kv[0]["save_ms"].as_f64(), Some(s1));
}

#[tokio::test]
async fn skipped_save_writes_no_meta_to_disk_or_store() {
    // Proves the write-through rule on a skipped save: when a self-restore
    // skips the KV save, the meta write is skipped with it — neither the
    // meta file on disk nor the in-memory MetaStore gains an entry (and no
    // new slot tag is written; the key's entry survives only because it was
    // saved by the first request).
    let (state, mock, _td) = make_state(2, None).await;
    let app = router(state.clone());
    let model = "llama.cpp";

    let body = json!({
        "model": BACKEND_MODEL,
        "stream": false,
        "messages": [{ "role": "user", "content": words(600) }]
    });
    // req1: no saved cache -> full prefill -> KV save + meta write.
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    read_body(resp).await;
    let saves1 = mock.state.saves().await.len();
    let store_len1 = state.meta_store.len();
    let disk1 = lpcache::hashing::scan_all_meta(&state.config.meta_dir).len();
    assert_eq!(
        (saves1, store_len1, disk1),
        (1, 1, 1),
        "req1 must save once"
    );
    let key1 = lpcache::hashing::scan_all_meta(&state.config.meta_dir)[0]
        .key
        .clone();

    // req2 (same key): self-restore -> the save (and its meta write) is
    // skipped.
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    read_body(resp).await;
    assert_eq!(
        mock.state.saves().await.len(),
        saves1,
        "self-restore re-saved"
    );

    // The skipped save wrote no meta: neither on disk nor in the store.
    assert!(
        lpcache::hashing::meta_exists(&state.config.meta_dir, model, &key1),
        "req1's meta must still be on disk"
    );
    assert_eq!(
        lpcache::hashing::scan_all_meta(&state.config.meta_dir).len(),
        disk1,
        "skipped save wrote a meta file"
    );
    assert_eq!(
        state.meta_store.len(),
        store_len1,
        "skipped save inserted a store entry"
    );
    // The only store entry is still req1's key (a skip never re-tags: the
    // slot already ran it from the restore — the tag came from the
    // successful restore, not from a save).
    let snap = state.meta_store.snapshot();
    assert_eq!(snap.len(), 1);
    assert_eq!(snap[0].key, key1);
    assert!(
        state.meta_store.live_slot(&key1).is_some(),
        "restore must have tagged the slot"
    );
}

#[tokio::test]
async fn pin_endpoint_protects_entry_from_lru_prune() {
    // E2E for the KV cache pin (the operator pin): `POST /_control/meta/pin`
    // persists `pinned: true` into the meta file (disk first — it survives a
    // restart) and mirrors it into the in-memory store; a pinned entry then
    // survives the `META_MAX` LRU prune (`prune_meta` never removes it, and
    // it does not count toward the bound).
    let (state, _mock, _td) = make_state(2, None).await;
    let app = router(state.clone());
    let model = BACKEND_MODEL;
    let key = expected_key("pin me");

    // Unknown key -> 404 (no meta file to pin).
    let resp = app
        .clone()
        .oneshot(post_req(
            "/_control/meta/pin",
            &json!({ "key": expected_key("nope") }),
        ))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 404);

    // Seed the meta file on disk (a save would normally do this).
    lpcache::hashing::write_meta(
        &state.config.meta_dir,
        &key,
        "pin me",
        &["b".into()],
        100,
        model,
    )
    .expect("write meta");
    // The store is still cold (the write went straight to disk): the pin
    // must mirror the flag even before the next resync.
    assert!(state.meta_store.is_empty());

    // Pin.
    let resp = app
        .clone()
        .oneshot(post_req("/_control/meta/pin", &json!({ "key": key })))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v["key"], key);
    assert_eq!(v["pinned"], true);

    // Disk carries the flag (write-through: disk first)...
    let on_disk = lpcache::hashing::scan_all_meta(&state.config.meta_dir)
        .into_iter()
        .find(|m| m.key == key)
        .expect("meta on disk");
    assert!(on_disk.pinned);
    // ...and the in-memory store mirrors it (is_pinned + pinned_keys).
    assert!(state.meta_store.is_pinned(&key));
    assert_eq!(state.meta_store.pinned_keys(), vec![key.clone()]);

    // LRU prune: the pinned entry survives (it also does not count toward
    // the bound — with max=1 and one pinned file, nothing is pruned).
    let pruned = lpcache::hashing::prune_meta(&state.config.meta_dir, 1);
    assert!(pruned.is_empty(), "pinned entry was pruned: {pruned:?}");
    assert!(lpcache::hashing::meta_exists(
        &state.config.meta_dir,
        model,
        &key
    ));

    // Unpin -> 200: the flag clears on disk and in the store, and the
    // entry is back in the LRU pool — with a second, OLDER unpinned file
    // and max=1, the older one prunes while this one (the newer) stays.
    let older_key = expected_key("older unpinned");
    lpcache::hashing::write_meta(
        &state.config.meta_dir,
        &older_key,
        "older",
        &["b".into()],
        100,
        model,
    )
    .expect("write meta");
    // Give the older file an older timestamp (the LRU "oldest" key).
    let older_path = state
        .config
        .meta_dir
        .join(lpcache::hashing::meta_basename(model, &older_key));
    let mut older_meta: lpcache::hashing::Meta =
        serde_json::from_str(&std::fs::read_to_string(&older_path).expect("read")).expect("meta");
    older_meta.timestamp = 1.0;
    lpcache::hashing::write_meta_meta(&state.config.meta_dir, &older_meta).expect("write meta");

    let resp = app
        .clone()
        .oneshot(post_req("/_control/meta/unpin", &json!({ "key": key })))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v["pinned"], false);
    assert!(!state.meta_store.is_pinned(&key));
    assert!(state.meta_store.pinned_keys().is_empty());
    let on_disk = lpcache::hashing::scan_all_meta(&state.config.meta_dir)
        .into_iter()
        .find(|m| m.key == key)
        .expect("meta on disk");
    assert!(!on_disk.pinned);
    // Now that it is unpinned again, the LRU prune treats it as a normal
    // entry: the older (unpinned) file is pruned, this one stays.
    let pruned = lpcache::hashing::prune_meta(&state.config.meta_dir, 1);
    assert_eq!(pruned, vec![(older_key.clone(), model.to_string())]);
    assert!(lpcache::hashing::meta_exists(
        &state.config.meta_dir,
        model,
        &key
    ));
}

#[tokio::test]
async fn pin_endpoint_rejects_malformed_body() {
    let (state, _mock, _td) = make_state(2, None).await;
    let app = router(state);
    // missing key / empty key / non-string key -> 400
    for body in [json!({}), json!({ "key": "" }), json!({ "key": 42 })] {
        let resp = app
            .clone()
            .oneshot(post_req("/_control/meta/pin", &body))
            .await
            .expect("resp");
        assert_eq!(resp.status(), 400, "body {body} must be a 400");
        let v = read_body(resp).await;
        assert!(
            v["error"].as_str().is_some(),
            "body {body} must carry an error"
        );
    }
}

#[tokio::test]
async fn pin_endpoint_rejects_non_hex_keys() {
    // The key names the meta file under META_DIR (`locate_meta` joins it
    // into a path): anything that is not a 64-char lowercase-hex sha256
    // must be rejected
    // before it touches disk — a path-style key would otherwise escape
    // META_DIR (the same class as the KV basename sanitization).
    let (state, _mock, _td) = make_state(2, None).await;
    let app = router(state);
    let hostile: Vec<String> = vec![
        "../../../tmp/evil".into(),     // traversal
        "/tmp/evil".into(),             // absolute path
        "a/b".into(),                   // separator
        "..".into(),                    // dotdot
        "a..b".into(),                  // embedded dotdot
        "z".repeat(64),                 // right length, wrong alphabet
        "A".repeat(64),                 // right length, uppercase hex (documented 400)
        "a".repeat(63),                 // too short
        "a".repeat(65),                 // too long
        format!("{}g", "a".repeat(63)), // 64 chars, one non-hex
    ];
    for key in &hostile {
        for path in ["/_control/meta/pin", "/_control/meta/unpin"] {
            let resp = app
                .clone()
                .oneshot(post_req(path, &json!({ "key": key })))
                .await
                .expect("resp");
            assert_eq!(resp.status(), 400, "key {key:?} on {path} must be a 400");
            let v = read_body(resp).await;
            assert!(
                v["error"].as_str().is_some(),
                "key {key:?} must carry an error"
            );
        }
    }
    // A well-formed 64-hex key passes validation and reaches the disk
    // logic: no meta file for it -> 404 (not 400).
    let resp = app
        .oneshot(post_req(
            "/_control/meta/pin",
            &json!({ "key": "f".repeat(64) }),
        ))
        .await
        .expect("resp");
    assert_eq!(resp.status(), 404);
}

#[tokio::test]
async fn path_style_backend_model_id_yields_valid_kv_filenames() {
    // A backend reporting its model as a full path (llama-server launched
    // with `-m /data/models/Llama-3.2-1B.gguf`) must still produce
    // filenames llama-server's fs_validate_filename accepts: the proxy
    // sanitizes the model prefix (hashing::sanitize_model_prefix). The mock
    // enforces the same validation rules as the real backend, so an
    // unsanitized basename would be rejected with 400 here — exactly the
    // live failure this guards against.
    let model = "/data/models/Llama-3.2-1B-Instruct-Q8_0.gguf";
    let kv = tempfile::tempdir().expect("kv dir");
    let mock = MockLlama::start_with_save_dir(model, kv.path()).await;
    let td = tempfile::tempdir().expect("meta dir");
    let cfg = Config::new(
        vec![BackendConf {
            url: mock.url(),
            n_slots: 2,
            slot_save_path: Some(kv.path().to_string_lossy().into_owned()),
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
    );
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
    // LRU: request 2 lands on the fresh slot (0,1), so its restore is a
    // real wire call (recorded), not a warm self-restore skip.
    let sm = Arc::new(
        SlotManager::new(&cfg.backends, clients.clone()).with_routing_policy(RoutingPolicy::Lru),
    );
    let (prefilter, result_store) = load_prefilter(&cfg);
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
        accounting: None,
        identity: None,
        meta_store: Arc::new(MetaStore::new()),
    };
    let app = router(state);

    // The key is computed over the RAW model id (the path); only the
    // filename is sanitized.
    let prefix = format!("promptPath {}", words(518));
    let key = lpcache::hashing::prefix_key_sha256(&format!("{model}\n{prefix}"));
    let kv_name = lpcache::hashing::kv_basename(model, &key);
    let meta_name = lpcache::hashing::meta_basename(model, &key);
    // Sanity: the sanitized name is what llama-server accepts.
    assert!(kv_name.starts_with("_data_models_"), "{kv_name}");
    assert!(!kv_name.contains('/'), "{kv_name}");

    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": prefix.clone() }]
    });
    // Request 1: big -> served, KV saved under the sanitized name (the mock
    // would 400 on anything else).
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if !mock.state.saves().await.is_empty() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for save"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let saves = mock.state.saves().await;
    assert_eq!(saves, vec![(0usize, kv_name.clone())], "saves: {saves:?}");
    // The KV file landed in the save dir under the sanitized name — and
    // nothing else (no escape, no second file).
    assert!(kv.path().join(&kv_name).exists());
    let mut entries: Vec<String> = std::fs::read_dir(kv.path())
        .expect("read kv dir")
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    entries.sort();
    assert_eq!(entries, vec![kv_name.clone()], "save dir contents");
    // The meta file carries the sanitized prefix too.
    assert!(td.path().join(&meta_name).exists(), "meta {meta_name}");

    // Request 2 (same key): the restore wire call uses the same sanitized
    // name. LRU sends it to the fresh slot (0,1), hence slot index 1.
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    let restores = mock.state.restores().await;
    assert_eq!(
        restores,
        vec![(1usize, kv_name.clone())],
        "restores: {restores:?}"
    );
}

#[tokio::test]
async fn warm_self_restore_skips_save_when_meta_exists() {
    // Single slot: every repeat of the same big request finds its own key
    // already running in the only slot — a warm ("already running") no-op
    // restore with no backend call. With `SKIP_SAVE_ON_SELF_RESTORE` (the
    // default) and the meta file still on disk, the redundant save is
    // skipped: the meta's presence is the file-health probe that stands in
    // for the missing restore call.
    let (state, mock, _td) = make_state(1, None).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": words(600) }]
    });
    // req1: no saved cache exists yet -> full prefill -> one KV save.
    // req2/req3: warm self-restores -> saves skipped.
    for i in 0..3 {
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        assert_eq!(resp.status(), 200, "request {i}");
        let _ = to_bytes(resp.into_body(), usize::MAX).await;
    }
    assert_eq!(
        mock.state.saves().await.len(),
        1,
        "warm self-restore re-saved"
    );
    // req2/req3 made no backend `action=restore` call (the slot was already
    // running the key), yet all three chats ran.
    assert!(
        mock.state.restores().await.is_empty(),
        "warm restore made an API call: {:?}",
        mock.state.restores().await
    );
    assert_eq!(mock.state.chat_bodies().await.len(), 3);
}

#[tokio::test]
async fn warm_self_restore_heals_missing_meta() {
    // The warm self-restore skip trusts the KV file only while the meta
    // file is still on disk: remove the meta between repeats (a prune or
    // manual cleanup) and the next request's post-request save re-writes the
    // pair (heal) — save call + meta file reappear.
    let (state, mock, td) = make_state(1, None).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": words(600) }]
    });
    // req1 saves (and writes the meta); req2 is a warm self-restore with the
    // meta present -> skip.
    for i in 0..2 {
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        assert_eq!(resp.status(), 200, "request {i}");
        let _ = to_bytes(resp.into_body(), usize::MAX).await;
    }
    assert_eq!(mock.state.saves().await.len(), 1);
    // simulate a prune / cleanup removing the meta file
    let metas: Vec<_> = std::fs::read_dir(td.path())
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.file_name()
                .is_some_and(|n| n.to_string_lossy().ends_with(".meta.json"))
        })
        .collect();
    assert_eq!(metas.len(), 1);
    std::fs::remove_file(&metas[0]).unwrap();
    // req3: warm self-restore again, but the meta is gone -> the save heals
    // the pair (KV file + meta file reappear).
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    assert_eq!(mock.state.saves().await.len(), 2, "missing meta not healed");
    let metas: Vec<_> = std::fs::read_dir(td.path())
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.file_name()
                .is_some_and(|n| n.to_string_lossy().ends_with(".meta.json"))
        })
        .collect();
    assert_eq!(metas.len(), 1, "meta file not re-written by the heal save");
}

/// Count the `.meta.json` files in the state's meta dir (the test's
/// `META_DIR` tempdir).
fn count_metas(td: &tempfile::TempDir) -> usize {
    std::fs::read_dir(td.path())
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.file_name()
                .is_some_and(|n| n.to_string_lossy().ends_with(".meta.json"))
        })
        .count()
}

#[tokio::test]
async fn skip_save_similarity_th_skips_high_similarity_extension() {
    // `SKIP_SAVE_SIMILARITY_TH=0.8`: req1 (600 words = 6 blocks) saves its
    // KV. req2 extends it by 50 words (7 blocks, lcp 6 — block similarity
    // 6/7 ≈ 0.857 > 0.8): the restore succeeds (warm — the single slot
    // already runs the candidate, no backend call), but the post-request
    // save + meta write are skipped: the new KV adds little beyond the
    // candidate's, so the KV save API call is saved.
    let (state, mock, td) = make_state_inner(
        1,
        None,
        false,
        DEFAULT_STREAM_QUEUE_SIZE,
        None,
        RoutingPolicy::default(),
        0.8,
    )
    .await;
    let app = router(state);

    let req1 = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": words(600) }]
    });
    let resp = app.clone().oneshot(post_json(&req1)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    assert_eq!(mock.state.saves().await.len(), 1, "req1 must save");

    // req2: a strict prefix extension of req1 (first 600 words identical).
    let req2 = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": words(650) }]
    });
    let resp = app.clone().oneshot(post_json(&req2)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    assert_eq!(
        mock.state.saves().await.len(),
        1,
        "high-similarity extension re-saved (sim 6/7 > 0.8)"
    );
    // The restore was the warm (already-running) no-op — no backend call.
    assert!(
        mock.state.restores().await.is_empty(),
        "warm restore made an API call: {:?}",
        mock.state.restores().await
    );
    // The meta write is part of the skip: only req1's meta is on disk.
    assert_eq!(count_metas(&td), 1, "skipped save must not write a meta");
}

#[tokio::test]
async fn skip_save_similarity_th_equality_skips() {
    // The skip fires when the similarity *meets or exceeds* the
    // threshold (`>=`): with `th = 6/7` exactly the extension's block
    // similarity (lcp 6 of 7 request blocks), the save is skipped.
    let (state, mock, td) = make_state_inner(
        1,
        None,
        false,
        DEFAULT_STREAM_QUEUE_SIZE,
        None,
        RoutingPolicy::default(),
        6.0 / 7.0,
    )
    .await;
    let app = router(state);

    for n in [600, 650] {
        let body = json!({
            "model": "m1",
            "stream": false,
            "messages": [{ "role": "user", "content": words(n) }]
        });
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        assert_eq!(resp.status(), 200, "request {n}");
        let _ = to_bytes(resp.into_body(), usize::MAX).await;
    }
    assert_eq!(
        mock.state.saves().await.len(),
        1,
        "sim == th must skip (inclusive >=)"
    );
    // The meta write is part of the skip: only req1's meta is on disk.
    assert_eq!(count_metas(&td), 1, "skipped save must not write a meta");
}

#[tokio::test]
async fn skip_save_similarity_th_zero_keeps_always_save() {
    // `SKIP_SAVE_SIMILARITY_TH=0` (pinned; the production default is 0.85):
    // the rule is disabled and a high-similarity extension saves as before.
    let (state, mock, _td) = make_state(1, None).await;
    let app = router(state);

    for n in [600, 650] {
        let body = json!({
            "model": "m1",
            "stream": false,
            "messages": [{ "role": "user", "content": words(n) }]
        });
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        assert_eq!(resp.status(), 200, "request {n}");
        let _ = to_bytes(resp.into_body(), usize::MAX).await;
    }
    assert_eq!(mock.state.saves().await.len(), 2, "th=0 must save");
}
