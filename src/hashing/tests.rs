use super::*;
use serde_json::json;
use std::path::Path;
use std::time::Duration;

#[test]
fn raw_prefix_joins_and_strips() {
    let msgs = vec![
        json!({"role": "user", "content": "  hello  "}),
        json!({"role": "assistant", "content": "world"}),
        json!({"role": "user", "content": "   "}),
    ];
    assert_eq!(raw_prefix(&msgs), "hello\n\nworld");
}

#[test]
fn raw_prefix_empty_and_missing_content() {
    assert_eq!(raw_prefix(&[]), "");
    let msgs = vec![json!({"role": "user"})];
    assert_eq!(raw_prefix(&msgs), "");
    let msgs = vec![json!({"role": "user", "content": null})];
    assert_eq!(raw_prefix(&msgs), "");
}

#[test]
fn raw_prefix_non_string_content() {
    let msgs = vec![json!({"role": "user", "content": 42})];
    assert_eq!(raw_prefix(&msgs), "42");
}

#[test]
fn words_basic_lowercase_and_split() {
    assert_eq!(
        words_from_text("Hello, World! hello"),
        vec!["hello", "world", "hello"]
    );
}

#[test]
fn words_underscore_and_digits() {
    assert_eq!(words_from_text("a_b c9 d-e"), vec!["a_b", "c9", "d", "e"]);
}

#[test]
fn words_no_word_chars() {
    assert!(words_from_text("   \n\n  ").is_empty());
    assert!(words_from_text("!!! ???").is_empty());
}

#[test]
fn block_hashes_chunking() {
    let blocks = block_hashes_from_text("a b c d e", 2);
    assert_eq!(blocks.len(), 3);
    assert_eq!(blocks[0], prefix_key_sha256("a b"));
    assert_eq!(blocks[1], prefix_key_sha256("c d"));
    assert_eq!(blocks[2], prefix_key_sha256("e"));
}

#[test]
fn block_hashes_empty_text() {
    assert!(block_hashes_from_text("", 100).is_empty());
    assert!(block_hashes_from_text("!!!", 100).is_empty());
}

#[test]
fn lcp_cases() {
    let a = vec!["1".into(), "2".into(), "3".into(), "4".into()];
    let b = vec!["1".into(), "2".into(), "x".into(), "y".into()];
    assert_eq!(lcp_blocks(&a, &b), 2);
    assert_eq!(lcp_blocks(&a, &a), 4);
    assert_eq!(lcp_blocks(&a, &[]), 0);
    assert_eq!(lcp_blocks(&["1".into()], &["1".into(), "2".into()]), 1);
    assert_eq!(lcp_blocks(&[], &[]), 0);
}

#[test]
fn sha256_known_vectors() {
    assert_eq!(
        prefix_key_sha256(""),
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    assert_eq!(
        prefix_key_sha256("abc"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
}
#[test]
fn meta_roundtrip() {
    let td = tempfile::tempdir().unwrap();
    let blocks = vec!["aa".into(), "bb".into()];
    write_meta(td.path(), "key1", "prefix text", &blocks, 100, "model-x").unwrap();
    let metas = scan_all_meta(td.path());
    assert_eq!(metas.len(), 1);
    assert_eq!(metas[0].key, "key1");
    assert_eq!(metas[0].model_id, "model-x");
    assert_eq!(metas[0].prefix_len, "prefix text".chars().count());
    assert_eq!(metas[0].wpb, 100);
    assert_eq!(metas[0].blocks, blocks);
    assert!(metas[0].timestamp > 0.0);
    // the file is written under the model-prefixed name
    assert!(td.path().join("model-x_key1.meta.json").exists());
}

#[test]
fn meta_basename_lowercases_model() {
    assert_eq!(meta_basename("My_Model", "k"), "my_model_k.meta.json");
    assert_eq!(
        meta_basename("Llama-3.2-1B-Instruct-Q4_K_M", "abc123"),
        "llama-3.2-1b-instruct-q4_k_m_abc123.meta.json"
    );
}

#[test]
fn locate_meta_prefixed_legacy_and_suffix_shapes() {
    let td = tempfile::tempdir().unwrap();
    // the current model-prefixed name (write_meta uses it)
    write_meta(td.path(), "k1", "p", &["b".into()], 100, "M1").unwrap();
    assert_eq!(
        locate_meta(td.path(), "M1", "k1").as_deref(),
        Some(td.path().join("m1_k1.meta.json").as_path())
    );
    // a legacy bare name is still found (with any model id — it is bare)
    std::fs::write(td.path().join("k2.meta.json"), "{}").unwrap();
    assert_eq!(
        locate_meta(td.path(), "M1", "k2").as_deref(),
        Some(td.path().join("k2.meta.json").as_path())
    );
    // a name whose prefix differs in casing is found by key suffix
    std::fs::write(td.path().join("M1_k3.meta.json"), "{}").unwrap();
    assert_eq!(
        locate_meta(td.path(), "m1", "k3").as_deref(),
        Some(td.path().join("M1_k3.meta.json").as_path())
    );
    // missing -> None
    assert_eq!(locate_meta(td.path(), "M1", "zz"), None);
}

#[test]
fn write_meta_migrates_legacy_bare_file() {
    let td = tempfile::tempdir().unwrap();
    // a legacy bare file from a pre-model-prefix write
    std::fs::write(td.path().join("k.meta.json"), "{}").unwrap();
    write_meta(td.path(), "k", "p", &["b".into()], 100, "M").unwrap();
    // the prefixed file is written and the legacy one removed — the
    // key exists under exactly one name, and no temp file is left
    let leftovers: Vec<String> = std::fs::read_dir(td.path())
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(leftovers, vec!["m_k.meta.json"]);
}

#[test]
fn scan_skips_corrupt_and_wrong_extension() {
    let td = tempfile::tempdir().unwrap();
    std::fs::write(td.path().join("bad.meta.json"), "{not json").unwrap();
    std::fs::write(td.path().join("notes.txt"), "{}").unwrap();
    assert!(scan_all_meta(td.path()).is_empty());
}

#[test]
fn scan_missing_dir_returns_empty() {
    let metas = scan_all_meta(std::path::Path::new("/nonexistent-dir-xyz"));
    assert!(metas.is_empty());
}

#[test]
fn find_best_restore_candidate_filters_and_thresholds() {
    let td = tempfile::tempdir().unwrap();
    // wrong model -> ignored
    write_meta(
        td.path(),
        "k_other_model",
        "a",
        &["aa".into()],
        100,
        "other-model",
    )
    .unwrap();
    // wrong wpb -> ignored
    write_meta(td.path(), "k_other_wpb", "a", &["aa".into()], 50, "m1").unwrap();
    // full match
    write_meta(
        td.path(),
        "k_full",
        "a",
        &["aa".into(), "bb".into()],
        100,
        "m1",
    )
    .unwrap();
    // partial overlap (ratio 0.5 with req3)
    write_meta(
        td.path(),
        "k_partial",
        "a",
        &["aa".into(), "cc".into()],
        100,
        "m1",
    )
    .unwrap();

    let req = vec!["aa".into(), "bb".into()];
    let (key, ratio, lcp) = find_best_restore_candidate(td.path(), &req, 100, 0.6, "m1").unwrap();
    assert_eq!(key, "k_full");
    assert!((ratio - 1.0).abs() < f64::EPSILON);
    assert_eq!(lcp, 2);

    // nothing matches above threshold
    let req_none = vec!["zz".into(), "yy".into()];
    assert!(find_best_restore_candidate(td.path(), &req_none, 100, 0.6, "m1").is_none());

    // partial: ratio = 1/2 = 0.5 < 0.6 -> none
    let req3 = vec!["aa".into(), "yy".into()];
    assert!(find_best_restore_candidate(td.path(), &req3, 100, 0.6, "m1").is_none());

    // with threshold 0.5 the partial candidate qualifies (lcp 1 of 2)
    let (key, ratio, lcp) = find_best_restore_candidate(td.path(), &req3, 100, 0.5, "m1").unwrap();
    assert_eq!(key, "k_partial");
    assert!((ratio - 0.5).abs() < f64::EPSILON);
    assert_eq!(lcp, 1);
}

#[test]
fn find_best_prefers_highest_ratio() {
    let td = tempfile::tempdir().unwrap();
    // two candidates that both clear the threshold: the higher LCP
    // ratio must win
    write_meta(
        td.path(),
        "k_a",
        "a",
        &["aa".into(), "zz".into()],
        100,
        "m1",
    )
    .unwrap();
    write_meta(
        td.path(),
        "k_b",
        "a",
        &["aa".into(), "bb".into()],
        100,
        "m1",
    )
    .unwrap();
    let req = vec!["aa".into(), "bb".into()];
    // k_a ratio = 1/2 = 0.5, k_b ratio = 2/2 = 1.0; both qualify at th 0.4
    let (key, ratio, lcp) = find_best_restore_candidate(td.path(), &req, 100, 0.4, "m1").unwrap();
    assert_eq!(key, "k_b");
    assert!((ratio - 1.0).abs() < f64::EPSILON);
    assert_eq!(lcp, 2);
}

#[test]
fn block_similarity_prefix_share_of_request_blocks() {
    // no blocks -> 0.0 (a big request always has blocks, but the
    // degenerate input must not divide by zero)
    assert_eq!(block_similarity(0, 0), 0.0);
    assert_eq!(block_similarity(5, 0), 0.0);
    // identical keys: full coverage -> 1.0
    assert_eq!(block_similarity(8, 8), 1.0);
    // extension by one block on top of 8: 8/9
    assert!((block_similarity(8, 9) - 8.0 / 9.0).abs() < f64::EPSILON);
    // extension by four blocks: 8/12
    assert!((block_similarity(8, 12) - 2.0 / 3.0).abs() < f64::EPSILON);
    // divergent candidate: only the shared prefix counts (lcp 2 of 6)
    assert!((block_similarity(2, 6) - 1.0 / 3.0).abs() < f64::EPSILON);
    // no shared prefix at all
    assert_eq!(block_similarity(0, 6), 0.0);
    // an lcp larger than the request's block count is clamped
    assert_eq!(block_similarity(10, 4), 1.0);
}

#[test]
fn touch_meta_updates_timestamp() {
    let td = tempfile::tempdir().unwrap();
    write_meta(td.path(), "k", "p", &["b".into()], 100, "m").unwrap();
    let before = scan_all_meta(td.path())[0].timestamp;
    std::thread::sleep(Duration::from_millis(5));
    touch_meta(td.path(), "m", "k");
    let after = scan_all_meta(td.path())[0].timestamp;
    assert!(after >= before);
    // other fields preserved
    assert_eq!(scan_all_meta(td.path())[0].key, "k");

    // missing file -> warning only, no file created
    touch_meta(td.path(), "m", "nope");
    assert!(!td.path().join("m_nope.meta.json").exists());
}

#[test]
fn touch_meta_migrates_legacy_bare_name() {
    let td = tempfile::tempdir().unwrap();
    // a legacy bare file (pre-model-prefix write) is found by
    // locate_meta, touched, and rewritten under the prefixed name
    std::fs::write(
        td.path().join("k.meta.json"),
        r#"{"key":"k","model_id":"m","prefix_len":1,"wpb":100,"blocks":[],"timestamp":1.0}"#,
    )
    .unwrap();
    touch_meta(td.path(), "m", "k");
    assert!(td.path().join("m_k.meta.json").exists());
    assert!(!td.path().join("k.meta.json").exists());
}

#[test]
fn meta_exists_reports_file_presence() {
    let td = tempfile::tempdir().unwrap();
    assert!(!meta_exists(td.path(), "m", "k"), "nothing written yet");
    write_meta(td.path(), "k", "p", &["b".into()], 100, "m").unwrap();
    assert!(meta_exists(td.path(), "m", "k"));
    std::fs::remove_file(td.path().join("m_k.meta.json")).unwrap();
    assert!(!meta_exists(td.path(), "m", "k"), "file removed");
    // a legacy bare file still counts as present
    std::fs::write(td.path().join("old.meta.json"), "{}").unwrap();
    assert!(meta_exists(td.path(), "m", "old"));
    // a directory named like a meta file is not a meta file
    std::fs::create_dir(td.path().join("d.meta.json")).unwrap();
    assert!(!meta_exists(td.path(), "m", "d"));
}

fn set_meta_ts(dir: &Path, key: &str, ts: f64) {
    // the test metas are all written for model "m"
    let path = dir.join(meta_basename("m", key));
    let txt = std::fs::read_to_string(&path).unwrap();
    let mut m: Meta = serde_json::from_str(&txt).unwrap();
    m.timestamp = ts;
    std::fs::write(&path, serde_json::to_string_pretty(&m).unwrap()).unwrap();
}

#[test]
fn prune_meta_removes_oldest_beyond_limit() {
    let td = tempfile::tempdir().unwrap();
    for k in ["ka", "kb", "kc", "kd", "ke"] {
        write_meta(td.path(), k, "p", &[], 100, "m").unwrap();
    }
    // distinct timestamps, deliberately NOT in filename order
    set_meta_ts(td.path(), "ka", 50.0);
    set_meta_ts(td.path(), "kb", 10.0);
    set_meta_ts(td.path(), "kc", 90.0);
    set_meta_ts(td.path(), "kd", 30.0);
    set_meta_ts(td.path(), "ke", 70.0);
    let pruned = prune_meta(td.path(), 3);
    // two oldest removed, oldest first; each carries its meta's model id
    assert_eq!(
        pruned,
        vec![
            ("kb".to_string(), "m".to_string()),
            ("kd".to_string(), "m".to_string())
        ]
    );
    let remaining: Vec<String> = scan_all_meta(td.path())
        .iter()
        .map(|m| m.key.clone())
        .collect();
    assert_eq!(remaining.len(), 3);
    assert!(!remaining.contains(&"kb".to_string()));
    assert!(!remaining.contains(&"kd".to_string()));
    // idempotent: nothing left to prune
    assert!(prune_meta(td.path(), 3).is_empty());
}

#[test]
fn prune_meta_noop_under_limit_and_zero_max() {
    let td = tempfile::tempdir().unwrap();
    write_meta(td.path(), "k1", "p", &[], 100, "m").unwrap();
    write_meta(td.path(), "k2", "p", &[], 100, "m").unwrap();
    assert!(prune_meta(td.path(), 5).is_empty());
    assert!(prune_meta(td.path(), 0).is_empty());
    assert_eq!(scan_all_meta(td.path()).len(), 2);
    // missing dir -> no error, nothing pruned
    assert!(prune_meta(&td.path().join("nope"), 1).is_empty());
}

#[test]
fn prune_meta_corrupt_file_pruned_first() {
    let td = tempfile::tempdir().unwrap();
    write_meta(td.path(), "good", "p", &[], 100, "m").unwrap();
    set_meta_ts(td.path(), "good", 100.0);
    // a LEGACY bare corrupt name: no underscore, so the key is the
    // whole stem and the model id is unknown (empty)
    std::fs::write(td.path().join("bad.meta.json"), "not json").unwrap();
    let pruned = prune_meta(td.path(), 1);
    // unparseable file is treated as oldest
    assert_eq!(pruned, vec![("bad".to_string(), String::new())]);
    assert!(td.path().join("m_good.meta.json").exists());
}

#[test]
fn prune_meta_recovers_model_from_prefixed_corrupt_name() {
    let td = tempfile::tempdir().unwrap();
    write_meta(td.path(), "good", "p", &[], 100, "m").unwrap();
    set_meta_ts(td.path(), "good", 100.0);
    // a current-shape corrupt name: key + model recoverable from the
    // filename (the key is 64-hex, so the last underscore splits them)
    std::fs::write(td.path().join("m_bad.meta.json"), "not json").unwrap();
    let pruned = prune_meta(td.path(), 1);
    assert_eq!(pruned, vec![("bad".to_string(), "m".to_string())]);
    assert!(td.path().join("m_good.meta.json").exists());
}

#[test]
fn prune_meta_never_removes_pinned_and_excludes_them_from_bound() {
    let td = tempfile::tempdir().unwrap();
    // kp is pinned and OLDEST of all; ka..ke are unpinned, oldest->newest.
    for k in ["kp", "ka", "kb", "kc", "kd", "ke"] {
        write_meta(td.path(), k, "p", &[], 100, "m").unwrap();
    }
    set_meta_ts(td.path(), "kp", 1.0); // pinned, oldest
    for (i, k) in ["ka", "kb", "kc", "kd", "ke"].iter().enumerate() {
        set_meta_ts(td.path(), k, 10.0 + i as f64);
    }
    assert!(set_pinned(td.path(), "m", "kp", true).unwrap());

    // Pinned entries are never pruned and do not count toward the
    // bound: the 5 unpinned files are pruned down to max=2 (keep the
    // two newest, kd/ke); the pinned kp survives despite being oldest.
    let pruned = prune_meta(td.path(), 2);
    assert_eq!(
        pruned,
        vec![
            ("ka".to_string(), "m".to_string()),
            ("kb".to_string(), "m".to_string()),
            ("kc".to_string(), "m".to_string()),
        ]
    );
    let mut remaining: Vec<String> = scan_all_meta(td.path())
        .iter()
        .map(|m| m.key.clone())
        .collect();
    remaining.sort();
    assert_eq!(
        remaining,
        vec!["kd".to_string(), "ke".to_string(), "kp".to_string()]
    );

    // Unpinning puts the entry back in the LRU pool: kp (oldest) is now
    // pruned down to max=2, leaving the two newest (kd, ke).
    assert!(!set_pinned(td.path(), "m", "kp", false).unwrap());
    let pruned = prune_meta(td.path(), 2);
    assert_eq!(pruned, vec![("kp".to_string(), "m".to_string())]);
    let mut remaining: Vec<String> = scan_all_meta(td.path())
        .iter()
        .map(|m| m.key.clone())
        .collect();
    remaining.sort();
    assert_eq!(remaining, vec!["kd".to_string(), "ke".to_string()]);
}

#[test]
fn set_pinned_roundtrip_and_missing_key() {
    let td = tempfile::tempdir().unwrap();
    write_meta(td.path(), "k", "prefix text", &["b".into()], 100, "M").unwrap();
    let before = scan_all_meta(td.path()).into_iter().next().unwrap();
    // pin: the flag persists and every other field is untouched
    // (same timestamp, blocks, prefix_len — a pin never rewrites
    // the entry's data)
    assert!(set_pinned(td.path(), "M", "k", true).unwrap());
    let after = scan_all_meta(td.path()).into_iter().next().unwrap();
    assert!(after.pinned);
    assert_eq!(after.timestamp, before.timestamp);
    assert_eq!(after.blocks, before.blocks);
    assert_eq!(after.prefix_len, before.prefix_len);
    // unpin
    assert!(!set_pinned(td.path(), "M", "k", false).unwrap());
    let after = scan_all_meta(td.path()).into_iter().next().unwrap();
    assert!(!after.pinned);
    // no meta file -> NotFound (the endpoint maps it to a 404)
    let err = set_pinned(td.path(), "M", "zz", true).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
}

#[test]
fn meta_without_pinned_field_deserializes_unpinned() {
    // pre-pin meta files (written before the field existed) must keep
    // working: serde(default) reads them as unpinned
    let m: Meta = serde_json::from_str(
        r#"{"key":"k","model_id":"m","prefix_len":1,"wpb":100,"blocks":["b"],"timestamp":1.0}"#,
    )
    .unwrap();
    assert!(!m.pinned);
    // and the flag round-trips through serialization
    let txt = serde_json::to_string(&m).unwrap();
    let m2: Meta = serde_json::from_str(&txt).unwrap();
    assert!(!m2.pinned);
}

#[test]
fn clean_corrupt_meta_removes_bad_keeps_good() {
    let td = tempfile::tempdir().unwrap();
    write_meta(td.path(), "good", "p", &["b".into()], 100, "m").unwrap();
    // corrupt files in both name shapes: the legacy bare one and a
    // current model-prefixed one (the returned key drops the prefix)
    std::fs::write(td.path().join("badjson.meta.json"), "not json").unwrap();
    std::fs::write(td.path().join("badschema.meta.json"), r#"{"foo": 1}"#).unwrap();
    std::fs::write(td.path().join("m_badpref.meta.json"), "not json").unwrap();
    // a non-meta file in the dir is never touched
    std::fs::write(td.path().join("notes.txt"), "keep me").unwrap();
    let mut removed = clean_corrupt_meta(td.path());
    removed.sort();
    assert_eq!(
        removed,
        vec![
            "badjson".to_string(),
            "badpref".to_string(),
            "badschema".to_string()
        ]
    );
    assert!(td.path().join("m_good.meta.json").exists());
    assert!(td.path().join("notes.txt").exists());
    // idempotent: nothing corrupt left behind
    assert!(clean_corrupt_meta(td.path()).is_empty());
}

#[test]
fn clean_corrupt_meta_missing_and_empty_dir_noop() {
    let td = tempfile::tempdir().unwrap();
    // empty dir
    assert!(clean_corrupt_meta(td.path()).is_empty());
    // missing dir
    assert!(clean_corrupt_meta(&td.path().join("nope")).is_empty());
}

#[test]
fn clean_corrupt_meta_directory_named_like_meta_is_left_alone() {
    let td = tempfile::tempdir().unwrap();
    std::fs::create_dir(td.path().join("d.meta.json")).unwrap();
    // a directory is unreadable as a meta file and cannot be removed
    // with remove_file: it is warned about, not counted
    assert!(clean_corrupt_meta(td.path()).is_empty());
    assert!(td.path().join("d.meta.json").is_dir());
}

#[test]
fn kv_basename_lowercases_model_and_keeps_key() {
    assert_eq!(
        kv_basename("Llama-3.2-1B-Instruct-Q4_K_M", "abc123"),
        "llama-3.2-1b-instruct-q4_k_m_abc123"
    );
    assert_eq!(kv_basename("m1", "k"), "m1_k");
    assert_eq!(kv_basename("M1", "k"), "m1_k");
}

#[test]
fn kv_basename_sanitizes_path_style_model_ids() {
    // A default llama-server (no --alias) reports the full GGUF path
    // as its model id; the KV filename must stay a single valid
    // filename (llama-server's fs_validate_filename rejects '/' and
    // any '..').
    assert_eq!(
        kv_basename("/data/models/Llama-3.2-1B-Instruct-Q8_0.gguf", "abc123"),
        "_data_models_llama-3.2-1b-instruct-q8_0.gguf_abc123"
    );
    // Unsafe characters collapse to '_', dot runs to a single '.',
    // and sanitizing is idempotent (safe ids are unchanged).
    assert_eq!(sanitize_model_prefix("a:b*c?d\"e<f>g|h"), "a_b_c_d_e_f_g_h");
    assert_eq!(sanitize_model_prefix("x\\y"), "x_y");
    assert_eq!(sanitize_model_prefix("a..b"), "a.b");
    assert_eq!(sanitize_model_prefix("llama-3.2-1b"), "llama-3.2-1b");
    assert_eq!(
        sanitize_model_prefix(&sanitize_model_prefix("/data/models/X.GGUF")),
        sanitize_model_prefix("/data/models/X.GGUF")
    );
    assert!(!kv_basename("/data/models/X.GGUF", "k").contains('/'));
}
