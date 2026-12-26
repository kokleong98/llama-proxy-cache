use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use super::*;

fn vars(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

/// A minimal `Config` (all defaults) for exercising the builder methods.
fn base_cfg() -> Config {
    Config::new(
        vec![],
        100,
        500,
        0.1,
        std::path::PathBuf::from("kv_meta"),
        std::time::Duration::from_secs(600),
        "llama.cpp".to_string(),
        8081,
    )
}

#[test]
fn defaults_when_empty() {
    let c = Config::from_env_map(&HashMap::new());
    assert_eq!(c.backends.len(), 1);
    assert_eq!(c.backends[0].url, DEFAULT_BACKEND_URL);
    assert_eq!(c.backends[0].n_slots, 1);
    assert_eq!(c.words_per_block, 100);
    assert_eq!(c.big_threshold_words, 500);
    assert!((c.lcp_th - 0.1).abs() < f64::EPSILON);
    assert!(c.skip_save_on_self_restore);
    assert!(!c.startup_cleanup_kv);
    assert_eq!(
        c.meta_dir.file_name().and_then(|f| f.to_str()),
        Some("kv_meta")
    );
    assert_eq!(c.request_timeout, Duration::from_secs(600));
    assert_eq!(c.model_id, "llama.cpp");
    assert_eq!(c.port, 8081);
    assert_eq!(c.log_level, "INFO");
    assert_eq!(c.stream_queue_size, 16);
    assert!(c.plugins.is_none());
    assert!(c.prefilter_blocklist.is_empty());
    assert_eq!(c.save_retries, DEFAULT_SAVE_RETRIES);
    assert_eq!(c.save_retry_delay_ms, DEFAULT_SAVE_RETRY_DELAY_MS);
    assert!(!c.request_log_enabled);
    assert_eq!(c.request_log_path, PathBuf::from(DEFAULT_REQUEST_LOG_PATH));
    assert_eq!(c.request_log_max_bytes, DEFAULT_REQUEST_LOG_MAX_BYTES);
    assert_eq!(c.request_log_keep, DEFAULT_REQUEST_LOG_KEEP);
    assert!(c.request_log_fields.is_empty());
    assert!(c.request_payload_dir.is_none());
}

#[test]
fn backends_json_parsed() {
    let c = Config::from_env_map(&vars(&[(
        "BACKENDS",
        r#"[{"url":"http://a:1","n_slots":3},{"url":"http://b:2","n_slots":1}]"#,
    )]));
    assert_eq!(c.backends.len(), 2);
    assert_eq!(c.backends[0].url, "http://a:1");
    assert_eq!(c.backends[0].n_slots, 3);
    assert_eq!(c.backends[1].url, "http://b:2");
    assert_eq!(c.backends[1].n_slots, 1);
}

#[test]
fn backends_invalid_json_falls_back_to_empty() {
    let c = Config::from_env_map(&vars(&[("BACKENDS", "not json")]));
    assert!(c.backends.is_empty());
}

#[test]
fn llama_url_and_n_slots_fallback() {
    let c = Config::from_env_map(&vars(&[("LLAMA_URL", "http://x:9"), ("N_SLOTS", "4")]));
    assert_eq!(c.backends[0].url, "http://x:9");
    assert_eq!(c.backends[0].n_slots, 4);
}

#[test]
fn invalid_numbers_use_defaults() {
    let c = Config::from_env_map(&vars(&[
        ("WORDS_PER_BLOCK", "oops"),
        ("LCP_TH", "abc"),
        ("PORT", "80"),
    ]));
    assert_eq!(c.words_per_block, 100);
    assert!((c.lcp_th - 0.1).abs() < f64::EPSILON);
    assert_eq!(c.port, 80);
}

#[test]
fn meta_dir_custom() {
    let c = Config::from_env_map(&vars(&[("META_DIR", "my_meta")]));
    assert_eq!(
        c.meta_dir.file_name().and_then(|f| f.to_str()),
        Some("my_meta")
    );
}

#[test]
fn meta_max_default_and_env() {
    assert_eq!(
        Config::from_env_map(&HashMap::new()).meta_max,
        DEFAULT_META_MAX
    );
    assert_eq!(
        Config::from_env_map(&vars(&[("META_MAX", "7")])).meta_max,
        7
    );
    assert_eq!(
        Config::from_env_map(&vars(&[("META_MAX", "0")])).meta_max,
        0
    );
    // invalid -> default
    assert_eq!(
        Config::from_env_map(&vars(&[("META_MAX", "oops")])).meta_max,
        DEFAULT_META_MAX
    );
}

#[test]
fn slot_save_path_fallback_env() {
    let c = Config::from_env_map(&vars(&[("SLOT_SAVE_PATH", "/var/kv")]));
    assert_eq!(
        c.slot_save_path.as_deref(),
        Some(std::path::Path::new("/var/kv"))
    );
    assert_eq!(c.slot_save_dirs(), vec![std::path::Path::new("/var/kv")]);
    // BACKENDS set -> the env var is ignored (like LLAMA_URL/N_SLOTS)
    let c = Config::from_env_map(&vars(&[
        ("BACKENDS", r#"[{"url":"http://a:1","n_slots":1}]"#),
        ("SLOT_SAVE_PATH", "/ignored"),
    ]));
    assert_eq!(c.slot_save_path, None);
    assert!(c.slot_save_dirs().is_empty());
}

#[test]
fn backends_slot_save_path_json() {
    let c = Config::from_env_map(&vars(&[(
        "BACKENDS",
        r#"[{"url":"http://a:1","n_slots":3,"slot_save_path":"/var/kv/a"},{"url":"http://b:2","n_slots":1}]"#,
    )]));
    assert_eq!(c.backends[0].slot_save_path.as_deref(), Some("/var/kv/a"));
    assert_eq!(c.backends[1].slot_save_path, None);
    assert_eq!(c.slot_save_dirs(), vec![std::path::Path::new("/var/kv/a")]);
}

#[test]
fn backends_kv_cache_flag() {
    let c = Config::from_env_map(&vars(&[(
        "BACKENDS",
        r#"[{"url":"http://a:1","n_slots":2},{"url":"http://b:2","n_slots":1,"kv_cache":false}]"#,
    )]));
    assert!(c.backends[0].kv_cache, "omitted kv_cache defaults to true");
    assert!(
        !c.backends[1].kv_cache,
        "explicit kv_cache=false is honored"
    );
}

#[test]
fn backends_model_id_parsed_and_routing_enabled() {
    // omitted model_id -> disabled (legacy behaviour)
    let c = Config::from_env_map(&vars(&[(
        "BACKENDS",
        r#"[{"url":"http://a:1","n_slots":2}]"#,
    )]));
    assert_eq!(c.backends[0].model_id, None);
    assert!(!c.model_routing_enabled());
    assert!(c.available_model_ids().is_empty());
    assert!(c.validate_backends().is_ok());

    // set on every backend -> enabled; ids deduped case-insensitively
    let c = Config::from_env_map(&vars(&[(
        "BACKENDS",
        r#"[{"url":"http://a:1","n_slots":2,"model_id":"Llama-3.2-1B"},{"url":"http://b:2","n_slots":1,"model_id":"Qwen-2.5-0.5B"},{"url":"http://c:3","n_slots":1,"model_id":"llama-3.2-1b"}]"#,
    )]));
    assert_eq!(c.backends[0].model_id.as_deref(), Some("Llama-3.2-1B"));
    assert!(c.model_routing_enabled());
    assert_eq!(
        c.available_model_ids(),
        vec!["Llama-3.2-1B", "Qwen-2.5-0.5B"]
    );
    assert!(c.validate_backends().is_ok());

    // single-backend fallback (no BACKENDS) -> disabled
    let c = Config::from_env_map(&vars(&[("LLAMA_URL", "http://x:9")]));
    assert_eq!(c.backends[0].model_id, None);
    assert!(!c.model_routing_enabled());
}

#[test]
fn backends_model_id_mixed_is_validation_error() {
    let c = Config::from_env_map(&vars(&[(
        "BACKENDS",
        r#"[{"url":"http://a:1","n_slots":2,"model_id":"m1"},{"url":"http://b:2","n_slots":1}]"#,
    )]));
    // the config still parses (a parse error would silently drop every
    // backend); the mixed set is caught by the startup validation
    assert!(
        !c.model_routing_enabled(),
        "a mixed set is not fully enabled — validation must catch it"
    );
    let err = c.validate_backends().unwrap_err();
    assert!(err.contains("model_id"), "{err}");
    assert!(err.contains("#1"), "names the missing backend: {err}");

    // all set -> ok; blank counts as unset
    let c = Config::from_env_map(&vars(&[(
        "BACKENDS",
        r#"[{"url":"http://a:1","n_slots":2,"model_id":"m1"},{"url":"http://b:2","n_slots":1,"model_id":"m2"}]"#,
    )]));
    assert!(c.validate_backends().is_ok());
    let c = Config::from_env_map(&vars(&[(
        "BACKENDS",
        r#"[{"url":"http://a:1","n_slots":2,"model_id":"m1"},{"url":"http://b:2","n_slots":1,"model_id":"  "}]"#,
    )]));
    assert!(
        c.validate_backends().is_err(),
        "blank model_id counts as unset"
    );
    // empty backend list (a BACKENDS parse error) -> nothing to validate
    let c = Config::from_env_map(&vars(&[("BACKENDS", "not json")]));
    assert!(c.validate_backends().is_ok());
}

#[test]
fn api_key_env() {
    assert_eq!(Config::from_env_map(&HashMap::new()).api_key, None);
    assert_eq!(
        Config::from_env_map(&vars(&[("LLAMA_API_KEY", "777")])).api_key,
        Some("777".to_string())
    );
    // blank -> None (no Authorization header sent)
    assert_eq!(
        Config::from_env_map(&vars(&[("LLAMA_API_KEY", "   ")])).api_key,
        None
    );
}

#[test]
fn cli_parses_space_form() {
    let cli = Cli::parse(vec![
        "--port".to_string(),
        "9000".to_string(),
        "--llama-url".to_string(),
        "http://x:1".to_string(),
        "--n-slots".to_string(),
        "4".to_string(),
        "--log-level".to_string(),
        "DEBUG".to_string(),
    ])
    .unwrap();
    assert_eq!(cli.port.as_deref(), Some("9000"));
    assert_eq!(cli.llama_url.as_deref(), Some("http://x:1"));
    assert_eq!(cli.n_slots.as_deref(), Some("4"));
    assert_eq!(cli.log_level.as_deref(), Some("DEBUG"));
    assert!(cli.backends.is_none());
    assert!(!cli.help);
}

#[test]
fn cli_parses_equals_form() {
    let cli = Cli::parse(vec![
        "--port=9001".to_string(),
        "--backends=[{\"url\":\"http://a:1\",\"n_slots\":2}]".to_string(),
    ])
    .unwrap();
    assert_eq!(cli.port.as_deref(), Some("9001"));
    assert_eq!(
        cli.backends.as_deref(),
        Some(r#"[{"url":"http://a:1","n_slots":2}]"#)
    );
}

#[test]
fn cli_equals_form_keeps_extra_equals_in_value() {
    let cli = Cli::parse(vec!["--llama-url=http://a:1?x=1".to_string()]).unwrap();
    assert_eq!(cli.llama_url.as_deref(), Some("http://a:1?x=1"));
}

#[test]
fn cli_flag_twice_last_wins() {
    let cli = Cli::parse(vec![
        "--port".to_string(),
        "1".to_string(),
        "--port".to_string(),
        "2".to_string(),
    ])
    .unwrap();
    assert_eq!(cli.port.as_deref(), Some("2"));
}

#[test]
fn cli_unknown_flag_errors() {
    let err = Cli::parse(vec!["--nope".to_string()]).unwrap_err();
    assert!(err.contains("--nope"), "err: {err}");
}

#[test]
fn cli_missing_value_errors() {
    let err = Cli::parse(vec!["--port".to_string()]).unwrap_err();
    assert!(err.contains("--port"), "err: {err}");
}

#[test]
fn cli_help_flags() {
    assert!(Cli::parse(vec!["--help".to_string()]).unwrap().help);
    assert!(Cli::parse(vec!["-h".to_string()]).unwrap().help);
    // help can appear among other options
    assert!(
        Cli::parse(vec![
            "--port".to_string(),
            "1".to_string(),
            "-h".to_string()
        ])
        .unwrap()
        .help
    );
}

#[test]
fn cli_version_flags() {
    assert!(!Cli::default().version);
    assert!(Cli::parse(vec!["--version".to_string()]).unwrap().version);
    assert!(Cli::parse(vec!["-V".to_string()]).unwrap().version);
    // version can appear among other options
    assert!(
        Cli::parse(vec![
            "--port".to_string(),
            "1".to_string(),
            "-V".to_string()
        ])
        .unwrap()
        .version
    );
}

#[test]
fn version_string_is_crate_name_and_version() {
    let s = version_string();
    assert!(s.starts_with("lpcache "), "s: {s}");
    assert!(s.ends_with(VERSION), "s: {s}");
}

#[test]
fn cli_usage_lists_all_flags_and_env_vars() {
    let usage = Cli::usage();
    for flag in [
        "--backends",
        "--llama-url",
        "--n-slots",
        "--words-per-block",
        "--big-threshold-words",
        "--lcp-th",
        "--skip-save-on-self-restore",
        "--meta-dir",
        "--meta-max",
        "--startup-cleanup-kv",
        "--slot-save-path",
        "--request-timeout",
        "--model-id",
        "--port",
        "--api-key",
        "--log-level",
        "--stream-queue-size",
        "--coalesce-requests",
        "--slot-routing-policy",
        "--plugins",
        "--prefilter-blocklist",
        "--prefilter-case-insensitive",
        "--prefilter-result-cache-dir",
        "--prefilter-result-cache-ttl",
        "--save-retries",
        "--save-retry-delay-ms",
        "--version",
        "--help",
    ] {
        assert!(usage.contains(flag), "usage missing {flag}");
    }
    for env in [
        "BACKENDS",
        "LLAMA_URL",
        "N_SLOTS",
        "WORDS_PER_BLOCK",
        "BIG_THRESHOLD_WORDS",
        "LCP_TH",
        "SKIP_SAVE_ON_SELF_RESTORE",
        "META_DIR",
        "META_MAX",
        "STARTUP_CLEANUP_KV",
        "SLOT_SAVE_PATH",
        "REQUEST_TIMEOUT",
        "MODEL_ID",
        "PORT",
        "LLAMA_API_KEY",
        "LOG_LEVEL",
        "STREAM_QUEUE_SIZE",
        "COALESCE_REQUESTS",
        "SLOT_ROUTING_POLICY",
        "PLUGINS",
        "PREFILTER_BLOCKLIST",
        "PREFILTER_CASE_INSENSITIVE",
        "PREFILTER_RESULT_CACHE_DIR",
        "PREFILTER_RESULT_CACHE_TTL",
        "SAVE_RETRIES",
        "SAVE_RETRY_DELAY_MS",
    ] {
        assert!(usage.contains(env), "usage missing {env}");
    }
}

#[test]
fn coalesce_requests_flag() {
    // default off
    assert!(!Config::from_env_map(&HashMap::new()).coalesce_requests);
    // env on / off
    assert!(Config::from_env_map(&vars(&[("COALESCE_REQUESTS", "true")])).coalesce_requests);
    assert!(Config::from_env_map(&vars(&[("COALESCE_REQUESTS", "1")])).coalesce_requests);
    assert!(!Config::from_env_map(&vars(&[("COALESCE_REQUESTS", "0")])).coalesce_requests);
    // invalid -> default
    assert!(!Config::from_env_map(&vars(&[("COALESCE_REQUESTS", "oops")])).coalesce_requests);
    // CLI wins over env
    let cli = Cli::parse(vec!["--coalesce-requests".to_string(), "false".to_string()]).unwrap();
    let merged = cli.merged_env(&vars(&[("COALESCE_REQUESTS", "1")]));
    assert!(!Config::from_env_map(&merged).coalesce_requests);
}

#[test]
fn startup_cleanup_kv_flag() {
    // default off
    assert!(!Config::from_env_map(&HashMap::new()).startup_cleanup_kv);
    // env on / off
    assert!(Config::from_env_map(&vars(&[("STARTUP_CLEANUP_KV", "true")])).startup_cleanup_kv);
    assert!(Config::from_env_map(&vars(&[("STARTUP_CLEANUP_KV", "1")])).startup_cleanup_kv);
    assert!(!Config::from_env_map(&vars(&[("STARTUP_CLEANUP_KV", "0")])).startup_cleanup_kv);
    // invalid -> default
    assert!(!Config::from_env_map(&vars(&[("STARTUP_CLEANUP_KV", "oops")])).startup_cleanup_kv);
    // CLI wins over env
    let cli = Cli::parse(vec![
        "--startup-cleanup-kv".to_string(),
        "false".to_string(),
    ])
    .unwrap();
    let merged = cli.merged_env(&vars(&[("STARTUP_CLEANUP_KV", "1")]));
    assert!(!Config::from_env_map(&merged).startup_cleanup_kv);
}

#[test]
fn kv_cleanup_interval_and_chain_depth() {
    // defaults
    let cfg = Config::from_env_map(&HashMap::new());
    assert_eq!(cfg.kv_cleanup_interval_secs, 60);
    assert_eq!(cfg.max_chain_kept_depth, 2);
    // env
    let cfg = Config::from_env_map(&vars(&[
        ("KV_CLEANUP_INTERVAL_SECS", "5"),
        ("MAX_CHAIN_KEPT_DEPTH", "3"),
    ]));
    assert_eq!(cfg.kv_cleanup_interval_secs, 5);
    assert_eq!(cfg.max_chain_kept_depth, 3);
    // 0 disables each of them
    assert_eq!(
        Config::from_env_map(&vars(&[("KV_CLEANUP_INTERVAL_SECS", "0")])).kv_cleanup_interval_secs,
        0
    );
    assert_eq!(
        Config::from_env_map(&vars(&[("MAX_CHAIN_KEPT_DEPTH", "0")])).max_chain_kept_depth,
        0
    );
    // invalid -> default
    assert_eq!(
        Config::from_env_map(&vars(&[("KV_CLEANUP_INTERVAL_SECS", "oops")]))
            .kv_cleanup_interval_secs,
        60
    );
    // CLI wins over env
    let cli = Cli::parse(vec![
        "--kv-cleanup-interval-secs".to_string(),
        "1".to_string(),
        "--max-chain-kept-depth".to_string(),
        "5".to_string(),
    ])
    .unwrap();
    let merged = cli.merged_env(&vars(&[("KV_CLEANUP_INTERVAL_SECS", "9")]));
    let cfg = Config::from_env_map(&merged);
    assert_eq!(cfg.kv_cleanup_interval_secs, 1);
    assert_eq!(cfg.max_chain_kept_depth, 5);
}

#[test]
fn skip_save_on_self_restore_flag() {
    // default on
    assert!(Config::from_env_map(&HashMap::new()).skip_save_on_self_restore);
    // env on / off
    assert!(
        Config::from_env_map(&vars(&[("SKIP_SAVE_ON_SELF_RESTORE", "true")]))
            .skip_save_on_self_restore
    );
    assert!(
        !Config::from_env_map(&vars(&[("SKIP_SAVE_ON_SELF_RESTORE", "0")]))
            .skip_save_on_self_restore
    );
    // invalid -> default
    assert!(
        Config::from_env_map(&vars(&[("SKIP_SAVE_ON_SELF_RESTORE", "oops")]))
            .skip_save_on_self_restore
    );
    // CLI wins over env
    let cli = Cli::parse(vec![
        "--skip-save-on-self-restore".to_string(),
        "false".to_string(),
    ])
    .unwrap();
    let merged = cli.merged_env(&vars(&[("SKIP_SAVE_ON_SELF_RESTORE", "1")]));
    assert!(!Config::from_env_map(&merged).skip_save_on_self_restore);
}

#[test]
fn slot_routing_policy_env_and_cli() {
    // default
    assert_eq!(
        Config::from_env_map(&HashMap::new()).slot_routing_policy,
        RoutingPolicy::KeyAffinity
    );
    // env: both values, case-insensitive, hyphen alias accepted
    for raw in ["lru", "LRU", "key_affinity", "KEY_AFFINITY", "key-affinity"] {
        let expect = if raw.eq_ignore_ascii_case("lru") {
            RoutingPolicy::Lru
        } else {
            RoutingPolicy::KeyAffinity
        };
        assert_eq!(
            Config::from_env_map(&vars(&[("SLOT_ROUTING_POLICY", raw)])).slot_routing_policy,
            expect,
            "SLOT_ROUTING_POLICY={raw}"
        );
    }
    // invalid -> default
    assert_eq!(
        Config::from_env_map(&vars(&[("SLOT_ROUTING_POLICY", "random")])).slot_routing_policy,
        RoutingPolicy::KeyAffinity
    );
    // CLI wins over env
    let cli = Cli::parse(vec!["--slot-routing-policy".to_string(), "lru".to_string()]).unwrap();
    let merged = cli.merged_env(&vars(&[("SLOT_ROUTING_POLICY", "key_affinity")]));
    assert_eq!(
        Config::from_env_map(&merged).slot_routing_policy,
        RoutingPolicy::Lru
    );
}

#[test]
fn plugins_env_and_cli_stored_raw() {
    // unset -> None (synthesized from the PREFILTER_* settings instead)
    assert_eq!(Config::from_env_map(&HashMap::new()).plugins, None);
    // env stores the raw JSON; parsing happens in `plugin_specs`
    let raw = r#"[{"name":"keyword","params":{"keywords":["a"]}}]"#;
    assert_eq!(
        Config::from_env_map(&vars(&[("PLUGINS", raw)]))
            .plugins
            .as_deref(),
        Some(raw)
    );
    // CLI flag
    let cli = Cli::parse(vec!["--plugins".to_string(), raw.to_string()]).unwrap();
    assert_eq!(cli.plugins.as_deref(), Some(raw));
    // merged env carries the flag value
    let merged = cli.merged_env(&HashMap::new());
    assert_eq!(merged.get("PLUGINS").map(String::as_str), Some(raw));
    // builder
    assert_eq!(
        Config::new(
            Vec::new(),
            100,
            500,
            0.1,
            std::path::PathBuf::from("m"),
            Duration::from_secs(600),
            "m".to_string(),
            10
        )
        .with_plugins(Some(raw.to_string()))
        .plugins
        .as_deref(),
        Some(raw)
    );
}

#[test]
fn plugin_specs_parsed_from_plugins_json() {
    let c = Config::from_env_map(&vars(&[(
        "PLUGINS",
        r#"[{"name":"keyword","params":{"keywords":["a"],"case_insensitive":false}},{"name":"result_cache","params":{"dir":"/var/rc","ttl_secs":120}}]"#,
    )]));
    let specs = c.plugin_specs().expect("specs");
    assert_eq!(specs.len(), 2);
    assert_eq!(specs[0].name, "keyword");
    assert_eq!(specs[0].params["keywords"], serde_json::json!(["a"]));
    assert_eq!(specs[0].params["case_insensitive"], false);
    assert_eq!(specs[1].name, "result_cache");
    assert_eq!(specs[1].params["dir"], "/var/rc");
    assert_eq!(specs[1].params["ttl_secs"], 120);
}

#[test]
fn plugin_specs_plugins_take_precedence_over_legacy() {
    let c = Config::from_env_map(&vars(&[
        (
            "PLUGINS",
            r#"[{"name":"keyword","params":{"keywords":["x"]}}]"#,
        ),
        ("PREFILTER_BLOCKLIST", "ignored"),
        ("PREFILTER_RESULT_CACHE_DIR", "/ignored"),
    ]));
    let specs = c.plugin_specs().expect("specs");
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].name, "keyword");
    assert_eq!(specs[0].params["keywords"], serde_json::json!(["x"]));
    // an empty spec list is valid and disables the prefilter
    let c = Config::from_env_map(&vars(&[
        ("PLUGINS", "[]"),
        ("PREFILTER_BLOCKLIST", "ignored"),
    ]));
    assert!(c.plugin_specs().expect("specs").is_empty());
}

#[test]
fn plugin_specs_invalid_json_errors() {
    // not JSON at all
    let c = Config::from_env_map(&vars(&[("PLUGINS", "not json")]));
    assert!(c.plugin_specs().is_err());
    // JSON, but not an array
    let c = Config::from_env_map(&vars(&[("PLUGINS", r#"{"name":"keyword"}"#)]));
    assert!(c.plugin_specs().is_err());
    // array entry without a `name` string
    let c = Config::from_env_map(&vars(&[("PLUGINS", r#"[{"params":{}}]"#)]));
    let err = c.plugin_specs().unwrap_err();
    assert!(err.contains("PLUGINS[0]"), "err: {err}");
    // blank value = unset -> synthesize from the (unset) legacy settings
    let c = Config::from_env_map(&vars(&[("PLUGINS", "   ")]));
    assert!(c.plugin_specs().expect("blank = unset").is_empty());
}

#[test]
fn plugin_specs_synthesized_from_legacy_settings() {
    // neither legacy setting -> no prefilter (the default)
    assert!(
        Config::from_env_map(&HashMap::new())
            .plugin_specs()
            .expect("specs")
            .is_empty()
    );
    // blocklist only -> one `keyword` spec
    let c = Config::from_env_map(&vars(&[("PREFILTER_BLOCKLIST", "a, b")]));
    let specs = c.plugin_specs().expect("specs");
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].name, "keyword");
    assert_eq!(specs[0].params["keywords"], serde_json::json!(["a", "b"]));
    // default case_insensitive=true
    assert_eq!(specs[0].params["case_insensitive"], true);
    // both set -> keyword first, then result_cache
    let c = Config::from_env_map(&vars(&[
        ("PREFILTER_BLOCKLIST", "a"),
        ("PREFILTER_CASE_INSENSITIVE", "false"),
        ("PREFILTER_RESULT_CACHE_DIR", "/var/rc"),
        ("PREFILTER_RESULT_CACHE_TTL", "60"),
    ]));
    let specs = c.plugin_specs().expect("specs");
    assert_eq!(specs.len(), 2);
    assert_eq!(specs[0].name, "keyword");
    assert_eq!(specs[0].params["case_insensitive"], false);
    assert_eq!(specs[1].name, "result_cache");
    assert_eq!(specs[1].params["dir"], "/var/rc");
    assert_eq!(specs[1].params["ttl_secs"], 60.0);
}

#[test]
fn request_payload_dir_env_and_spec() {
    // default: disabled
    assert!(
        Config::from_env_map(&HashMap::new())
            .request_payload_dir
            .is_none()
    );
    // env value (surrounding whitespace trimmed)
    let c = Config::from_env_map(&vars(&[("REQUEST_PAYLOAD_DIR", "/var/payloads  ")]));
    assert_eq!(
        c.request_payload_dir
            .as_deref()
            .map(|p| p.to_str().unwrap()),
        Some("/var/payloads")
    );
    // blank = disabled
    assert!(
        Config::from_env_map(&vars(&[("REQUEST_PAYLOAD_DIR", "   ")]))
            .request_payload_dir
            .is_none()
    );
    // synthesized spec, appended after the request_log spec when both
    // are enabled
    let c = Config::from_env_map(&vars(&[
        ("REQUEST_LOG", "true"),
        ("REQUEST_PAYLOAD_DIR", "/var/payloads"),
    ]));
    let specs = c.plugin_specs().expect("specs");
    assert_eq!(specs.len(), 2);
    assert_eq!(specs[0].name, "request_log");
    assert_eq!(specs[1].name, "payload_log");
    assert_eq!(specs[1].params["dir"], "/var/payloads");
    // an explicit PLUGINS entry wins for prefilter selection; the
    // payload_log spec is still appended (as with request_log)
    let c = Config::from_env_map(&vars(&[
        (
            "PLUGINS",
            r#"[{"name":"keyword","params":{"keywords":["a"]}}]"#,
        ),
        ("REQUEST_PAYLOAD_DIR", "/var/payloads"),
    ]));
    let specs = c.plugin_specs().expect("specs");
    assert_eq!(specs.len(), 2);
    assert_eq!(specs[0].name, "keyword");
    assert_eq!(specs[1].name, "payload_log");
    assert_eq!(specs[1].params["dir"], "/var/payloads");
    // a PLUGINS payload_log spec is kept as-is (its params win)
    let c = Config::from_env_map(&vars(&[
        (
            "PLUGINS",
            r#"[{"name":"payload_log","params":{"dir":"/other"}}]"#,
        ),
        ("REQUEST_PAYLOAD_DIR", "/var/payloads"),
    ]));
    let specs = c.plugin_specs().expect("specs");
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].params["dir"], "/other");
}

#[test]
fn request_payload_dir_cli() {
    let cli = Cli::parse(vec![
        "--request-payload-dir".to_string(),
        "/var/payloads".to_string(),
    ])
    .unwrap();
    assert_eq!(
        cli.merged_env(&HashMap::new())
            .get("REQUEST_PAYLOAD_DIR")
            .map(|s| s.as_str()),
        Some("/var/payloads")
    );
    // `--flag=value` form
    let cli = Cli::parse(vec!["--request-payload-dir=/var/payloads".to_string()]).unwrap();
    assert_eq!(
        cli.merged_env(&HashMap::new())
            .get("REQUEST_PAYLOAD_DIR")
            .map(|s| s.as_str()),
        Some("/var/payloads")
    );
    // missing value is an error
    assert!(Cli::parse(vec!["--request-payload-dir".to_string()]).is_err());
}

#[test]
fn accounting_dir_env_and_spec() {
    // default: disabled, default queue size
    assert!(
        Config::from_env_map(&HashMap::new())
            .accounting_dir
            .is_none()
    );
    assert_eq!(
        Config::from_env_map(&HashMap::new()).accounting_queue_size,
        DEFAULT_ACCOUNTING_QUEUE_SIZE
    );
    // env value (surrounding whitespace trimmed)
    let c = Config::from_env_map(&vars(&[("ACCOUNTING_DIR", " /var/spool  ")]));
    assert_eq!(
        c.accounting_dir.as_deref().map(|p| p.to_str().unwrap()),
        Some("/var/spool")
    );
    // blank = disabled
    assert!(
        Config::from_env_map(&vars(&[("ACCOUNTING_DIR", "   ")]))
            .accounting_dir
            .is_none()
    );
    // queue size: value; 0 and invalid fall back to the default
    assert_eq!(
        Config::from_env_map(&vars(&[("ACCOUNTING_QUEUE_SIZE", "64")])).accounting_queue_size,
        64
    );
    assert_eq!(
        Config::from_env_map(&vars(&[("ACCOUNTING_QUEUE_SIZE", "0")])).accounting_queue_size,
        DEFAULT_ACCOUNTING_QUEUE_SIZE
    );
    assert_eq!(
        Config::from_env_map(&vars(&[("ACCOUNTING_QUEUE_SIZE", "oops")])).accounting_queue_size,
        DEFAULT_ACCOUNTING_QUEUE_SIZE
    );
    // synthesized spec, appended after the payload_log spec when both
    // are enabled
    let c = Config::from_env_map(&vars(&[
        ("REQUEST_PAYLOAD_DIR", "/var/payloads"),
        ("ACCOUNTING_DIR", "/var/spool"),
    ]));
    let specs = c.plugin_specs().expect("specs");
    assert_eq!(specs.len(), 2);
    assert_eq!(specs[0].name, "payload_log");
    assert_eq!(specs[1].name, "accounting");
    assert_eq!(specs[1].params["dir"], "/var/spool");
    assert_eq!(specs[1].params["queue_size"], DEFAULT_ACCOUNTING_QUEUE_SIZE);
    // an explicit PLUGINS entry wins for prefilter selection; the
    // accounting spec is still appended (as with request_log /
    // payload_log)
    let c = Config::from_env_map(&vars(&[
        (
            "PLUGINS",
            r#"[{"name":"keyword","params":{"keywords":["a"]}}]"#,
        ),
        ("ACCOUNTING_DIR", "/var/spool"),
    ]));
    let specs = c.plugin_specs().expect("specs");
    assert_eq!(specs.len(), 2);
    assert_eq!(specs[0].name, "keyword");
    assert_eq!(specs[1].name, "accounting");
    // a PLUGINS accounting spec is kept as-is (its params win)
    let c = Config::from_env_map(&vars(&[
        (
            "PLUGINS",
            r#"[{"name":"accounting","params":{"dir":"/other"}}]"#,
        ),
        ("ACCOUNTING_DIR", "/var/spool"),
    ]));
    let specs = c.plugin_specs().expect("specs");
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].params["dir"], "/other");
}

#[test]
fn identity_file_cli_and_env() {
    let cli = Cli::parse(vec![
        "--identity-file".to_string(),
        "/etc/lpcache/identities.json".to_string(),
    ])
    .unwrap();
    let merged = cli.merged_env(&HashMap::new());
    assert_eq!(
        merged.get("LPCACHE_IDENTITY_FILE").map(|s| s.as_str()),
        Some("/etc/lpcache/identities.json")
    );
    let c = Config::from_env_map(&vars(&[(
        "LPCACHE_IDENTITY_FILE",
        " /etc/lpcache/identities.json ",
    )]));
    assert_eq!(
        c.identity_file.as_deref(),
        Some(std::path::Path::new("/etc/lpcache/identities.json"))
    );
    // Blank / unset = identity checking disabled.
    assert!(
        Config::from_env_map(&vars(&[("LPCACHE_IDENTITY_FILE", "  ")]))
            .identity_file
            .is_none()
    );
    assert!(
        Config::from_env_map(&HashMap::new())
            .identity_file
            .is_none()
    );
}

#[test]
fn identity_import_file_cli_and_env() {
    let cli = Cli::parse(vec![
        "--identity-import-file".to_string(),
        "/etc/lpcache/import.json".to_string(),
    ])
    .unwrap();
    let merged = cli.merged_env(&HashMap::new());
    assert_eq!(
        merged
            .get("LPCACHE_IDENTITY_IMPORT_FILE")
            .map(|s| s.as_str()),
        Some("/etc/lpcache/import.json")
    );
    let c = Config::from_env_map(&vars(&[(
        "LPCACHE_IDENTITY_IMPORT_FILE",
        " /etc/lpcache/import.json ",
    )]));
    assert_eq!(
        c.identity_import_file.as_deref(),
        Some(std::path::Path::new("/etc/lpcache/import.json"))
    );
    // Blank / unset = no bootstrap import.
    assert!(
        Config::from_env_map(&vars(&[("LPCACHE_IDENTITY_IMPORT_FILE", "  ")]))
            .identity_import_file
            .is_none()
    );
    assert!(
        Config::from_env_map(&HashMap::new())
            .identity_import_file
            .is_none()
    );
}

#[test]
fn accounting_dir_cli() {
    let cli = Cli::parse(vec![
        "--accounting-dir".to_string(),
        "/var/spool".to_string(),
        "--accounting-queue-size".to_string(),
        "128".to_string(),
    ])
    .unwrap();
    let merged = cli.merged_env(&HashMap::new());
    assert_eq!(
        merged.get("ACCOUNTING_DIR").map(|s| s.as_str()),
        Some("/var/spool")
    );
    assert_eq!(
        merged.get("ACCOUNTING_QUEUE_SIZE").map(|s| s.as_str()),
        Some("128")
    );
    // `--flag=value` form
    let cli = Cli::parse(vec!["--accounting-dir=/var/spool".to_string()]).unwrap();
    assert_eq!(
        cli.merged_env(&HashMap::new())
            .get("ACCOUNTING_DIR")
            .map(|s| s.as_str()),
        Some("/var/spool")
    );
    // CLI wins over env
    let cli = Cli::parse(vec!["--accounting-dir".to_string(), "/cli".to_string()]).unwrap();
    let merged = cli.merged_env(&vars(&[("ACCOUNTING_DIR", "/env")]));
    let c = Config::from_env_map(&merged);
    assert_eq!(
        c.accounting_dir.as_deref().map(|p| p.to_str().unwrap()),
        Some("/cli")
    );
    // missing value is an error
    assert!(Cli::parse(vec!["--accounting-dir".to_string()]).is_err());
}

#[test]
fn stream_queue_size_env_and_cli() {
    // default
    assert_eq!(Config::from_env_map(&HashMap::new()).stream_queue_size, 16);
    // env value
    assert_eq!(
        Config::from_env_map(&vars(&[("STREAM_QUEUE_SIZE", "64")])).stream_queue_size,
        64
    );
    // 0 is not a representable capacity -> default
    assert_eq!(
        Config::from_env_map(&vars(&[("STREAM_QUEUE_SIZE", "0")])).stream_queue_size,
        16
    );
    // invalid -> default
    assert_eq!(
        Config::from_env_map(&vars(&[("STREAM_QUEUE_SIZE", "oops")])).stream_queue_size,
        16
    );
    // CLI wins over env
    let cli = Cli::parse(vec!["--stream-queue-size".to_string(), "8".to_string()]).unwrap();
    let merged = cli.merged_env(&vars(&[("STREAM_QUEUE_SIZE", "64")]));
    assert_eq!(Config::from_env_map(&merged).stream_queue_size, 8);
    // builder clamps below 1 to 1
    let c = Config::from_env_map(&HashMap::new()).with_stream_queue_size(0);
    assert_eq!(c.stream_queue_size, 1);
}

#[test]
fn save_retry_env_and_cli() {
    // defaults
    let c = Config::from_env_map(&HashMap::new());
    assert_eq!(c.save_retries, DEFAULT_SAVE_RETRIES);
    assert_eq!(c.save_retry_delay_ms, DEFAULT_SAVE_RETRY_DELAY_MS);
    // env values
    let c = Config::from_env_map(&vars(&[
        ("SAVE_RETRIES", "5"),
        ("SAVE_RETRY_DELAY_MS", "250"),
    ]));
    assert_eq!(c.save_retries, 5);
    assert_eq!(c.save_retry_delay_ms, 250);
    // 0 disables retries
    assert_eq!(
        Config::from_env_map(&vars(&[("SAVE_RETRIES", "0")])).save_retries,
        0
    );
    // invalid -> defaults
    let c = Config::from_env_map(&vars(&[
        ("SAVE_RETRIES", "oops"),
        ("SAVE_RETRY_DELAY_MS", "bad"),
    ]));
    assert_eq!(c.save_retries, DEFAULT_SAVE_RETRIES);
    assert_eq!(c.save_retry_delay_ms, DEFAULT_SAVE_RETRY_DELAY_MS);
    // CLI wins over env
    let cli = Cli::parse(vec![
        "--save-retries".to_string(),
        "1".to_string(),
        "--save-retry-delay-ms".to_string(),
        "50".to_string(),
    ])
    .unwrap();
    let merged = cli.merged_env(&vars(&[
        ("SAVE_RETRIES", "5"),
        ("SAVE_RETRY_DELAY_MS", "250"),
    ]));
    let c = Config::from_env_map(&merged);
    assert_eq!(c.save_retries, 1);
    assert_eq!(c.save_retry_delay_ms, 50);
}

#[test]
fn prefilter_env_and_cli() {
    // default: disabled
    let c = Config::from_env_map(&HashMap::new());
    assert!(c.prefilter_blocklist.is_empty());
    assert!(c.prefilter_case_insensitive);
    assert!(c.plugin_specs().expect("specs").is_empty());

    // env: comma list trimmed, empty entries dropped
    let c = Config::from_env_map(&vars(&[
        ("PREFILTER_BLOCKLIST", "a, b ,c,,  "),
        ("PREFILTER_CASE_INSENSITIVE", "false"),
    ]));
    assert_eq!(
        c.prefilter_blocklist,
        vec!["a".to_string(), "b".to_string(), "c".to_string()]
    );
    assert!(!c.prefilter_case_insensitive);
    let specs = c.plugin_specs().expect("specs");
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].name, "keyword");
    assert_eq!(
        specs[0].params["keywords"],
        serde_json::json!(["a", "b", "c"])
    );
    assert_eq!(specs[0].params["case_insensitive"], false);

    // blank list = disabled
    assert!(
        Config::from_env_map(&vars(&[("PREFILTER_BLOCKLIST", " , ")]))
            .plugin_specs()
            .expect("specs")
            .is_empty()
    );

    // invalid boolean -> default (case-insensitive)
    assert!(
        Config::from_env_map(&vars(&[("PREFILTER_CASE_INSENSITIVE", "oops")]))
            .prefilter_case_insensitive
    );

    // CLI wins over env
    let cli = Cli::parse(vec![
        "--prefilter-blocklist".to_string(),
        "cli-kw".to_string(),
        "--prefilter-case-insensitive".to_string(),
        "false".to_string(),
    ])
    .unwrap();
    let merged = cli.merged_env(&vars(&[("PREFILTER_BLOCKLIST", "env-kw")]));
    let c = Config::from_env_map(&merged);
    assert_eq!(c.prefilter_blocklist, vec!["cli-kw".to_string()]);
    assert!(!c.prefilter_case_insensitive);
    let specs = c.plugin_specs().expect("specs");
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].params["keywords"], serde_json::json!(["cli-kw"]));
}

#[test]
fn prefilter_result_cache_env_and_cli() {
    // default: disabled
    let c = Config::from_env_map(&HashMap::new());
    assert!(c.prefilter_result_cache_dir.is_none());
    assert!((c.prefilter_result_cache_ttl_secs - 300.0).abs() < f64::EPSILON);
    assert!(c.plugin_specs().expect("specs").is_empty());

    // env: dir + ttl
    let c = Config::from_env_map(&vars(&[
        ("PREFILTER_RESULT_CACHE_DIR", "my_cache"),
        ("PREFILTER_RESULT_CACHE_TTL", "60"),
    ]));
    assert_eq!(
        c.prefilter_result_cache_dir.as_deref(),
        Some(std::path::Path::new("my_cache"))
    );
    assert!((c.prefilter_result_cache_ttl_secs - 60.0).abs() < f64::EPSILON);
    let specs = c.plugin_specs().expect("specs");
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].name, "result_cache");
    assert_eq!(specs[0].params["dir"], "my_cache");
    assert_eq!(specs[0].params["ttl_secs"], 60.0);

    // blank dir = disabled; ttl 0 = never expire
    let c = Config::from_env_map(&vars(&[
        ("PREFILTER_RESULT_CACHE_DIR", "   "),
        ("PREFILTER_RESULT_CACHE_TTL", "0"),
    ]));
    assert!(c.prefilter_result_cache_dir.is_none());
    assert!(c.prefilter_result_cache_ttl_secs == 0.0);
    assert!(c.plugin_specs().expect("specs").is_empty());

    // invalid / negative ttl -> default
    assert!(
        (Config::from_env_map(&vars(&[("PREFILTER_RESULT_CACHE_TTL", "oops")]))
            .prefilter_result_cache_ttl_secs
            - 300.0)
            .abs()
            < f64::EPSILON
    );
    assert!(
        (Config::from_env_map(&vars(&[("PREFILTER_RESULT_CACHE_TTL", "-5")]))
            .prefilter_result_cache_ttl_secs
            - 300.0)
            .abs()
            < f64::EPSILON
    );

    // CLI wins over env
    let cli = Cli::parse(vec![
        "--prefilter-result-cache-dir".to_string(),
        "cli_dir".to_string(),
        "--prefilter-result-cache-ttl".to_string(),
        "5".to_string(),
    ])
    .unwrap();
    let merged = cli.merged_env(&vars(&[
        ("PREFILTER_RESULT_CACHE_DIR", "env_dir"),
        ("PREFILTER_RESULT_CACHE_TTL", "7"),
    ]));
    let c = Config::from_env_map(&merged);
    assert_eq!(
        c.prefilter_result_cache_dir.as_deref(),
        Some(std::path::Path::new("cli_dir"))
    );
    assert!((c.prefilter_result_cache_ttl_secs - 5.0).abs() < f64::EPSILON);
    let specs = c.plugin_specs().expect("specs");
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].name, "result_cache");
    assert_eq!(specs[0].params["dir"], "cli_dir");
    assert_eq!(specs[0].params["ttl_secs"], 5.0);

    // builder clamps negative ttl to 0 (never expire)
    let c = Config::new(
        vec![],
        100,
        500,
        0.1,
        std::path::PathBuf::from("kv_meta"),
        std::time::Duration::from_secs(600),
        "llama.cpp".to_string(),
        8081,
    )
    .with_prefilter_result_cache_dir(Some(std::path::PathBuf::from("rc")))
    .with_prefilter_result_cache_ttl_secs(-3.0);
    assert_eq!(c.prefilter_result_cache_ttl_secs, 0.0);
    let specs = c.plugin_specs().expect("specs");
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].params["ttl_secs"], 0.0);
}

#[test]
fn plugin_specs_combine_keyword_and_result_cache() {
    // only the blocklist -> one keyword spec
    let c = Config::from_env_map(&vars(&[("PREFILTER_BLOCKLIST", "bad")]));
    let specs = c.plugin_specs().expect("specs");
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].name, "keyword");

    // only the result cache -> one result_cache spec
    let c = Config::from_env_map(&vars(&[("PREFILTER_RESULT_CACHE_DIR", "rc")]));
    let specs = c.plugin_specs().expect("specs");
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].name, "result_cache");

    // both -> two specs in order (blocklist first: a blocked request is
    // rejected with 400 before a cache hit could serve it); the
    // registry chains them into one prefilter at load time
    let c = Config::from_env_map(&vars(&[
        ("PREFILTER_BLOCKLIST", "bad"),
        ("PREFILTER_RESULT_CACHE_DIR", "rc"),
    ]));
    let specs = c.plugin_specs().expect("specs");
    assert_eq!(specs.len(), 2);
    assert_eq!(specs[0].name, "keyword");
    assert_eq!(specs[1].name, "result_cache");
}

#[test]
fn config_precedence_cli_over_env_over_defaults() {
    let base = vars(&[
        ("PORT", "8081"),
        ("LCP_TH", "0.5"),
        ("META_MAX", "11"),
        ("BACKENDS", "old"),
    ]);
    let cli = Cli::parse(vec![
        "--port".to_string(),
        "9000".to_string(),
        "--meta-dir".to_string(),
        "cli_dir".to_string(),
    ])
    .unwrap();
    let merged = cli.merged_env(&base);
    // merged env: set flags override, untouched entries keep the env
    // value, unset flags add nothing
    assert_eq!(merged.get("PORT").map(String::as_str), Some("9000"));
    assert_eq!(merged.get("META_DIR").map(String::as_str), Some("cli_dir"));
    assert_eq!(merged.get("BACKENDS").map(String::as_str), Some("old"));
    assert!(!merged.contains_key("LLAMA_API_KEY"));
    // config: CLI > env > default
    let c = Config::from_env_map(&merged);
    assert_eq!(c.port, 9000); // CLI wins
    assert!((c.lcp_th - 0.5).abs() < f64::EPSILON); // env still applies
    assert_eq!(c.meta_max, 11); // env still applies
    assert_eq!(c.model_id, DEFAULT_MODEL_ID); // default when neither set
}

#[test]
fn config_from_cli_overrides_process_env() {
    let cli = Cli::parse(vec!["--port".to_string(), "1234".to_string()]).unwrap();
    assert_eq!(Config::from_cli(&cli).port, 1234);
    let empty = Cli::default();
    assert_eq!(Config::from_cli(&empty).port, Config::from_env().port);
}

#[test]
fn request_log_env_settings() {
    let c = Config::from_env_map(&vars(&[
        ("REQUEST_LOG", "true"),
        ("REQUEST_LOG_PATH", " logs/req.log "),
        ("REQUEST_LOG_MAX_BYTES", "12345"),
        ("REQUEST_LOG_KEEP", "7"),
        (
            "REQUEST_LOG_FIELDS",
            " cs-method , sc-status ,, lpcache-key ",
        ),
    ]));
    assert!(c.request_log_enabled);
    assert_eq!(c.request_log_path.to_string_lossy(), "logs/req.log");
    assert_eq!(c.request_log_max_bytes, 12345);
    assert_eq!(c.request_log_keep, 7);
    assert_eq!(
        c.request_log_fields,
        vec!["cs-method", "sc-status", "lpcache-key"]
    );
    // Invalid values fall back to the defaults with a warning.
    let c = Config::from_env_map(&vars(&[
        ("REQUEST_LOG", "maybe"),
        ("REQUEST_LOG_MAX_BYTES", "oops"),
        ("REQUEST_LOG_KEEP", "2.5"),
    ]));
    assert!(!c.request_log_enabled);
    assert_eq!(c.request_log_max_bytes, DEFAULT_REQUEST_LOG_MAX_BYTES);
    assert_eq!(c.request_log_keep, DEFAULT_REQUEST_LOG_KEEP);
    assert_eq!(c.request_log_path, PathBuf::from(DEFAULT_REQUEST_LOG_PATH));
    assert!(c.request_log_fields.is_empty());
}

#[test]
fn request_log_spec_synthesized_when_enabled() {
    let c = base_cfg()
        .with_request_log(
            PathBuf::from("/var/log/lpcache/req.log"),
            1000,
            2,
            Some(vec!["cs-method".to_string()]),
        )
        .with_prefilter_blocklist(vec!["foo".to_string()]);
    let specs = c.plugin_specs().unwrap();
    assert_eq!(specs.len(), 2);
    assert_eq!(specs[0].name, "keyword");
    let log = &specs[1];
    assert_eq!(log.name, "request_log");
    assert_eq!(log.params["path"], "/var/log/lpcache/req.log");
    assert_eq!(log.params["max_bytes"], 1000);
    assert_eq!(log.params["keep"], 2);
    assert_eq!(log.params["fields"], serde_json::json!(["cs-method"]));
    // Disabled by default: no spec at all (and no legacy plugins here).
    assert!(base_cfg().plugin_specs().unwrap().is_empty());
}

#[test]
fn request_log_spec_in_plugins_wins() {
    let explicit = r#"[{"name": "request_log", "params": {"path": "/explicit/req.log"}}]"#;
    // A request_log spec in PLUGINS takes precedence: the synthesized
    // one (from the enabled REQUEST_LOG_* settings) is not appended.
    let c = base_cfg()
        .with_plugins(Some(explicit.to_string()))
        .with_request_log(PathBuf::from("/synthesized/req.log"), 1000, 2, None);
    let specs = c.plugin_specs().unwrap();
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].name, "request_log");
    assert_eq!(specs[0].params["path"], "/explicit/req.log");
    // A request_log spec in PLUGINS is loaded on its own (the
    // REQUEST_LOG* settings stay at their defaults).
    let c = base_cfg().with_plugins(Some(explicit.to_string()));
    assert!(!c.request_log_enabled);
    let specs = c.plugin_specs().unwrap();
    assert_eq!(specs.len(), 1);
    assert!(specs.iter().any(|s| s.name == "request_log"));
}
