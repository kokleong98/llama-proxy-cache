//! Entry point (port of `proxycache.py` — uvicorn replaced by axum::serve).
//!
//! All adapter functionality (prefilter / result store / backend client)
//! lives in the `lpcache-plugins` crate. This binary only configures and
//! dynamically loads adapter instances from configuration at startup:
//! [`Config::plugin_specs`] (the `PLUGINS` env var / `--plugins` flag, or
//! the specs synthesized from the legacy `PREFILTER_*` settings) is fed to
//! the plugin registry, and the resulting `Arc<dyn Prefilter>` /
//! `Arc<dyn ResultStore>` / `Arc<dyn LlamaBackend>` objects are wired into
//! `AppState`.

use lpcache::app::{AppState, router, startup_meta_cleanup};
use lpcache::coalesce::SingleFlight;
use lpcache::config::{Cli, Config};
use lpcache::identity::IdentityRegistry;
use lpcache::meta_store::MetaStore;
use lpcache::plugins::{
    Accounting, Dashboard, LlamaBackend, PayloadLogger, PluginSpec, Prefilter, RequestLogger,
    ResultStore, ensure_builtin, global, load_accounting, load_dashboard, load_payload_loggers,
    load_prefilters, load_request_loggers,
};
use lpcache::slot_manager::SlotManager;
use serde_json::json;
use std::net::SocketAddr;
use std::sync::Arc;

/// Plugin name of the built-in llama.cpp backend client (instantiated once
/// per `BACKENDS` entry).
const BACKEND_PLUGIN: &str = "llama";

#[tokio::main]
async fn main() {
    let cli = match Cli::from_args() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("lpcache: {e}\n");
            eprintln!("{}", Cli::usage());
            std::process::exit(2);
        }
    };
    if cli.version {
        println!("{}", lpcache::config::version_string());
        return;
    }
    if cli.help {
        println!("{}", Cli::usage());
        return;
    }

    // Command line > environment > built-in defaults.
    let config = Config::from_cli(&cli);

    // The per-backend `model_id` must be all-or-nothing: a mixed set would
    // leave backends that can never match a request (silently dead). A bad
    // set is a startup error (it names the offending entries).
    if let Err(e) = config.validate_backends() {
        eprintln!("lpcache: {e}");
        std::process::exit(2);
    }

    // RUST_LOG takes precedence, then LOG_LEVEL (uvicorn used LOG_LEVEL too)
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(&config.log_level));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(true)
        .init();

    if let Err(e) = std::fs::create_dir_all(&config.meta_dir) {
        tracing::warn!(
            "could not create meta dir {}: {e}",
            config.meta_dir.display()
        );
    }

    // Startup scan of META_DIR: corrupt meta files are removed (and their
    // orphan KV files too, when STARTUP_CLEANUP_KV is set) so a
    // crash-corrupted cache dir self-heals before the first request.
    startup_meta_cleanup(&config);

    // Warm the in-memory meta mirror from the (now clean) meta dir:
    // restore-candidate selection then runs in memory for the whole
    // process lifetime (the store is re-synced after each periodic
    // cleanup round; see the `meta_store` module).
    let meta_store = Arc::new(MetaStore::new());
    let meta_loaded = meta_store.resync(&config.meta_dir);
    tracing::info!("meta_store_loaded n_entries={meta_loaded}");

    // Dynamically load the adapter plugins from configuration: the `PLUGINS`
    // env var / `--plugins` flag, or — when unset — the specs synthesized
    // from the legacy `PREFILTER_*` settings. A bad spec is a startup error
    // (it names the offending entry — fix it instead of working around it).
    let specs = match config.plugin_specs() {
        Ok(specs) => specs,
        Err(e) => {
            eprintln!("lpcache: {e}");
            std::process::exit(2);
        }
    };
    ensure_builtin();
    let registry = global();
    // Prefilter plugins (built-ins: keyword / chain / result_cache),
    // chained in spec order: short-circuit requests before any slot/backend
    // work.
    let prefilter: Option<Arc<dyn Prefilter>> = match load_prefilters(registry, &specs) {
        Ok(prefilter) => prefilter,
        Err(e) => {
            eprintln!("lpcache: failed to load prefilter plugin: {e}");
            std::process::exit(2);
        }
    };
    // The result store of the loaded prefilter (when it is backed by one,
    // e.g. the `result_cache` plugin): the proxy stores fresh non-streaming
    // backend results there after the backend call.
    let result_store: Option<Arc<dyn ResultStore>> =
        prefilter.as_ref().and_then(|pf| pf.result_store());
    if let Some(store) = &result_store
        && let Err(e) = store.prepare()
    {
        // Pre-create the backing store (e.g. the cache-result dir) so a
        // store failure is visible early.
        tracing::warn!("could not prepare result store: {e}");
    }
    if let Some(pf) = &prefilter {
        tracing::info!(
            "prefilter enabled: filter={} plugins={:?}",
            pf.name(),
            specs.iter().map(|s| s.name.clone()).collect::<Vec<_>>()
        );
    }

    // The optional request-log plugin (a `request_log` spec in `PLUGINS`, or
    // the one synthesized from the `REQUEST_LOG*` settings when `REQUEST_LOG`
    // is set): when present, every request is appended as one W3C XLF record
    // when its response completes. A bad spec is a startup error.
    let request_log: Option<Arc<dyn RequestLogger>> = match load_request_loggers(registry, &specs) {
        Ok(log) => log,
        Err(e) => {
            eprintln!("lpcache: failed to load request-log plugin: {e}");
            std::process::exit(2);
        }
    };
    if let Some(rlog) = &request_log {
        if let Err(e) = rlog.prepare() {
            eprintln!("lpcache: failed to prepare request log: {e}");
            std::process::exit(2);
        }
        tracing::info!("request logging enabled: {}", rlog.name());
    }

    // The optional request-payload-logging plugin (a `payload_log` spec in
    // `PLUGINS`, or the one synthesized from the `REQUEST_PAYLOAD_DIR`
    // setting): when present, each chat request's raw payload is written
    // to a unique file in its configured directory as it arrives (before
    // parsing, prefiltering or backend dispatch — malformed and rejected
    // requests are captured too). A bad spec is a startup error.
    let payload_log: Option<Arc<dyn PayloadLogger>> = match load_payload_loggers(registry, &specs) {
        Ok(log) => log,
        Err(e) => {
            eprintln!("lpcache: failed to load payload-log plugin: {e}");
            std::process::exit(2);
        }
    };
    if let Some(plog) = &payload_log {
        if let Err(e) = plog.prepare() {
            eprintln!("lpcache: failed to prepare payload log: {e}");
            std::process::exit(2);
        }
        tracing::info!("payload logging enabled: {}", plog.name());
    }

    // The optional dashboard plugin (a `dashboard` spec in `PLUGINS`): when
    // present it serves the real-time statistics web page at its configured
    // `path` (default `/dashboard`) and its stats API at
    // `{path}/api/stats`, and receives one record per finished request
    // (its own page/stats routes are excluded).
    // A bad spec is a startup error.
    let dashboard: Option<Arc<dyn Dashboard>> = match load_dashboard(registry, &specs) {
        Ok(d) => d,
        Err(e) => {
            eprintln!("lpcache: failed to load dashboard plugin: {e}");
            std::process::exit(2);
        }
    };
    if let Some(d) = &dashboard {
        tracing::info!(
            "dashboard enabled: {} at {} (stats at {})",
            d.name(),
            d.path(),
            d.stats_path()
        );
    }
    // The optional usage accounting plugin (an `accounting` spec in
    // `PLUGINS`, or the one synthesized from the `ACCOUNTING_DIR`
    // setting): when present, every finished request is handed to a
    // bounded spool queue and appended as one compact JSONL record by a
    // dedicated writer thread — accounting I/O never blocks the request
    // path — for the separate `lpcache-accountant` process to aggregate.
    // A bad spec is a startup error.
    let accounting: Option<Arc<dyn Accounting>> = match load_accounting(registry, &specs) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("lpcache: failed to load accounting plugin: {e}");
            std::process::exit(2);
        }
    };
    if let Some(acc) = &accounting {
        if let Err(e) = acc.prepare() {
            eprintln!("lpcache: failed to prepare accounting spool: {e}");
            std::process::exit(2);
        }
        acc.start();
        tracing::info!("accounting enabled: {}", acc.name());
    }

    let port = config.port;
    // One backend client per `BACKENDS` entry, instantiated through the
    // plugin registry by the built-in `llama` plugin with the per-backend
    // URL plus the shared auth/timeout settings.
    let mut clients: Vec<Arc<dyn LlamaBackend>> = Vec::new();
    for be in &config.backends {
        let spec = PluginSpec::new(
            BACKEND_PLUGIN,
            json!({
                "url": be.url,
                "api_key": config.api_key,
                "timeout_secs": config.request_timeout.as_secs_f64(),
            }),
        );
        match registry.create_backend(&spec) {
            Ok(client) => clients.push(client),
            Err(e) => tracing::error!("backend client init failed url={}: {e}", be.url),
        }
    }

    let sm = Arc::new(
        SlotManager::new(&config.backends, clients.clone())
            .with_save_retry(
                config.save_retries,
                std::time::Duration::from_millis(config.save_retry_delay_ms),
            )
            .with_routing_policy(config.slot_routing_policy),
    );
    // Caller identity registry (when `--identity-file` /
    // `LPCACHE_IDENTITY_FILE` is set): a missing or invalid identity file
    // is a startup error (fail fast; a post-boot reload failure keeps the
    // old snapshot instead — see the `identity` module). An optional
    // `--identity-import-file` / `LPCACHE_IDENTITY_IMPORT_FILE` list of
    // identities (raw or pre-hashed keys) is merged into the registry at
    // startup and persisted to the identity file (raw keys are hashed
    // here and never written to the store).
    let identity = match (&config.identity_file, &config.identity_import_file) {
        (None, None) => None,
        (Some(path), import) => {
            let reg = match IdentityRegistry::load(path) {
                Ok(reg) => reg,
                Err(e) => {
                    eprintln!("lpcache: failed to load identity file: {e}");
                    std::process::exit(2);
                }
            };
            if let Some(ipath) = import {
                let entries = match lpcache::identity::read_import_file(ipath) {
                    Ok(entries) => entries,
                    Err(e) => {
                        eprintln!("lpcache: failed to read identity import file: {e}");
                        std::process::exit(2);
                    }
                };
                if let Err(e) = reg.add_all(entries) {
                    eprintln!("lpcache: failed to merge identity imports: {e}");
                    std::process::exit(2);
                }
                if let Err(e) = reg.persist() {
                    eprintln!("lpcache: failed to persist identity imports: {e}");
                    std::process::exit(2);
                }
                tracing::info!("identity imports merged from {}", ipath.display());
            }
            tracing::info!("identity checking enabled from {}", path.display());
            Some(Arc::new(reg))
        }
        (None, Some(_)) => {
            eprintln!(
                "lpcache: --identity-import-file requires --identity-file (the hash store imports merge into)"
            );
            std::process::exit(2);
        }
    };
    let state = AppState {
        config: Arc::new(config.clone()),
        clients,
        sm,
        sf: Arc::new(SingleFlight::new()),
        prefilter,
        result_store,
        request_log,
        payload_log,
        dashboard,
        accounting,
        identity,
        meta_store,
    };

    // Warn early if a configured --slot-save-path dir is missing: pruning
    // would then remove meta files but not the (invisible) KV files.
    for dir in config.slot_save_dirs() {
        if !dir.is_dir() {
            tracing::warn!(
                "slot_save_path {} does not exist; KV files will not be pruned there",
                dir.display()
            );
        }
    }

    tracing::info!(
        "app_start version={} n_backends={} port={} meta_max={} stream_queue={}",
        lpcache::config::VERSION,
        state.clients.len(),
        port,
        config.meta_max,
        config.stream_queue_size
    );
    if config.model_routing_enabled() {
        tracing::info!(
            "model_routing_enabled models={:?}",
            config.available_model_ids()
        );
    }

    let listener = match tokio::net::TcpListener::bind(("0.0.0.0", port)).await {
        Ok(l) => l,
        Err(e) => {
            tracing::error!("bind 0.0.0.0:{port} failed: {e}");
            std::process::exit(1);
        }
    };
    tracing::info!("listening on 0.0.0.0:{port}");

    // Background recovery probe (deviation from Python): once per second,
    // backends still in failure cooldown are checked via GET /v1/models;
    // a live answer clears the cooldown so they re-join the slot pool
    // immediately instead of waiting out the (escalated) cooldown.
    {
        let sm = Arc::clone(&state.sm);
        tokio::spawn(async move {
            let mut iv = tokio::time::interval(std::time::Duration::from_secs(1));
            loop {
                iv.tick().await;
                let _ = sm.probe_down_backends().await;
            }
        });
    }

    // Periodic KV cache + meta cleanup (KV_CLEANUP_INTERVAL_SECS, default
    // 60 s; 0 = disabled): each round, on the blocking pool, evicts per
    // conversation prefix-chain the keys older than the newest
    // MAX_CHAIN_KEPT_DEPTH (meta file + same-named KV files in the
    // slot-save dirs) and re-enforces the META_MAX LRU bound. It shares
    // no locks with the request path; see the `kv_cleanup` module for the
    // race-safety details.
    if config.kv_cleanup_interval_secs > 0 {
        let cfg = Arc::clone(&state.config);
        let meta_store = Arc::clone(&state.meta_store);
        let interval_secs = config.kv_cleanup_interval_secs;
        tracing::info!(
            "kv_cleanup_enabled interval_secs={} max_chain_kept_depth={}",
            interval_secs,
            config.max_chain_kept_depth
        );
        tokio::spawn(async move {
            let mut iv = tokio::time::interval(std::time::Duration::from_secs(interval_secs));
            loop {
                iv.tick().await;
                // All disk I/O stays on the blocking pool — never block an
                // async worker thread (or, worse, the request path).
                let cfg = Arc::clone(&cfg);
                let meta_store = Arc::clone(&meta_store);
                let handle = tokio::task::spawn_blocking(move || {
                    let stats = lpcache::kv_cleanup::run_cleanup(&cfg);
                    // Re-sync the in-memory meta mirror after the round:
                    // evicted/externally changed files self-heal into the
                    // store (and orphan slot tags are dropped) — the disk
                    // remains the source of truth.
                    meta_store.resync(&cfg.meta_dir);
                    stats
                });
                // A failed round must not kill the loop: log and continue.
                if let Err(e) = handle.await {
                    tracing::warn!("kv_cleanup_round_failed: {e}");
                }
            }
        });
    }

    // `into_make_service_with_connect_info` so the request log's `c-ip`
    // field is populated with the client address.
    let app = router(state).into_make_service_with_connect_info::<SocketAddr>();
    let _ = axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            tracing::info!("shutdown signal received");
        })
        .await;
    tracing::info!("app stopped");
}
