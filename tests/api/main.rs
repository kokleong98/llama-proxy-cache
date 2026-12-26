//! End-to-end tests: the proxy (axum app) in front of a mock llama.cpp
//! backend, mirroring the request flows in `app.py`.
//!
//! ## Layout
//!
//! This file owns the shared harness every theme module reaches through
//! `use crate::*;` (the `make_state*` builders, `ServedProxy`, the
//! request helpers); the 93 tests live in the `tests/api/<theme>.rs`
//! submodules declared below.

mod accounting;
mod chat;
mod coalesce;
mod control;
mod dashboard;
mod failover;
mod kv;
mod kv_policy;
mod multi_model;
mod payload_log;
mod prefilter;
mod request_log;
mod result_cache;

use axum::body::{Body, to_bytes};
use lpcache::app::{AppState, router, startup_meta_cleanup};
use lpcache::coalesce::SingleFlight;
use lpcache::config::{
    BackendConf, BackendRole, Config, DEFAULT_STREAM_QUEUE_SIZE, PdDecodeMode, RoutingPolicy,
};
use lpcache::meta_store::MetaStore;
use lpcache::mock_backend::MockLlama;
use lpcache::plugins::registry::PluginFactory;
use lpcache::plugins::{LlamaBackend, LlamaClient, Prefilter, ResultStore};
use lpcache::slot_manager::SlotManager;
use serde_json::{Value, json};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tower::ServiceExt;

/// The backend model id reported by the mock (used inside cache keys).
const BACKEND_MODEL: &str = "backend-model";

async fn make_state(
    n_slots: usize,
    acquire_timeout: Option<Duration>,
) -> (AppState, MockLlama, tempfile::TempDir) {
    make_state_inner(
        n_slots,
        acquire_timeout,
        false,
        DEFAULT_STREAM_QUEUE_SIZE,
        None,
        RoutingPolicy::default(),
        0.0,
    )
    .await
}

/// Like [`make_state`], but with concurrent-request coalescing enabled.
async fn make_state_coalesce(n_slots: usize) -> (AppState, MockLlama, tempfile::TempDir) {
    make_state_inner(
        n_slots,
        None,
        true,
        DEFAULT_STREAM_QUEUE_SIZE,
        None,
        RoutingPolicy::default(),
        0.0,
    )
    .await
}

/// Like [`make_state`], but with a custom `STREAM_QUEUE_SIZE`.
async fn make_state_stream_queue(
    n_slots: usize,
    stream_queue_size: usize,
) -> (AppState, MockLlama, tempfile::TempDir) {
    make_state_inner(
        n_slots,
        None,
        false,
        stream_queue_size,
        None,
        RoutingPolicy::default(),
        0.0,
    )
    .await
}

/// Like [`make_state_coalesce`], but with a custom `STREAM_QUEUE_SIZE`.
async fn make_state_coalesce_stream_queue(
    n_slots: usize,
    stream_queue_size: usize,
) -> (AppState, MockLlama, tempfile::TempDir) {
    make_state_inner(
        n_slots,
        None,
        true,
        stream_queue_size,
        None,
        RoutingPolicy::default(),
        0.0,
    )
    .await
}

/// Like [`make_state`], but with the built-in keyword prefilter enabled
/// (`keywords`, case-insensitive).
async fn make_state_prefilter(
    n_slots: usize,
    keywords: &[&str],
) -> (AppState, MockLlama, tempfile::TempDir) {
    make_state_inner(
        n_slots,
        None,
        false,
        DEFAULT_STREAM_QUEUE_SIZE,
        Some((keywords, true)),
        RoutingPolicy::default(),
        0.0,
    )
    .await
}

/// Like [`make_state_coalesce`], but with the built-in keyword prefilter
/// enabled (`keywords`, case-insensitive).
async fn make_state_prefilter_coalesce(
    keywords: &[&str],
) -> (AppState, MockLlama, tempfile::TempDir) {
    make_state_inner(
        2,
        None,
        true,
        DEFAULT_STREAM_QUEUE_SIZE,
        Some((keywords, true)),
        RoutingPolicy::default(),
        0.0,
    )
    .await
}

/// (prefilter, result store) loaded from a config's plugin specs.
type LoadedPrefilter = (Option<Arc<dyn Prefilter>>, Option<Arc<dyn ResultStore>>);

/// Load the prefilter plugin (and the result store of the plugin that
/// backs it, when it has one) from the config's plugin specs — the same
/// dynamic loading path the `lpcache` binary uses.
fn load_prefilter(cfg: &Config) -> LoadedPrefilter {
    let specs = cfg.plugin_specs().expect("plugin specs");
    let prefilter =
        lpcache::plugins::load_prefilters(&lpcache::plugins::Registry::with_builtins(), &specs)
            .expect("load prefilter");
    let result_store = prefilter.as_ref().and_then(|pf| pf.result_store());
    (prefilter, result_store)
}

async fn make_state_inner(
    n_slots: usize,
    acquire_timeout: Option<Duration>,
    coalesce: bool,
    stream_queue_size: usize,
    prefilter: Option<(&[&str], bool)>,
    policy: RoutingPolicy,
    skip_save_similarity_th: f64,
) -> (AppState, MockLlama, tempfile::TempDir) {
    let mock = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("tempdir");
    let mut cfg = Config::new(
        vec![BackendConf {
            url: mock.url(),
            n_slots,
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
    .with_coalesce_requests(coalesce)
    .with_stream_queue_size(stream_queue_size)
    .with_skip_save_similarity_th(skip_save_similarity_th);
    if let Some((keywords, case_insensitive)) = prefilter {
        cfg = cfg
            .with_prefilter_blocklist(keywords.iter().map(ToString::to_string).collect())
            .with_prefilter_case_insensitive(case_insensitive);
    }
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
    let sm = SlotManager::new(&cfg.backends, clients.clone());
    let sm = sm.with_routing_policy(policy);
    let sm = match acquire_timeout {
        Some(d) => sm.with_acquire_timeout(d),
        None => sm,
    };
    let sm = Arc::new(sm);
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
    (state, mock, td)
}

/// A state wired for PD disaggregation with two dedicated backends — a
/// `role=prefill` backend and a `role=decode` backend (one slot each) — so a
/// `disagg` handoff must transfer the KV across backends. PD is enabled with
/// the given decode mode and a 1-token prefill.
async fn make_state_pd(
    n_slots: usize,
    mode: PdDecodeMode,
) -> (AppState, MockLlama, MockLlama, tempfile::TempDir) {
    let prefill_mock = MockLlama::start(BACKEND_MODEL).await;
    let decode_mock = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("tempdir");
    let cfg = Config::new(
        vec![
            BackendConf {
                url: prefill_mock.url(),
                n_slots,
                slot_save_path: None,
                kv_cache: true,
                model_id: None,
                role: BackendRole::Prefill,
            },
            BackendConf {
                url: decode_mock.url(),
                n_slots,
                slot_save_path: None,
                kv_cache: true,
                model_id: None,
                role: BackendRole::Decode,
            },
        ],
        100, // words per block
        500, // big threshold words
        0.6, // LCP threshold
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0,
    )
    .with_pd(true, mode, 0);
    let prefill_client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let decode_client = Arc::new(
        LlamaClient::new(&cfg.backends[1].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![
        Arc::clone(&prefill_client) as Arc<dyn LlamaBackend>,
        Arc::clone(&decode_client) as Arc<dyn LlamaBackend>,
    ];
    let sm = Arc::new(SlotManager::new(&cfg.backends, clients.clone()));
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
    (state, prefill_mock, decode_mock, td)
}

async fn make_app() -> (axum::Router, MockLlama, tempfile::TempDir) {
    let (state, mock, td) = make_state(2, None).await;
    (router(state), mock, td)
}

/// Like [`make_app`], but pinned to the `lru` routing policy: the tests
/// built on it exercise the free-first/LRU pick and where its restore wire
/// calls land (the `key_affinity` default would skip the restore on a slot
/// already running the key).
async fn make_app_lru() -> (axum::Router, MockLlama, tempfile::TempDir) {
    let (state, mock, td) = make_state_inner(
        2,
        None,
        false,
        DEFAULT_STREAM_QUEUE_SIZE,
        None,
        RoutingPolicy::Lru,
        0.0,
    )
    .await;
    (router(state), mock, td)
}

/// The proxy served on a real local TCP port. Client-disconnect behaviour
/// requires a real connection: in-process `tower` calls never "disconnect".
struct ServedProxy {
    pub addr: SocketAddr,
    task: tokio::task::JoinHandle<()>,
}

impl ServedProxy {
    async fn serve(app: axum::Router) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind proxy");
        let addr = listener.local_addr().expect("proxy addr");
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self { addr, task }
    }
}

impl Drop for ServedProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn post_json(body: &Value) -> axum::http::Request<Body> {
    axum::http::Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .expect("request")
}

/// Grab a free local TCP port (bind :0, read the port, drop the socket).
fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind free port");
    listener.local_addr().expect("local addr").port()
}

fn get_req(uri: &str) -> axum::http::Request<Body> {
    axum::http::Request::builder()
        .method("GET")
        .uri(uri)
        .body(Body::empty())
        .expect("request")
}

/// `POST {uri}` with a JSON body (the `/_control/...` operator endpoints).
fn post_req(uri: &str, body: &Value) -> axum::http::Request<Body> {
    axum::http::Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .expect("request")
}

/// `n` distinct words: `word0 word1 ... word{n-1}`.
fn words(n: usize) -> String {
    (0..n)
        .map(|i| format!("word{i}"))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Cache key the proxy computes for a single-message conversation.
fn expected_key(prefix: &str) -> String {
    let full = format!("{BACKEND_MODEL}\n{prefix}");
    lpcache::hashing::prefix_key_sha256(&full)
}

/// KV filename the proxy saves/restores in these legacy (model-routing
/// disabled) tests: `{lowercase(model_id)}_{key}`, where the model id is
/// the one the mock backend reports (`BACKEND_MODEL`).
fn kv_name(key: &str) -> String {
    lpcache::hashing::kv_basename(BACKEND_MODEL, key)
}

/// Meta filename the proxy writes for `key` in these legacy tests:
/// `{lowercase(model_id)}_{key}.meta.json` (see `hashing::meta_basename`).
/// The bare `{key}.meta.json` name is the pre-model-prefix legacy shape.
fn meta_name(key: &str) -> String {
    lpcache::hashing::meta_basename(BACKEND_MODEL, key)
}

async fn read_body(resp: axum::http::Response<Body>) -> Value {
    let bytes = to_bytes(resp.into_body(), usize::MAX).await.expect("body");
    serde_json::from_slice(&bytes).expect("json body")
}
