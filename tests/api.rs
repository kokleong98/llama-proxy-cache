//! End-to-end tests: the proxy (axum app) in front of a mock llama.cpp
//! backend, mirroring the request flows in `app.py`.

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

#[tokio::test]
async fn models_endpoint_returns_configured_id() {
    let (app, _mock, _td) = make_app().await;
    let resp = app.oneshot(get_req("/v1/models")).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v, json!({ "data": [{ "id": "llama.cpp" }] }));
}

#[tokio::test]
async fn nonstream_small_request_no_save_no_meta() {
    let (app, mock, td) = make_app().await;
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hello world" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v["choices"][0]["message"]["content"], "mock reply");

    let calls = mock.state.calls.lock().await;
    assert_eq!(calls.chat_bodies.len(), 1);
    let sent = &calls.chat_bodies[0];
    // root fields (as set by app.py + the client's slot pin)
    assert_eq!(sent["model"], "m1");
    assert_eq!(sent["cache_prompt"], false);
    assert_eq!(sent["n_keep"], -1);
    assert_eq!(sent["_slot_id"], 0);
    assert_eq!(sent["slot_id"], 0);
    assert_eq!(sent["id_slot"], 0);
    // options
    assert_eq!(sent["options"]["slot_id"], 0);
    assert_eq!(sent["options"]["id_slot"], 0);
    assert_eq!(sent["options"]["n_keep"], -1);
    assert_eq!(sent["options"]["cache_prompt"], false);
    // query
    let q = &calls.chat_queries[0];
    assert!(q.contains(&("slot_id".to_string(), "0".to_string())));
    assert!(q.contains(&("id_slot".to_string(), "0".to_string())));
    // small request: no save, no restore, no meta files
    assert!(calls.saves.is_empty());
    assert!(calls.restores.is_empty());
    assert_eq!(std::fs::read_dir(td.path()).expect("read dir").count(), 0);
}

#[tokio::test]
async fn small_requests_move_on_to_the_next_free_slot() {
    // Regression: a successful small JSON request never saves, so without an
    // explicit `mark_used` on the success path the first slot stayed in the
    // "never used" free tier forever (the tier scans in insertion order) and
    // intercepted every small request — all other slots sat idle.
    let (app, mock, _td) = make_app().await; // 1 backend, 2 slots
    for i in 0..3 {
        let body = json!({
            "model": "m1",
            "stream": false,
            "messages": [{ "role": "user", "content": format!("small prompt {i}") }]
        });
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        assert_eq!(resp.status(), 200);
        let _ = to_bytes(resp.into_body(), usize::MAX).await.expect("body");
    }
    let calls = mock.state.calls.lock().await;
    assert_eq!(calls.chat_bodies.len(), 3);
    // free tier: the never-used slots in insertion order, then LRU rotation
    assert_eq!(calls.chat_bodies[0]["options"]["slot_id"], 0);
    assert_eq!(calls.chat_bodies[1]["options"]["slot_id"], 1);
    assert_eq!(calls.chat_bodies[2]["options"]["slot_id"], 0); // LRU: slot 0 is oldest
    assert!(calls.saves.is_empty(), "small requests never save");
}

#[tokio::test]
async fn nonstream_big_request_saves_and_writes_meta() {
    let (app, mock, td) = make_app().await;
    let content = words(600); // > 500 -> "big"
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": content.clone() }]
    });
    let key = expected_key(&content);

    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v["choices"][0]["message"]["content"], "mock reply");

    let calls = mock.state.calls.lock().await;
    assert_eq!(calls.saves, vec![(0usize, kv_name(&key))]);
    assert_eq!(calls.chat_bodies[0]["cache_prompt"], true);
    assert!(calls.restores.is_empty());

    let meta_path = td.path().join(meta_name(&key));
    assert!(meta_path.exists(), "meta file missing: {meta_path:?}");
    let meta: Value =
        serde_json::from_str(&std::fs::read_to_string(&meta_path).expect("read meta"))
            .expect("meta json");
    assert_eq!(meta["key"], key);
    assert_eq!(meta["model_id"], BACKEND_MODEL);
    assert_eq!(meta["wpb"], 100);
    assert_eq!(meta["blocks"].as_array().expect("blocks").len(), 6);
    assert_eq!(meta["prefix_len"], content.chars().count());
    assert!(meta["timestamp"].as_f64().expect("ts") > 0.0);
}
#[tokio::test]
async fn second_big_request_restores_saved_cache() {
    let (app, mock, _td) = make_app_lru().await;
    let a = words(600);
    // 1st request: no meta exists yet -> no restore, saves key_a
    let body1 = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": a.clone() }]
    });
    let resp = app.clone().oneshot(post_json(&body1)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await.expect("body");

    let key_a = expected_key(&a);
    assert_eq!(
        mock.state.calls.lock().await.saves.clone(),
        vec![(0usize, kv_name(&key_a))]
    );

    // 2nd request: same prefix + extra tail -> LCP ratio 1.0 >= 0.6
    // -> restore key_a into the next free slot (0,1)
    let b = format!("{a} tail x y z");
    let body2 = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": b.clone() }]
    });
    let resp = app.clone().oneshot(post_json(&body2)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await.expect("body");

    let calls = mock.state.calls.lock().await;
    // request 1 had no candidate, so this restore belongs to request 2
    assert_eq!(calls.restores, vec![(1usize, kv_name(&key_a))]);
    assert_eq!(calls.chat_bodies.len(), 2);
    assert_eq!(calls.chat_bodies[1]["options"]["slot_id"], 1);
    assert_eq!(calls.chat_bodies[1]["cache_prompt"], true);
    // and the new key was saved after the 2nd chat
    let key_b = expected_key(&b);
    assert_eq!(
        calls.saves,
        vec![(0usize, kv_name(&key_a)), (1usize, kv_name(&key_b))]
    );
}

#[tokio::test]
async fn pd_disagg_prefills_then_decodes_with_kv_transfer() {
    let (state, prefill_mock, decode_mock, _td) = make_state_pd(1, PdDecodeMode::Disagg).await;
    let app = router(state);
    let content = words(600); // > 500 -> "big"
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": content.clone() }]
    });
    let key = expected_key(&content);
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v["choices"][0]["message"]["content"], "mock reply");
    // Prefill ran on the prefill backend and saved the KV there (and never
    // restored — the prefill starts from a clean slot).
    let pcalls = prefill_mock.state.calls.lock().await;
    assert_eq!(pcalls.saves, vec![(0usize, kv_name(&key))]);
    assert!(
        pcalls.restores.is_empty(),
        "prefill restores: {:?}",
        pcalls.restores
    );
    // The prefill's chat was bounded to max_tokens=0 (the new default).
    assert_eq!(pcalls.chat_bodies[0]["max_tokens"], json!(0));
    // The decode backend restored that KV before decoding (the PD transfer),
    // and the response came from it.
    let dcalls = decode_mock.state.calls.lock().await;
    assert_eq!(dcalls.restores, vec![(0usize, kv_name(&key))]);
    assert!(!dcalls.chat_bodies.is_empty(), "decode never chatted");
}

#[tokio::test]
async fn pd_fused_mode_matches_legacy_big_request() {
    // `fused` mode must behave exactly like the legacy single big request:
    // no PD pre-step, no KV transfer between backends, one save.
    let (state, prefill_mock, decode_mock, _td) = make_state_pd(1, PdDecodeMode::Fused).await;
    let app = router(state);
    let content = words(600); // > 500 -> "big"
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": content.clone() }]
    });
    let key = expected_key(&content);
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = read_body(resp).await;
    // Fused: one save, no restore, and it all lands on the (role-agnostic)
    // first backend — the decode backend is never touched.
    let pcalls = prefill_mock.state.calls.lock().await;
    assert_eq!(pcalls.saves, vec![(0usize, kv_name(&key))]);
    assert!(pcalls.restores.is_empty());
    let dcalls = decode_mock.state.calls.lock().await;
    assert!(dcalls.saves.is_empty());
    assert!(dcalls.restores.is_empty());
}

#[tokio::test]
async fn stream_request_passes_sse_and_saves_afterwards() {
    let (app, mock, td) = make_app().await;
    let body = json!({
        "model": "m1",
        "stream": true,
        "messages": [{ "role": "user", "content": "hi there" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let ctype = resp
        .headers()
        .get("content-type")
        .expect("content-type")
        .to_str()
        .expect("str")
        .to_string();
    assert!(
        ctype.starts_with("text/event-stream"),
        "content-type: {ctype}"
    );

    let bytes = to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("stream body");
    let text = String::from_utf8_lossy(&bytes).to_string();
    assert!(text.contains("Hello"), "body: {text}");
    assert!(text.contains("world"), "body: {text}");
    assert!(text.contains("[DONE]"), "body: {text}");

    // The reader task saves + writes meta after the stream ends — always,
    // even for small requests (same as the Python reader task).
    let key = expected_key("hi there");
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
    assert_eq!(mock.state.saves().await, vec![(0usize, kv_name(&key))]);
    assert!(td.path().join(meta_name(&key)).exists());
}

#[tokio::test]
async fn nonstream_client_cancel_aborts_upstream() {
    // Single slot + short acquire timeout: if the cancelled handler leaked
    // its slot, the follow-up request would 503 instead of 200.
    let (state, mock, _td) = make_state(1, Some(Duration::from_secs(2))).await;
    let proxy = ServedProxy::serve(router(state)).await;

    // The mock takes 1 s to produce the JSON body: the proxy's request to
    // the backend stays in flight for that whole second.
    mock.state.set_chat_body_delay(Duration::from_millis(1000));
    mock.state.reset_json_bodies_produced();

    let client = reqwest::Client::new();
    let url = format!("http://{}/v1/chat/completions", proxy.addr);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hi there" }]
    });

    // Start the request, let it reach the backend, then cancel it (dropping
    // the in-flight reqwest future = the client going away).
    let send = client.post(&url).json(&body).send();
    let handle = tokio::spawn(send);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        mock.state.chat_bodies().await.len(),
        1,
        "request must reach the backend before the cancel"
    );
    handle.abort();

    // The proxy must abort its request to the backend: the mock must never
    // produce the JSON body.
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(
        mock.state.json_bodies_produced(),
        0,
        "upstream request must be aborted when the client cancels"
    );

    // The slot must have been released by the cancelled handler (its guard
    // is dropped with the future), so the follow-up succeeds on the single
    // slot instead of timing out (-> 503).
    mock.state.set_chat_body_delay(Duration::ZERO);
    let follow = client
        .post(&url)
        .json(&body)
        .send()
        .await
        .expect("follow-up request");
    assert_eq!(follow.status(), 200);
    let _ = follow.bytes().await.expect("follow-up body");
}

#[tokio::test]
async fn stream_client_cancel_aborts_upstream_over_tcp() {
    use futures::StreamExt;

    let (app, mock, td) = make_app().await;
    let proxy = ServedProxy::serve(app).await;

    // 3 chunks, 500 ms apart: without cancellation the mock would produce
    // all of them even after the client is gone.
    mock.state
        .set_stream_chunk_delay(Duration::from_millis(500));
    mock.state.reset_chunks_produced();

    let client = reqwest::Client::new();
    let url = format!("http://{}/v1/chat/completions", proxy.addr);
    let body = json!({
        "model": "m1",
        "stream": true,
        "messages": [{ "role": "user", "content": "hi there" }]
    });

    // Client: open the stream, read the first chunk, then disconnect (drop
    // the response = close the connection).
    let send = client.post(&url).json(&body).send();
    let handle = tokio::spawn(async move {
        let resp = send.await.expect("response");
        let mut data = resp.bytes_stream();
        let first = data.next().await.expect("first chunk").expect("bytes");
        assert!(!first.is_empty());
        // dropping the response closes the connection
    });
    // Wait for the first chunk (~500 ms) and the task to drop the response.
    tokio::time::sleep(Duration::from_millis(800)).await;
    handle.await.expect("client task");

    // The proxy must abort the upstream stream right away: the mock never
    // produces chunk 2 (which would appear ~500 ms after chunk 1).
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(
        mock.state.chunks_produced(),
        1,
        "upstream stream must be aborted when the client disconnects"
    );
    // ...and it stays aborted (not merely paused).
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(mock.state.chunks_produced(), 1);

    // The reader's cleanup still ran: KV save + meta, same as a normal
    // stream end.
    let key = expected_key("hi there");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if !mock.state.saves().await.is_empty() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for save after client disconnect"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(mock.state.saves().await, vec![(0usize, kv_name(&key))]);
    assert!(td.path().join(meta_name(&key)).exists());
}

#[tokio::test]
async fn stream_provider_error_is_passed_through() {
    let (app, mock, _td) = make_app().await;
    mock.state
        .chat_status
        .store(500, std::sync::atomic::Ordering::SeqCst);
    let body = json!({
        "model": "m1",
        "stream": true,
        "messages": [{ "role": "user", "content": "hi" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 500);
    let v = read_body(resp).await;
    assert!(
        v["error"]
            .as_str()
            .expect("error")
            .contains("mock chat failure")
    );
    assert!(mock.state.saves().await.is_empty());
}

#[tokio::test]
async fn nonstream_provider_error_becomes_500() {
    let (app, mock, _td) = make_app().await;
    mock.state
        .chat_status
        .store(500, std::sync::atomic::Ordering::SeqCst);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hi" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 500);
    let v = read_body(resp).await;
    assert!(v["error"].as_str().expect("error").contains("500"));
    assert!(mock.state.saves().await.is_empty());
}

#[tokio::test]
async fn nonstream_json_array_provider_returns_502() {
    let (app, mock, _td) = make_app().await;
    mock.state
        .set_raw_response("application/json", "[1,2,3]")
        .await;
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hi" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 502);
    let v = read_body(resp).await;
    assert_eq!(v["error"], "provider non-JSON body");
    assert!(mock.state.saves().await.is_empty());
}

#[tokio::test]
async fn invalid_json_body_rejected() {
    let (app, _mock, _td) = make_app().await;
    let req = axum::http::Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("content-type", "application/json")
        .body(Body::from("not json"))
        .expect("request");
    let resp = app.oneshot(req).await.expect("resp");
    assert_eq!(resp.status(), 422);
}

#[tokio::test]
async fn model_defaults_to_configured_id_when_missing() {
    let (app, mock, _td) = make_app().await;
    let body = json!({
        "stream": false,
        "messages": [{ "role": "user", "content": "hi" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v["choices"][0]["message"]["content"], "mock reply");
    // and the configured MODEL_ID is forwarded to the backend
    let sent = &mock.state.chat_bodies().await[0];
    assert_eq!(sent["model"], "llama.cpp");
}

#[tokio::test]
async fn dead_backend_traffic_fails_over_to_live_backend() {
    // backend 0 = live mock, backend 1 = closed port (connection refused).
    // Big requests so saves stamp `last_used` and the free/LRU paths rotate.
    let mock = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("tempdir");
    let cfg = Config::new(
        vec![
            BackendConf {
                url: mock.url(),
                n_slots: 1,
                slot_save_path: None,
                kv_cache: true,
                model_id: None,
                role: BackendRole::Both,
            },
            BackendConf {
                url: "http://127.0.0.1:9".to_string(),
                n_slots: 1,
                slot_save_path: None,
                kv_cache: true,
                model_id: None,
                role: BackendRole::Both,
            },
        ],
        100,
        500,
        0.6,
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0,
    );
    let c0 =
        Arc::new(LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("c0"));
    let c1 =
        Arc::new(LlamaClient::new(&cfg.backends[1].url, cfg.request_timeout, None).expect("c1"));
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![
        Arc::clone(&c0) as Arc<dyn LlamaBackend>,
        Arc::clone(&c1) as Arc<dyn LlamaBackend>,
    ];
    let sm = Arc::new(
        SlotManager::new(&cfg.backends, clients.clone())
            .with_backend_cooldown(Duration::from_secs(60)),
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

    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": words(600) }]
    });
    let mut statuses = Vec::new();
    for _ in 0..4 {
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        statuses.push(resp.status().as_u16());
        let _ = to_bytes(resp.into_body(), usize::MAX).await;
    }
    // req1 -> (0,0) live -> 200 (the save stamps slot (0,0) used and records
    //        the key as running there)
    // req2 -> (1,0) free -> restore fails (backend dead) -> chat: connection
    //        refused -> breaker(be1) -> retried on (0,0) live -> 200
    //        (transparent failover; the retry's restore is skipped — the
    //        slot is already running the key from req1's save)
    // req3/4 -> be1 in cooldown -> (0,0) -> restore skipped (already running)
    assert_eq!(statuses, vec![200, 200, 200, 200]);
    // all chats (including the retry) landed on the live backend. Only req1
    // saved: req2's retry and req3/4 are warm self-restores (the slot was
    // already running the key, no backend call) and their meta file is still
    // on disk, so SKIP_SAVE_ON_SELF_RESTORE skips their redundant saves.
    let saves = mock.state.saves().await;
    assert_eq!(saves.len(), 1);
    // the only restore attempt was req2's doomed one on the dead backend
    // (unrecorded); the live backend's slot was already running the key, so
    // every restore targeting it was skipped
    let restores = mock.state.restores().await;
    assert!(restores.is_empty(), "restores: {restores:?}");
}

#[tokio::test]
async fn connection_failure_retries_on_other_backend() {
    // backend 0 = dead (its port is released -> connection refused),
    // backend 1 = live mock. A connection-level failure must be retried
    // once on the live backend, so the client sees 200 instead of 500.
    let port = free_port();
    let dead_url = format!("http://127.0.0.1:{port}");
    let live = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("tempdir");
    let cfg = Config::new(
        vec![
            BackendConf {
                url: dead_url,
                n_slots: 1,
                slot_save_path: None,
                kv_cache: true,
                model_id: None,
                role: BackendRole::Both,
            },
            BackendConf {
                url: live.url(),
                n_slots: 1,
                slot_save_path: None,
                kv_cache: true,
                model_id: None,
                role: BackendRole::Both,
            },
        ],
        100,
        500,
        0.6,
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0,
    );
    let c0 =
        Arc::new(LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("c0"));
    let c1 =
        Arc::new(LlamaClient::new(&cfg.backends[1].url, cfg.request_timeout, None).expect("c1"));
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![
        Arc::clone(&c0) as Arc<dyn LlamaBackend>,
        Arc::clone(&c1) as Arc<dyn LlamaBackend>,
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
    let app = router(state);

    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hello" }]
    });
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(
        resp.status(),
        200,
        "the retry on the live backend must succeed"
    );
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    // exactly one chat reached a backend (the retry on the live one)
    assert_eq!(live.state.chat_bodies().await.len(), 1);
}

#[tokio::test]
async fn probe_recovers_cooled_down_backend() {
    // backend 0 = closed port, backend 1 = live mock. A failed request
    // trips backend 0's breaker (and transparently retries on backend 1);
    // probes report it as still down; once a server appears on its port,
    // one probe round recovers it and traffic returns to it.
    let port = free_port();
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().expect("addr");
    let dead_url = format!("http://{addr}");
    let live = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("tempdir");
    let cfg = Config::new(
        vec![
            BackendConf {
                url: dead_url,
                n_slots: 1,
                slot_save_path: None,
                kv_cache: true,
                model_id: None,
                role: BackendRole::Both,
            },
            BackendConf {
                url: live.url(),
                n_slots: 1,
                slot_save_path: None,
                kv_cache: true,
                model_id: None,
                role: BackendRole::Both,
            },
        ],
        100,
        500,
        0.6,
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0,
    );
    let c0 =
        Arc::new(LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("c0"));
    let c1 =
        Arc::new(LlamaClient::new(&cfg.backends[1].url, cfg.request_timeout, None).expect("c1"));
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![
        Arc::clone(&c0) as Arc<dyn LlamaBackend>,
        Arc::clone(&c1) as Arc<dyn LlamaBackend>,
    ];
    let sm = Arc::new(
        SlotManager::new(&cfg.backends, clients.clone())
            .with_backend_cooldown(Duration::from_secs(60)),
    );
    let (prefilter, result_store) = load_prefilter(&cfg);
    let state = AppState {
        config: Arc::new(cfg),
        clients,
        sm: Arc::clone(&sm),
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

    // same big prompt for all requests (one cache key; saves stamp slots)
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": words(600) }]
    });
    // req1: (0,0) dead -> breaker + transparent retry on (1,0) -> 200
    for i in 0..3 {
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        assert_eq!(resp.status(), 200, "request {i}");
        let _ = to_bytes(resp.into_body(), usize::MAX).await;
    }
    // only req1 saved on the live backend: req2/3 are warm self-restores
    // (slot (1,0) already running the key, no backend call) and their meta
    // file is still on disk, so SKIP_SAVE_ON_SELF_RESTORE skips their saves.
    assert_eq!(live.state.saves().await.len(), 1);

    // probe round 1: backend 0 is still down
    assert_eq!(sm.probe_down_backends().await, 0);

    // backend 0 comes back on the same port
    let recovered = MockLlama::start_on(BACKEND_MODEL, addr).await;
    assert_eq!(sm.probe_down_backends().await, 1, "probe must recover it");

    // req4: both slots are stamped now, so LRU picks the least recently
    // used one — (0,0), i.e. the just-recovered backend 0
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    assert_eq!(recovered.state.chat_bodies().await.len(), 1);
}

#[tokio::test]
async fn failing_backend_slots_do_not_pin_all_traffic() {
    // backend 0 = healthy mock, backend 1 = mock whose chats return HTTP 500.
    // A provider error does not trip the circuit breaker (the backend is
    // reachable), but the failed slot must be marked used so selection moves
    // on instead of pinning every request to the failing slot.
    let mock0 = MockLlama::start(BACKEND_MODEL).await;
    let mock1 = MockLlama::start(BACKEND_MODEL).await;
    mock1
        .state
        .chat_status
        .store(500, std::sync::atomic::Ordering::SeqCst);
    let td = tempfile::tempdir().expect("tempdir");
    let cfg = Config::new(
        vec![
            BackendConf {
                url: mock0.url(),
                n_slots: 2,
                slot_save_path: None,
                kv_cache: true,
                model_id: None,
                role: BackendRole::Both,
            },
            BackendConf {
                url: mock1.url(),
                n_slots: 2,
                slot_save_path: None,
                kv_cache: true,
                model_id: None,
                role: BackendRole::Both,
            },
        ],
        100,
        500,
        0.6,
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0,
    );
    let c0 =
        Arc::new(LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("c0"));
    let c1 =
        Arc::new(LlamaClient::new(&cfg.backends[1].url, cfg.request_timeout, None).expect("c1"));
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![
        Arc::clone(&c0) as Arc<dyn LlamaBackend>,
        Arc::clone(&c1) as Arc<dyn LlamaBackend>,
    ];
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

    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": words(600) }]
    });
    let mut statuses = Vec::new();
    for _ in 0..5 {
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        statuses.push(resp.status().as_u16());
        let _ = to_bytes(resp.into_body(), usize::MAX).await;
    }
    // req1 -> (0,0) 200 (the save stamps it)
    // req2 -> (0,1) 200 (a successful self-restore stamps (0,1) running the
    //        key; its save is skipped by the default SKIP_SAVE_ON_SELF_RESTORE)
    // req3 -> (1,0) free -> provider 500 -> slot marked used
    // req4 -> (1,1) free -> provider 500 -> slot marked used
    // req5 -> no free slots -> LRU -> (0,0) -> 200
    // (without mark_used, req5 would have re-picked the still-"free" (1,0))
    assert_eq!(statuses, vec![200, 200, 500, 500, 200]);
    // req2's save was skipped (a cold self-restore whose 200 verified the
    // file) and req5's warm self-restore (the slot already running the key,
    // meta still on disk) skips too — mock0 saved for req1 only.
    assert_eq!(mock0.state.saves().await.len(), 1);
    assert_eq!(mock1.state.saves().await.len(), 0);
}

#[tokio::test]
async fn prune_removes_oldest_meta_and_kv_files() {
    // mock emulates --slot-save-path: each successful save creates a KV file
    let kv = tempfile::tempdir().expect("kv dir");
    let mock = MockLlama::start_with_save_dir(BACKEND_MODEL, kv.path()).await;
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
    )
    .with_meta_max(2);
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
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
    let app = router(state);

    // three distinct "big" requests (each > 500 words, first block differs
    // so none of them restores a previous one)
    let mut keys = Vec::new();
    for i in 0..3 {
        let prefix = format!("prompt{i} {}", words(518));
        keys.push(expected_key(&prefix));
        let body = json!({
            "model": "m1",
            "stream": false,
            "messages": [{ "role": "user", "content": prefix }]
        });
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        assert_eq!(resp.status(), 200);
        // make the LRU order deterministic (write order)
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(mock.state.saves().await.len(), 3);

    // META_MAX=2: the oldest entry (request 0) is pruned, meta AND KV file
    assert!(
        !td.path().join(meta_name(&keys[0])).exists(),
        "oldest meta file should be pruned"
    );
    assert!(
        !kv.path().join(kv_name(&keys[0])).exists(),
        "oldest KV file should be pruned"
    );
    // the two newer entries survive in both places
    for key in &keys[1..] {
        assert!(td.path().join(meta_name(key)).exists());
        assert!(kv.path().join(kv_name(key)).exists());
    }
}

#[tokio::test]
async fn startup_scan_removes_corrupt_meta_keeps_orphan_kv_by_default() {
    // The startup meta scan (main.rs runs it before the listener binds)
    // removes corrupt .meta.json files; by default (STARTUP_CLEANUP_KV
    // unset) the orphan KV files are left in place.
    let kv = tempfile::tempdir().expect("kv dir");
    let td = tempfile::tempdir().expect("meta dir");
    let good = "g000000000000000000000000000000000000000000000000000000000000000";
    let corrupt = "c00000000000000000000000000000000000000000000000000000000000000";
    let other = "o000000000000000000000000000000000000000000000000000000000000000";
    lpcache::hashing::write_meta(td.path(), good, "p", &["b".into()], 100, BACKEND_MODEL).unwrap();
    std::fs::write(td.path().join(format!("{corrupt}.meta.json")), "not json").unwrap();
    std::fs::write(
        td.path().join(format!("{other}.meta.json")),
        r#"{"key": "oops"}"#,
    )
    .unwrap();
    for k in [good, corrupt, other] {
        std::fs::write(kv.path().join(format!("{BACKEND_MODEL}_{k}")), b"kv").unwrap();
    }
    std::fs::write(kv.path().join(good), b"kv").unwrap(); // legacy bare name
    let cfg = Config::new(
        vec![BackendConf {
            url: "http://127.0.0.1:1".to_string(),
            n_slots: 1,
            slot_save_path: Some(kv.path().to_string_lossy().into_owned()),
            kv_cache: true,
            model_id: None,
            role: BackendRole::Both,
        }],
        100,
        500,
        0.6,
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0,
    );
    let (meta_removed, kv_removed) = startup_meta_cleanup(&cfg);
    assert_eq!((meta_removed, kv_removed), (2, 0));
    // corrupt metas gone, the good one (and its KV files) intact
    assert!(!td.path().join(format!("{corrupt}.meta.json")).exists());
    assert!(!td.path().join(format!("{other}.meta.json")).exists());
    assert!(td.path().join(meta_name(good)).exists());
    // orphan KV files left in place (flag unset)
    assert!(
        kv.path()
            .join(format!("{BACKEND_MODEL}_{corrupt}"))
            .exists()
    );
    assert!(kv.path().join(format!("{BACKEND_MODEL}_{other}")).exists());
    assert!(kv.path().join(format!("{BACKEND_MODEL}_{good}")).exists());
    assert!(kv.path().join(good).exists());
}

#[tokio::test]
async fn startup_scan_with_cleanup_flag_removes_orphan_kv() {
    // With STARTUP_CLEANUP_KV=true the startup scan also removes the
    // orphan KV files of the corrupt metas (bare and model-prefixed
    // names), leaving the healthy entry's files intact.
    let kv = tempfile::tempdir().expect("kv dir");
    let td = tempfile::tempdir().expect("meta dir");
    let good = "g000000000000000000000000000000000000000000000000000000000000000";
    let corrupt = "c00000000000000000000000000000000000000000000000000000000000000";
    let other = "o000000000000000000000000000000000000000000000000000000000000000";
    lpcache::hashing::write_meta(td.path(), good, "p", &["b".into()], 100, BACKEND_MODEL).unwrap();
    std::fs::write(td.path().join(format!("{corrupt}.meta.json")), "not json").unwrap();
    std::fs::write(
        td.path().join(format!("{other}.meta.json")),
        r#"{"key": "oops"}"#,
    )
    .unwrap();
    for k in [good, corrupt, other] {
        std::fs::write(kv.path().join(format!("{BACKEND_MODEL}_{k}")), b"kv").unwrap();
    }
    std::fs::write(kv.path().join(corrupt), b"kv").unwrap(); // legacy bare name
    let cfg = Config::new(
        vec![BackendConf {
            url: "http://127.0.0.1:1".to_string(),
            n_slots: 1,
            slot_save_path: Some(kv.path().to_string_lossy().into_owned()),
            kv_cache: true,
            model_id: None,
            role: BackendRole::Both,
        }],
        100,
        500,
        0.6,
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0,
    )
    .with_startup_cleanup_kv(true);
    let (meta_removed, kv_removed) = startup_meta_cleanup(&cfg);
    assert_eq!((meta_removed, kv_removed), (2, 3));
    // corrupt metas and their orphan KV files (prefixed + legacy bare) gone
    assert!(!td.path().join(format!("{corrupt}.meta.json")).exists());
    assert!(!td.path().join(format!("{other}.meta.json")).exists());
    assert!(
        !kv.path()
            .join(format!("{BACKEND_MODEL}_{corrupt}"))
            .exists()
    );
    assert!(!kv.path().join(corrupt).exists());
    assert!(!kv.path().join(format!("{BACKEND_MODEL}_{other}")).exists());
    // healthy entry untouched
    assert!(td.path().join(meta_name(good)).exists());
    assert!(kv.path().join(format!("{BACKEND_MODEL}_{good}")).exists());
}

#[tokio::test]
async fn kv_cache_disabled_backend_never_saves_or_restores() {
    // A backend with kv_cache=false must never be asked to save or restore
    // the KV cache, and no meta file is written for requests it serves.
    let kv = tempfile::tempdir().expect("kv dir");
    let mock = MockLlama::start_with_save_dir(BACKEND_MODEL, kv.path()).await;
    let td = tempfile::tempdir().expect("meta dir");
    let cfg = Config::new(
        vec![BackendConf {
            url: mock.url(),
            n_slots: 2,
            slot_save_path: Some(kv.path().to_string_lossy().into_owned()),
            kv_cache: false,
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
    let app = router(state);

    let prefix = format!("promptA {}", words(518));
    let key = expected_key(&prefix);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": prefix }]
    });

    // a "big" request: served fine, but nothing is saved or written
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    assert!(
        mock.state.saves().await.is_empty(),
        "no KV save on a kv_cache=false backend"
    );
    assert!(
        !td.path().join(meta_name(&key)).exists(),
        "no meta file written for a kv_cache=false backend"
    );

    // identical request again: no restore is attempted either
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    assert!(
        mock.state.restores().await.is_empty(),
        "no restore on a kv_cache=false backend"
    );
    assert!(mock.state.saves().await.is_empty());
}

#[tokio::test]
async fn kv_cache_disabled_backend_skips_stream_save() {
    // The streaming reader's cleanup must honor the per-backend `kv_cache`
    // flag exactly like the non-streaming save sites: no save call, no meta
    // file, no restore — even though the streaming path historically saved
    // unconditionally (regression: the gate was first added only to the
    // JSON save sites).
    let kv = tempfile::tempdir().expect("kv dir");
    let mock = MockLlama::start_with_save_dir(BACKEND_MODEL, kv.path()).await;
    let td = tempfile::tempdir().expect("meta dir");
    let cfg = Config::new(
        vec![BackendConf {
            url: mock.url(),
            n_slots: 2,
            slot_save_path: Some(kv.path().to_string_lossy().into_owned()),
            kv_cache: false,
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
    let app = router(state);

    let prefix = format!("promptA {}", words(518));
    let key = expected_key(&prefix);
    let body = json!({
        "model": "m1",
        "stream": true,
        "messages": [{ "role": "user", "content": prefix }]
    });

    // Stream a "big" request through the kv-disabled backend.
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let ctype = resp
        .headers()
        .get("content-type")
        .expect("content-type")
        .to_str()
        .expect("str")
        .to_string();
    assert!(
        ctype.starts_with("text/event-stream"),
        "content-type: {ctype}"
    );
    let bytes = to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("stream body");
    let text = String::from_utf8_lossy(&bytes).to_string();
    assert!(text.contains("[DONE]"), "body: {text}");

    // The reader task ran its cleanup before ending the body: it must not
    // have saved or written a meta file.
    assert!(
        mock.state.saves().await.is_empty(),
        "no KV save on a kv_cache=false backend (stream)"
    );
    assert!(
        !td.path().join(meta_name(&key)).exists(),
        "no meta file written for a kv_cache=false backend (stream)"
    );

    // And a repeat must not attempt a restore either.
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    assert!(
        mock.state.restores().await.is_empty(),
        "no restore on a kv_cache=false backend (stream)"
    );
    assert!(mock.state.saves().await.is_empty());
}

#[tokio::test]
async fn kv_restore_prefers_kv_enabled_backend() {
    // backend 0: kv_cache=true, backend 1: kv_cache=false. KV saves and
    // restores must only ever hit backend 0.
    let kv0 = tempfile::tempdir().expect("kv dir 0");
    let kv1 = tempfile::tempdir().expect("kv dir 1");
    let mock0 = MockLlama::start_with_save_dir(BACKEND_MODEL, kv0.path()).await;
    let mock1 = MockLlama::start_with_save_dir(BACKEND_MODEL, kv1.path()).await;
    let td = tempfile::tempdir().expect("meta dir");
    let cfg = Config::new(
        vec![
            BackendConf {
                // two slots: request 2's restore lands on the fresh (0,1)
                // (the single free slot of a kv-enabled backend) instead of
                // (0,0), which already runs the key after request 1's save
                url: mock0.url(),
                n_slots: 2,
                slot_save_path: Some(kv0.path().to_string_lossy().into_owned()),
                kv_cache: true,
                model_id: None,
                role: BackendRole::Both,
            },
            BackendConf {
                url: mock1.url(),
                n_slots: 1,
                slot_save_path: Some(kv1.path().to_string_lossy().into_owned()),
                kv_cache: false,
                model_id: None,
                role: BackendRole::Both,
            },
        ],
        100, // words per block
        500, // big threshold words
        0.6, // LCP threshold
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0,
    );
    let c0 = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let c1 = Arc::new(
        LlamaClient::new(&cfg.backends[1].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![
        Arc::clone(&c0) as Arc<dyn LlamaBackend>,
        Arc::clone(&c1) as Arc<dyn LlamaBackend>,
    ];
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

    let prefix = format!("promptA {}", words(518));
    let key = expected_key(&prefix);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": prefix }]
    });

    // request 1: free-slot pick lands on backend 0 (insertion order); the
    // KV save + meta write happen there, never on backend 1
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    assert_eq!(mock0.state.saves().await.len(), 1);
    assert!(mock1.state.saves().await.is_empty());
    assert!(td.path().join(meta_name(&key)).exists());

    // request 2 (same key): the restore lookup finds the candidate and the
    // restore must be issued on the kv-enabled backend only
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    assert_eq!(mock0.state.restores().await.len(), 1);
    assert!(
        mock1.state.restores().await.is_empty(),
        "restore never targets a kv_cache=false backend"
    );
    assert!(mock1.state.saves().await.is_empty());
    assert!(
        !kv1.path().join(kv_name(&key)).exists(),
        "no KV file on the disabled backend"
    );
}

#[tokio::test]
async fn restore_works_after_prune_and_pruned_key_falls_back() {
    // META_MAX=2: after three distinct saves the oldest entry (A) is
    // pruned (meta AND KV file). Then verify that:
    //   (a) a request matching a *surviving* entry (B) is still restored
    //       (restore keeps working after a prune operation), and
    //   (b) a request matching the *pruned* entry (A) is not restored
    //       (its meta is gone -> full prefill) but is re-saved afterwards.
    let kv = tempfile::tempdir().expect("kv dir");
    let mock = MockLlama::start_with_save_dir(BACKEND_MODEL, kv.path()).await;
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
    )
    .with_meta_max(2);
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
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
    let app = router(state);

    // three distinct "big" requests (first blocks differ -> no restores);
    // after the 3rd save META_MAX=2 prunes the oldest entry (A)
    let pa = format!("promptA {}", words(518));
    let pb = format!("promptB {}", words(518));
    let pc = format!("promptC {}", words(518));
    for p in [&pa, &pb, &pc] {
        let body = json!({
            "model": "m1",
            "stream": false,
            "messages": [{ "role": "user", "content": p }]
        });
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        assert_eq!(resp.status(), 200);
        let _ = to_bytes(resp.into_body(), usize::MAX).await;
        // keep the LRU order deterministic (same pattern as
        // prune_removes_oldest_meta_and_kv_files)
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let key_a = expected_key(&pa);
    let key_b = expected_key(&pb);
    assert!(
        !td.path().join(meta_name(&key_a)).exists(),
        "A must be pruned after the 3rd save"
    );
    assert!(td.path().join(meta_name(&key_b)).exists());
    assert!(!kv.path().join(kv_name(&key_a)).exists());
    assert!(kv.path().join(kv_name(&key_b)).exists());

    // (a) the surviving entry B is still matched after the prune: B + a
    // short tail -> LCP ratio 5/6 >= 0.6 -> restore candidate key_b. The
    // LRU pick lands on the slot that already runs key_b (B's own save),
    // so the restore is skipped — no backend restore call is made.
    let pb_tail = format!("{pb} tail x y z");
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": pb_tail }]
    });
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    let calls = mock.state.calls.lock().await;
    assert!(
        calls.restores.is_empty(),
        "restore skipped: slot already runs key_b"
    );
    drop(calls);
    // the post-save prune kept the bound at META_MAX
    let n_meta = std::fs::read_dir(td.path())
        .expect("read meta dir")
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().ends_with(".meta.json"))
        .count();
    assert!(n_meta <= 2, "meta bound exceeded: {n_meta}");

    // (a2) the exact prompt B again: candidate key_b at ratio 1.0 (the
    // highest, so uniquely best). The LRU pick is the *other* slot (still
    // running C's key), so the restore is actually issued there — restore
    // keeps working after the prune.
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": pb }]
    });
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    let calls = mock.state.calls.lock().await;
    assert_eq!(calls.restores, vec![(0usize, kv_name(&key_b))]);
    drop(calls);

    // (b) the pruned entry A: no meta -> no restore candidate -> full
    // prefill; the response is still 200 and A is re-saved (meta + KV
    // come back, and the prune keeps the bound at META_MAX)
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": pa }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    let calls = mock.state.calls.lock().await;
    // no new restore happened for the pruned key A
    assert_eq!(calls.restores, vec![(0usize, kv_name(&key_b))]);
    drop(calls);
    assert!(
        td.path().join(meta_name(&key_a)).exists(),
        "A must be re-saved after the fallback prefill"
    );
    assert!(kv.path().join(kv_name(&key_a)).exists());
    let n_meta = std::fs::read_dir(td.path())
        .expect("read meta dir")
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().ends_with(".meta.json"))
        .count();
    assert_eq!(n_meta, 2, "bound must hold after the re-save");
}

#[tokio::test]
async fn key_affinity_avoids_redundant_restore() {
    // A, B, A traffic on 3 slots. Under the default `lru` policy the
    // repeat of A is picked on the free slot 2 (running nothing) and
    // issues a redundant restore call; under `key_affinity` it is picked
    // on the idle slot that already runs A's key, so the restore becomes
    // a zero-wire-call skip.
    async fn build(
        policy: lpcache::config::RoutingPolicy,
    ) -> (AppState, MockLlama, tempfile::TempDir, tempfile::TempDir) {
        let kv = tempfile::tempdir().expect("kv dir");
        let mock = MockLlama::start_with_save_dir(BACKEND_MODEL, kv.path()).await;
        let td = tempfile::tempdir().expect("meta dir");
        let cfg = Config::new(
            vec![BackendConf {
                url: mock.url(),
                n_slots: 3,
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
        )
        .with_slot_routing_policy(policy);
        let client = Arc::new(
            LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
        );
        let clients: Vec<Arc<dyn LlamaBackend>> =
            vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
        let sm =
            Arc::new(SlotManager::new(&cfg.backends, clients.clone()).with_routing_policy(policy));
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
        (state, mock, kv, td)
    }

    async fn chat(app: &axum::Router, prompt: &str) {
        let body = json!({
            "model": "m1",
            "stream": false,
            "messages": [{ "role": "user", "content": prompt }]
        });
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        assert_eq!(resp.status(), 200);
        let _ = to_bytes(resp.into_body(), usize::MAX).await;
    }

    let pa = format!("promptA {}", words(518));
    let pb = format!("promptB {}", words(518));

    // under `lru`: the repeat of A lands on free slot 2 -> one restore
    let (state, mock, kv, td) = build(lpcache::config::RoutingPolicy::Lru).await;
    let app = router(state);
    chat(&app, &pa).await; // saved on slot 0
    chat(&app, &pb).await; // saved on slot 1 (first free slot)
    chat(&app, &pa).await; // picked on free slot 2 -> redundant restore
    let calls = mock.state.calls.lock().await;
    assert_eq!(
        calls.restores.len(),
        1,
        "lru: the repeat of A needs a restore wire call"
    );
    drop(calls);
    drop((kv, td));

    // `key_affinity`: the repeat of A lands on the idle slot running A
    // -> the restore is skipped, no wire call at all
    let (state, mock, kv, td) = build(lpcache::config::RoutingPolicy::KeyAffinity).await;
    let app = router(state);
    chat(&app, &pa).await;
    chat(&app, &pb).await;
    chat(&app, &pa).await;
    let calls = mock.state.calls.lock().await;
    assert!(
        calls.restores.is_empty(),
        "key_affinity: the repeat of A must not issue a restore"
    );
    drop(calls);
    drop((kv, td));
}

#[tokio::test]
async fn restore_touches_lru_timestamp_so_prune_keeps_hot_entry() {
    // META_MAX=2: saves A, B, C prune A. Then B+tail matches B and saves the
    // new key B'. The LRU pick is the slot that already runs B (B's own
    // save), so the restore is skipped — but the acquire still counts as
    // restored and must bump B's LRU meta timestamp (README: pruning is by
    // last save/restore time), so B's own post-save prune evicts C — the
    // true oldest — and NOT the just-restored B. (Without the touch, B —
    // the oldest by last *save* — would be evicted by the very request that
    // just used it.)
    let kv = tempfile::tempdir().expect("kv dir");
    let mock = MockLlama::start_with_save_dir(BACKEND_MODEL, kv.path()).await;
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
    )
    .with_meta_max(2);
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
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
    let app = router(state);

    // three distinct "big" requests; after the 3rd save A is pruned
    let pa = format!("promptA {}", words(518));
    let pb = format!("promptB {}", words(518));
    let pc = format!("promptC {}", words(518));
    for p in [&pa, &pb, &pc] {
        let body = json!({
            "model": "m1",
            "stream": false,
            "messages": [{ "role": "user", "content": p }]
        });
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        assert_eq!(resp.status(), 200);
        let _ = to_bytes(resp.into_body(), usize::MAX).await;
        // keep the LRU order deterministic (same pattern as
        // prune_removes_oldest_meta_and_kv_files)
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let key_a = expected_key(&pa);
    let key_b = expected_key(&pb);
    let key_c = expected_key(&pc);
    assert!(!td.path().join(meta_name(&key_a)).exists());

    // B + a short tail -> candidate key_b; the LRU pick is the slot that
    // already runs key_b (B's own save) -> the restore is skipped (no
    // backend restore call), and B' is saved
    let pb_tail = format!("{pb} tail x y z");
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": pb_tail }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    assert!(
        mock.state.calls.lock().await.restores.is_empty(),
        "restore skipped: the picked slot already runs key_b"
    );

    // the restore bumped B's timestamp -> the post-save prune evicts C
    // (the true oldest) and the just-restored B survives
    assert!(
        td.path().join(meta_name(&key_b)).exists(),
        "a just-restored entry must survive its own post-save prune"
    );
    assert!(
        !td.path().join(meta_name(&key_c)).exists(),
        "the true oldest entry (C) must be pruned instead"
    );
    let n_meta = std::fs::read_dir(td.path())
        .expect("read meta dir")
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().ends_with(".meta.json"))
        .count();
    assert_eq!(n_meta, 2, "bound must hold");
}

// ---------------------------------------------------------------------------
// Concurrent-request coalescing (COALESCE_REQUESTS)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn coalesce_concurrent_identical_requests_single_backend_call() {
    let (state, mock, _td) = make_state_coalesce(2).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "coalesce please" }]
    });
    // slow the backend so all 5 requests overlap in time
    mock.state.set_chat_body_delay(Duration::from_millis(400));
    let mut futs = Vec::new();
    for _ in 0..5 {
        let app = app.clone();
        let body = body.clone();
        futs.push(tokio::spawn(async move {
            app.oneshot(post_json(&body)).await.expect("resp")
        }));
    }
    let mut bodies = Vec::new();
    for f in futs {
        let r = f.await.expect("join");
        assert_eq!(r.status().as_u16(), 200);
        bodies.push(to_bytes(r.into_body(), usize::MAX).await.expect("body"));
    }
    // the whole group is ONE backend call
    assert_eq!(mock.state.calls.lock().await.chat_bodies.len(), 1);
    // every follower got the exact result the leader got
    for b in &bodies[1..] {
        assert_eq!(&bodies[0], b);
    }
    let v: Value = serde_json::from_slice(&bodies[0]).expect("json");
    assert_eq!(v["choices"][0]["message"]["content"], "mock reply");
    assert_eq!(v["model"], "m1");
}

#[tokio::test]
async fn coalesce_different_generation_params_still_merge() {
    let (state, mock, _td) = make_state_coalesce(2).await;
    let app = router(state);
    let body1 = json!({
        "model": "m1",
        "stream": false,
        "temperature": 0.1,
        "messages": [{ "role": "user", "content": "coalesce please" }]
    });
    let body2 = json!({
        "model": "m1",
        "stream": false,
        "temperature": 0.9,
        "max_tokens": 7,
        "messages": [{ "role": "user", "content": "coalesce please" }]
    });
    mock.state.set_chat_body_delay(Duration::from_millis(400));
    let (r1, r2) = tokio::join!(
        app.clone().oneshot(post_json(&body1)),
        app.clone().oneshot(post_json(&body2))
    );
    let r1 = r1.expect("resp");
    let r2 = r2.expect("resp");
    assert_eq!(r1.status().as_u16(), 200);
    assert_eq!(r2.status().as_u16(), 200);
    // grouping is cache-key based: different params do NOT break the group
    assert_eq!(mock.state.calls.lock().await.chat_bodies.len(), 1);
    // both callers get the leader's result
    let v1: Value =
        serde_json::from_slice(&to_bytes(r1.into_body(), usize::MAX).await.expect("b")).expect("j");
    let v2: Value =
        serde_json::from_slice(&to_bytes(r2.into_body(), usize::MAX).await.expect("b")).expect("j");
    assert_eq!(v1["choices"][0]["message"]["content"], "mock reply");
    assert_eq!(v2["choices"][0]["message"]["content"], "mock reply");
    assert_eq!(v1["model"], "m1");
    assert_eq!(v2["model"], "m1");
}

#[tokio::test]
async fn coalesce_mixed_stream_and_json_share_one_backend_call() {
    let (state, mock, _td) = make_state_coalesce(2).await;
    let app = router(state);
    let stream_body = json!({
        "model": "m1",
        "stream": true,
        "messages": [{ "role": "user", "content": "mixed group" }]
    });
    let json_body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "mixed group" }]
    });
    // stretch the mock stream so both requests overlap in time
    mock.state.set_stream_chunk_delay(Duration::from_millis(30));
    mock.state.set_chat_body_delay(Duration::from_millis(200));
    let (r_stream, r_json) = tokio::join!(
        app.clone().oneshot(post_json(&stream_body)),
        app.clone().oneshot(post_json(&json_body))
    );
    let r_stream = r_stream.expect("resp");
    let r_json = r_json.expect("resp");
    assert_eq!(r_stream.status().as_u16(), 200);
    assert_eq!(r_json.status().as_u16(), 200);
    // one backend call for the whole (mixed) group
    assert_eq!(mock.state.calls.lock().await.chat_bodies.len(), 1);
    // the JSON caller gets a completion with the shared content
    let v: Value =
        serde_json::from_slice(&to_bytes(r_json.into_body(), usize::MAX).await.expect("b"))
            .expect("j");
    let content = v["choices"][0]["message"]["content"]
        .as_str()
        .expect("content");
    assert!(!content.is_empty(), "empty shared content");
    assert_eq!(v["model"], "m1");
    // the stream caller gets a full SSE ending with [DONE]
    let s = String::from_utf8(
        to_bytes(r_stream.into_body(), usize::MAX)
            .await
            .expect("b")
            .to_vec(),
    )
    .expect("utf8");
    assert!(s.contains("data:"), "stream: {s}");
    assert!(s.ends_with("data: [DONE]\n\n"), "stream: {s}");
}

#[tokio::test]
async fn coalesce_stream_groups_share_one_backend_stream() {
    let (state, mock, _td) = make_state_coalesce(2).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": true,
        "messages": [{ "role": "user", "content": "stream coalesce" }]
    });
    // stretch the mock stream so all requests overlap in time
    mock.state.set_stream_chunk_delay(Duration::from_millis(30));
    let mut futs = Vec::new();
    for _ in 0..3 {
        let app = app.clone();
        let body = body.clone();
        futs.push(tokio::spawn(async move {
            app.oneshot(post_json(&body)).await.expect("resp")
        }));
    }
    let mut streams = Vec::new();
    for f in futs {
        let r = f.await.expect("join");
        assert_eq!(r.status().as_u16(), 200);
        streams.push(to_bytes(r.into_body(), usize::MAX).await.expect("body"));
    }
    // one backend stream for the whole group
    assert_eq!(mock.state.calls.lock().await.chat_bodies.len(), 1);
    // every follower received the same full stream, ending with [DONE]
    for s in &streams[1..] {
        assert_eq!(&streams[0], s);
    }
    let s = String::from_utf8(streams[0].to_vec()).expect("utf8");
    assert!(s.contains("Hello"), "stream: {s}");
    assert!(s.ends_with("data: [DONE]\n\n"), "stream: {s}");
}

#[tokio::test]
async fn coalesce_flag_off_preserves_per_request_backend_calls() {
    let (state, mock, _td) = make_state(2, None).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "no coalesce" }]
    });
    mock.state.set_chat_body_delay(Duration::from_millis(300));
    let mut futs = Vec::new();
    for _ in 0..5 {
        let app = app.clone();
        let body = body.clone();
        futs.push(tokio::spawn(async move {
            app.oneshot(post_json(&body)).await.expect("resp")
        }));
    }
    for f in futs {
        assert_eq!(f.await.expect("join").status().as_u16(), 200);
    }
    // coalescing disabled -> one backend call per request
    assert_eq!(mock.state.calls.lock().await.chat_bodies.len(), 5);
}

#[tokio::test]
async fn coalesce_new_group_after_completion() {
    let (state, mock, _td) = make_state_coalesce(2).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "sequential" }]
    });
    // first request: leader of group 1
    let r1 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r1.status().as_u16(), 200);
    // second request (after group 1 finished): a new group, a new call
    let r2 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r2.status().as_u16(), 200);
    assert_eq!(mock.state.calls.lock().await.chat_bodies.len(), 2);
}

#[tokio::test]
async fn stream_queue_size_one_delivers_full_stream() {
    // STREAM_QUEUE_SIZE=1: the per-request channel the background reader
    // pumps SSE bytes through holds a single item, so every send after the
    // first waits for the consumer (backpressure). The stream must still be
    // delivered fully, byte-for-byte, and the reader cleanup (save + meta)
    // must still run.
    let (state, mock, td) = make_state_stream_queue(2, 1).await;
    let app = router(state);
    // stretch the mock stream so the reader keeps the (capacity-1) channel
    // full while the consumer reads
    mock.state.set_stream_chunk_delay(Duration::from_millis(30));
    mock.state.reset_chunks_produced();
    let body = json!({
        "model": "m1",
        "stream": true,
        "messages": [{ "role": "user", "content": "queue size one" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status().as_u16(), 200);
    let text = String::from_utf8(
        to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("stream body")
            .to_vec(),
    )
    .expect("utf8");
    assert!(text.contains("Hello"), "stream: {text}");
    assert!(text.contains("world"), "stream: {text}");
    assert!(text.ends_with("data: [DONE]\n\n"), "stream: {text}");
    // all four mock chunks were generated exactly once
    assert_eq!(mock.state.chunks_produced(), 4);
    // the reader task ran its cleanup despite the backpressure
    let key = expected_key("queue size one");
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
    assert_eq!(mock.state.saves().await, vec![(0usize, kv_name(&key))]);
    assert!(td.path().join(meta_name(&key)).exists());
}

#[tokio::test]
async fn coalesce_stream_queue_size_one_follower_receives_full_stream() {
    // The stream-follower path also bridges the leader's bytes through a
    // channel of STREAM_QUEUE_SIZE capacity. With 1 and a stretched leader
    // stream, every follower send is backpressured, yet each follower must
    // still receive the identical full SSE stream and the backend must be
    // called once for the whole group.
    let (state, mock, _td) = make_state_coalesce_stream_queue(2, 1).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": true,
        "messages": [{ "role": "user", "content": "stream queue coalesce" }]
    });
    // stretch the mock stream so all requests overlap in time
    mock.state.set_stream_chunk_delay(Duration::from_millis(30));
    let mut futs = Vec::new();
    for _ in 0..3 {
        let app = app.clone();
        let body = body.clone();
        futs.push(tokio::spawn(async move {
            app.oneshot(post_json(&body)).await.expect("resp")
        }));
    }
    let mut streams = Vec::new();
    for f in futs {
        let r = f.await.expect("join");
        assert_eq!(r.status().as_u16(), 200);
        streams.push(to_bytes(r.into_body(), usize::MAX).await.expect("body"));
    }
    // one backend stream for the whole group
    assert_eq!(mock.state.calls.lock().await.chat_bodies.len(), 1);
    // every follower received the same full stream, ending with [DONE]
    for s in &streams[1..] {
        assert_eq!(&streams[0], s);
    }
    let s = String::from_utf8(streams[0].to_vec()).expect("utf8");
    assert!(s.contains("Hello"), "stream: {s}");
    assert!(s.ends_with("data: [DONE]\n\n"), "stream: {s}");
}
// ---------------------------------------------------------------------------
// Prefilter adapter (accept/reject before any slot/backend work)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn prefilter_rejects_keyword_request_before_backend() {
    let (state, mock, td) = make_state_prefilter(2, &["forbidden"]).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "this is forbidden content" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 400);
    let v = read_body(resp).await;
    assert!(
        v["error"].as_str().unwrap_or("").contains("forbidden"),
        "body: {v}"
    );

    // The request never reached the backend: no chat, no save, no
    // restore, no meta files.
    let calls = mock.state.calls.lock().await;
    assert!(calls.chat_bodies.is_empty());
    assert!(calls.saves.is_empty());
    assert!(calls.restores.is_empty());
    assert_eq!(std::fs::read_dir(td.path()).expect("read dir").count(), 0);
}

#[tokio::test]
async fn prefilter_accepts_clean_request() {
    let (state, mock, _td) = make_state_prefilter(2, &["forbidden"]).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hello world" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v["choices"][0]["message"]["content"], "mock reply");
    assert_eq!(mock.state.chat_bodies().await.len(), 1);
}

#[tokio::test]
async fn prefilter_is_case_insensitive_by_default() {
    let (state, mock, _td) = make_state_prefilter(2, &["ForBIDDEN"]).await;
    let app = router(state);
    let body = json!({
        "messages": [{ "role": "user", "content": "say FORBIDDEN please" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 400);
    let calls = mock.state.calls.lock().await;
    assert!(calls.chat_bodies.is_empty());
}

#[tokio::test]
async fn prefilter_inspects_content_part_arrays() {
    let (state, mock, _td) = make_state_prefilter(2, &["forbidden"]).await;
    let app = router(state);
    let body = json!({
        "messages": [{
            "role": "user",
            "content": [
                { "type": "text", "text": "part one" },
                { "type": "image_url", "image_url": "http://x" },
                { "type": "text", "text": "part two FORBIDDEN" }
            ]
        }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 400);
    let calls = mock.state.calls.lock().await;
    assert!(calls.chat_bodies.is_empty());
}

#[tokio::test]
async fn prefilter_rejects_stream_request_with_json_error() {
    let (state, mock, _td) = make_state_prefilter(2, &["forbidden"]).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": true,
        "messages": [{ "role": "user", "content": "forbidden" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 400);
    // JSON error, not an SSE stream.
    let ctype = resp
        .headers()
        .get("content-type")
        .expect("content-type")
        .to_str()
        .expect("str")
        .to_string();
    assert!(
        ctype.starts_with("application/json"),
        "content-type: {ctype}"
    );
    let v = read_body(resp).await;
    assert!(v["error"].as_str().unwrap_or("").contains("forbidden"));
    let calls = mock.state.calls.lock().await;
    assert!(calls.chat_bodies.is_empty());
}

#[tokio::test]
async fn prefilter_rejects_big_request_without_save_or_meta() {
    let (state, mock, td) = make_state_prefilter(2, &["forbidden"]).await;
    let app = router(state);
    // > 500 words -> would be "big" (cache_prompt, save, meta) if accepted.
    let content = format!("{} forbidden {}", words(300), words(300));
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": content }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 400);
    let calls = mock.state.calls.lock().await;
    assert!(calls.chat_bodies.is_empty());
    assert!(calls.saves.is_empty());
    assert!(calls.restores.is_empty());
    assert_eq!(std::fs::read_dir(td.path()).expect("read dir").count(), 0);
}

#[tokio::test]
async fn prefilter_rejects_before_coalescing() {
    // Coalescing enabled + keyword prefilter: two concurrent same-key
    // requests are both rejected at the prefilter — no group forms (a
    // rejected request never leads or joins one) and the backend is
    // never called.
    let (state, mock, _td) = make_state_prefilter_coalesce(&["forbidden"]).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "forbidden thing" }]
    });
    let (r1, r2) = tokio::join!(
        app.clone().oneshot(post_json(&body)),
        app.clone().oneshot(post_json(&body)),
    );
    assert_eq!(r1.expect("resp").status(), 400);
    assert_eq!(r2.expect("resp").status(), 400);
    let calls = mock.state.calls.lock().await;
    assert!(calls.chat_bodies.is_empty());
}

/// A custom prefilter adapter: rejects prompts longer than `max_words`.
/// Proves the `Prefilter` trait is a working extension point beyond the
/// built-in keyword filter.
struct LongPromptFilter {
    max_words: usize,
}

#[async_trait::async_trait]
impl lpcache::plugins::Prefilter for LongPromptFilter {
    fn name(&self) -> &str {
        "long_prompt"
    }

    async fn check(
        &self,
        req: &lpcache::plugins::PrefilterRequest,
    ) -> lpcache::plugins::PrefilterDecision {
        if req.n_words > self.max_words {
            lpcache::plugins::PrefilterDecision::Reject {
                status: 413,
                message: format!(
                    "prompt too long: {} words (max {})",
                    req.n_words, self.max_words
                ),
            }
        } else {
            lpcache::plugins::PrefilterDecision::Accept
        }
    }
}

#[tokio::test]
async fn custom_prefilter_adapter_accepts_and_rejects() {
    let (mut state, mock, _td) = make_state(2, None).await;
    state.prefilter = Some(Arc::new(LongPromptFilter { max_words: 5 }));
    let app = router(state);

    // short prompt -> accepted, reaches the backend
    let short = json!({
        "model": "m1",
        "messages": [{ "role": "user", "content": "hi there" }]
    });
    let resp = app.clone().oneshot(post_json(&short)).await.expect("resp");
    assert_eq!(resp.status(), 200);

    // long prompt -> rejected with the adapter's own status/message
    let long = json!({
        "model": "m1",
        "messages": [{ "role": "user", "content": words(50) }]
    });
    let resp = app.clone().oneshot(post_json(&long)).await.expect("resp");
    assert_eq!(resp.status(), 413);
    let v = read_body(resp).await;
    assert!(v["error"].as_str().unwrap_or("").contains("too long"));

    // only the accepted (short) request reached the backend
    assert_eq!(mock.state.chat_bodies().await.len(), 1);
}

/// State with the result-cache prefilter enabled: fresh non-streaming
/// backend results are stored under the request's cache key in a temp
/// dir (returned as the 4th element) and served to the next same-key
/// request before any slot/backend work. `ttl_secs` = 0: never expire.
async fn make_state_result_cache(
    ttl_secs: f64,
) -> (AppState, MockLlama, tempfile::TempDir, tempfile::TempDir) {
    let mock = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("meta dir");
    let td_rc = tempfile::tempdir().expect("result cache dir");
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
    .with_prefilter_result_cache_dir(Some(td_rc.path().to_path_buf()))
    .with_prefilter_result_cache_ttl_secs(ttl_secs);
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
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
    (state, mock, td, td_rc)
}

#[tokio::test]
async fn result_cache_serves_cached_result_without_backend() {
    let (state, mock, td, td_rc) = make_state_result_cache(300.0).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hello result cache" }]
    });
    // First request: reaches the backend and stores the result in the
    // cache-result path.
    let r1 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r1.status(), 200);
    let v1 = read_body(r1).await;
    assert_eq!(mock.state.chat_bodies().await.len(), 1);
    let entries: Vec<_> = std::fs::read_dir(td_rc.path())
        .expect("read cache dir")
        .filter_map(|e| e.ok())
        .collect();
    assert_eq!(entries.len(), 1);
    assert!(entries[0].file_name().to_string_lossy().ends_with(".json"));
    // Second same-key request: served from the cache — no backend call,
    // no slot work (no save/restore), no meta file.
    let r2 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r2.status(), 200);
    let v2 = read_body(r2).await;
    assert_eq!(v1, v2);
    assert_eq!(mock.state.chat_bodies().await.len(), 1);
    assert!(mock.state.saves().await.is_empty());
    assert!(mock.state.restores().await.is_empty());
    assert_eq!(
        std::fs::read_dir(td.path()).expect("read meta dir").count(),
        0
    );
    // A different key is a cache miss: reaches the backend.
    let other = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "a different prompt" }]
    });
    let r3 = app.clone().oneshot(post_json(&other)).await.expect("resp");
    assert_eq!(r3.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 2);
}

#[tokio::test]
async fn result_cache_expires_after_ttl() {
    let (state, mock, _td, td_rc) = make_state_result_cache(0.2).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "expiring prompt" }]
    });
    let r1 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r1.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 1);
    // Entry is fresh: served from the cache.
    let r2 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r2.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 1);
    // After the TTL: the entry is expired (and lazily removed) — backend
    // again, and the fresh result overwrites the expired entry.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let r3 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r3.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 2);
    let n_files = std::fs::read_dir(td_rc.path())
        .expect("read cache dir")
        .filter_map(|e| e.ok())
        .count();
    assert_eq!(n_files, 1);
}

#[tokio::test]
async fn result_cache_stream_requests_bypass_cache() {
    let (state, mock, _td, _td_rc) = make_state_result_cache(300.0).await;
    let app = router(state);
    let non_stream = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "stream bypass" }]
    });
    let r1 = app
        .clone()
        .oneshot(post_json(&non_stream))
        .await
        .expect("resp");
    assert_eq!(r1.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 1);
    // Same key, stream=true: never served from the cache (a cached JSON
    // answer would not match the SSE contract) — the backend streams.
    let stream = json!({
        "model": "m1",
        "stream": true,
        "messages": [{ "role": "user", "content": "stream bypass" }]
    });
    let r2 = app.clone().oneshot(post_json(&stream)).await.expect("resp");
    assert_eq!(r2.status(), 200);
    let ctype = r2
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .expect("content-type")
        .to_str()
        .unwrap();
    assert_eq!(ctype, "text/event-stream");
    assert_eq!(mock.state.chat_bodies().await.len(), 2);
}

/// Like [`make_state_result_cache`], but the `result_cache` plugin is loaded
/// from a `PLUGINS` spec with `cache_streaming: true`, so completed
/// streaming results are aggregated to a non-streaming completion and
/// cached, and cached entries are served to streaming clients (as SSE).
async fn make_state_result_cache_streaming(
    ttl_secs: f64,
) -> (AppState, MockLlama, tempfile::TempDir, tempfile::TempDir) {
    let mock = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("meta dir");
    let td_rc = tempfile::tempdir().expect("result cache dir");
    let plugins = json!([{
        "name": "result_cache",
        "params": {
            "dir": td_rc.path().to_string_lossy(),
            "ttl_secs": ttl_secs,
            "cache_streaming": true,
        },
    }]);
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
    .with_plugins(Some(plugins.to_string()));
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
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
    (state, mock, td, td_rc)
}

#[tokio::test]
async fn result_cache_caches_streaming_result_and_serves_streaming_client() {
    let (state, mock, _td, td_rc) = make_state_result_cache_streaming(300.0).await;
    let app = router(state);
    let msgs = json!([{ "role": "user", "content": "stream cache" }]);
    let stream = json!({ "model": "m1", "stream": true, "messages": msgs });
    // 1) A streaming request reaches the backend and streams; when the
    //    stream completes, it is aggregated into a non-streaming completion
    //    and stored under the key.
    let r1 = app.clone().oneshot(post_json(&stream)).await.expect("resp");
    assert_eq!(r1.status(), 200);
    assert_eq!(
        r1.headers()
            .get(axum::http::header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap(),
        "text/event-stream"
    );
    let b1 = to_bytes(r1.into_body(), usize::MAX).await.expect("body");
    assert!(String::from_utf8_lossy(&b1).contains("[DONE]"));
    assert_eq!(mock.state.chat_bodies().await.len(), 1);
    let entries: Vec<_> = std::fs::read_dir(td_rc.path())
        .expect("read cache dir")
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .collect();
    assert_eq!(entries.len(), 1);
    let stored: Value =
        serde_json::from_slice(&std::fs::read(&entries[0]).expect("read entry")).expect("entry");
    // the mock streams "Hello" + " world"; the aggregated content joins them.
    assert_eq!(
        stored
            .pointer("/body/choices/0/message/content")
            .and_then(Value::as_str),
        Some("Hello world")
    );
    // 2) Same key, stream=true: served from the cache (converted to SSE) —
    //    no new backend call.
    let r2 = app.clone().oneshot(post_json(&stream)).await.expect("resp");
    assert_eq!(r2.status(), 200);
    assert_eq!(
        r2.headers()
            .get(axum::http::header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap(),
        "text/event-stream"
    );
    let b2 = to_bytes(r2.into_body(), usize::MAX).await.expect("body");
    let s2 = String::from_utf8_lossy(&b2);
    assert!(s2.contains("Hello world"));
    assert!(s2.contains("[DONE]"));
    assert_eq!(mock.state.chat_bodies().await.len(), 1); // no backend call
    // 3) Same key, stream=false: also served from the cache (as JSON) — the
    //    aggregated result is usable for non-streaming clients too.
    let non_stream = json!({ "model": "m1", "stream": false, "messages": msgs });
    let r3 = app
        .clone()
        .oneshot(post_json(&non_stream))
        .await
        .expect("resp");
    assert_eq!(r3.status(), 200);
    let v3 = read_body(r3).await;
    assert_eq!(
        v3.pointer("/choices/0/message/content")
            .and_then(Value::as_str),
        Some("Hello world")
    );
    assert_eq!(mock.state.chat_bodies().await.len(), 1); // no backend call
}

/// Like [`make_state_result_cache_streaming`], but the `result_cache` plugin
/// is loaded from a `PLUGINS` spec with `cache_control: true`, so requests
/// with a `Cache-Control` header carrying the `no-cache` directive bypass
/// the cache and go to the backend.
async fn make_state_result_cache_cache_control(
    ttl_secs: f64,
) -> (AppState, MockLlama, tempfile::TempDir, tempfile::TempDir) {
    let mock = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("meta dir");
    let td_rc = tempfile::tempdir().expect("result cache dir");
    let plugins = json!([
        {
            "name": "result_cache",
            "params": {
                "dir": td_rc.path().to_string_lossy(),
                "ttl_secs": ttl_secs,
                "cache_control": true,
            },
        }
    ]);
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
    .with_plugins(Some(plugins.to_string()));
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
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
    (state, mock, td, td_rc)
}

/// A chat-completions POST with an explicit `Cache-Control` header.
fn post_json_cache_control(body: &Value, cache_control: &str) -> axum::http::Request<Body> {
    axum::http::Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("content-type", "application/json")
        .header("cache-control", cache_control)
        .body(Body::from(body.to_string()))
        .expect("request")
}

#[tokio::test]
async fn result_cache_no_cache_header_bypasses_the_cache() {
    let (state, mock, _td, _td_rc) = make_state_result_cache_cache_control(300.0).await;
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "no-cache bypass" }]
    });
    // 1) First request reaches the backend and stores the result in the
    //    cache.
    let r1 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r1.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 1);
    // 2) Same key, `Cache-Control: no-cache`: the cache is bypassed and the
    //    request goes to the backend again.
    let r2 = app
        .clone()
        .oneshot(post_json_cache_control(&body, "no-cache"))
        .await
        .expect("resp");
    assert_eq!(r2.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 2);
    // 3) `no-cache` inside a longer directive list also bypasses.
    let r3 = app
        .clone()
        .oneshot(post_json_cache_control(&body, "no-cache, no-store"))
        .await
        .expect("resp");
    assert_eq!(r3.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 3);
    // 4) Other directives, and requests without the header, are still
    //    served from the cache — no new backend call.
    let r4 = app
        .clone()
        .oneshot(post_json_cache_control(&body, "max-age=60"))
        .await
        .expect("resp");
    assert_eq!(r4.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 3);
    let r5 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r5.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 3);
}

#[tokio::test]
async fn result_cache_remove_after_serve_cleanup() {
    let (mut state, mock, _td, td_rc) = make_state_result_cache(300.0).await;
    // Attach the result-cache plugin (loaded from a spec, exactly like the
    // binary does) with the built-in post-serve cleanup adapter: the entry
    // file is removed after a cached result is served (one-shot cache).
    let factory = lpcache::plugins::builtin::result_cache::ResultCachePluginFactory;
    state.prefilter = Some(
        factory
            .create_prefilter(&json!({
                "dir": td_rc.path().to_string_lossy().into_owned(),
                "ttl_secs": 300.0,
                "cleanup": "remove_after_serve",
            }))
            .expect("result_cache plugin")
            .expect("prefilter"),
    );
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "one-shot prompt" }]
    });
    // 1st: backend (1 call), entry stored.
    let r1 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r1.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 1);
    let n_files = || {
        std::fs::read_dir(td_rc.path())
            .expect("read cache dir")
            .filter_map(|e| e.ok())
            .count()
    };
    assert_eq!(n_files(), 1);
    // 2nd: served from the cache, then the post-cleanup removes the file.
    let r2 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r2.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 1);
    assert_eq!(n_files(), 0);
    // 3rd: the one-shot entry is gone — backend again.
    let r3 = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r3.status(), 200);
    assert_eq!(mock.state.chat_bodies().await.len(), 2);
}

#[tokio::test]
async fn keyword_blocklist_rejects_before_result_cache_serves() {
    // Both adapters enabled (chained): a blocked request is rejected with
    // 400 by the blocklist even when a cached result exists for its key —
    // the blocklist runs first and a reject beats a serve.
    let mock = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("meta dir");
    let td_rc = tempfile::tempdir().expect("result cache dir");
    let cfg = Config::new(
        vec![BackendConf {
            url: mock.url(),
            n_slots: 2,
            slot_save_path: None,
            kv_cache: true,
            model_id: None,
            role: BackendRole::Both,
        }],
        100,
        500,
        0.6,
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0,
    )
    .with_prefilter_blocklist(vec!["banned".to_string()])
    .with_prefilter_result_cache_dir(Some(td_rc.path().to_path_buf()))
    .with_prefilter_result_cache_ttl_secs(300.0);
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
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
    // Pre-populate the cache for the blocked prompt's key (a blocked
    // request can never store a result itself).
    let key = expected_key("this is banned");
    state
        .result_store
        .as_ref()
        .expect("result store")
        .store(
            BACKEND_MODEL,
            &key,
            200,
            &json!({ "object": "chat.completion" }),
        )
        .unwrap();
    let app = router(state);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "this is banned" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 400);
    let v = read_body(resp).await;
    assert!(
        v["error"]
            .as_str()
            .unwrap_or("")
            .contains("keyword prefilter")
    );
    assert!(mock.state.chat_bodies().await.is_empty());
}

/// State with a mock that emulates `--slot-save-path` (successful saves
/// create a KV file) and an explicit META_MAX. Pinned to the `lru` routing
/// policy: its callers exercise the LRU pick's restore wire calls (under
/// the `key_affinity` default the restore would be skipped on a slot
/// already running the key).
async fn make_state_with_save_dir(
    kv: &std::path::Path,
    meta_max: usize,
) -> (AppState, MockLlama, tempfile::TempDir) {
    let mock = MockLlama::start_with_save_dir(BACKEND_MODEL, kv).await;
    let td = tempfile::tempdir().expect("meta dir");
    let cfg = Config::new(
        vec![BackendConf {
            url: mock.url(),
            n_slots: 2,
            slot_save_path: Some(kv.to_string_lossy().into_owned()),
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
    .with_meta_max(meta_max);
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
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
    (state, mock, td)
}

#[tokio::test]
async fn restore_rejected_cleans_up_stale_meta() {
    // Orphaned meta: the KV file is gone from `--slot-save-path` but the
    // meta entry survived (e.g. manual cleanup). A matching request gets a
    // *rejected* restore (400) and falls back to full prefill. The proxy
    // must then remove the stale meta so later requests stop retrying a
    // doomed restore — but only when the KV file is verifiably absent
    // from every configured slot-save dir (a 400 with the file still
    // present may be transient, e.g. "no available space in KV cache").
    let kv = tempfile::tempdir().expect("kv dir");
    let (state, mock, td) = make_state_with_save_dir(kv.path(), 0).await; // 0 = unlimited
    let app = router(state);

    let prefix = format!("prompt {}", words(518));
    let key1 = expected_key(&prefix);
    let tail = format!("{prefix} tail words");
    let key2 = expected_key(&tail);

    // 1) save key1 (the mock creates its KV file)
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": prefix }]
    });
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    assert!(td.path().join(meta_name(&key1)).exists());
    assert!(kv.path().join(kv_name(&key1)).exists());

    // 2) orphan key1's meta and make the backend reject restores
    std::fs::remove_file(kv.path().join(kv_name(&key1))).expect("rm kv");
    mock.state.restore_status.store(400, Ordering::SeqCst);

    // 3) matching request: rejected restore -> full prefill -> key2 saved;
    //    the cleanup must remove key1's stale meta (KV absent everywhere)
    let body2 = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": tail }]
    });
    let resp = app.clone().oneshot(post_json(&body2)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    assert!(
        !td.path().join(meta_name(&key1)).exists(),
        "stale meta must be removed after a rejected restore"
    );
    assert!(td.path().join(meta_name(&key2)).exists());
    assert!(kv.path().join(kv_name(&key2)).exists());

    // 4) same request again: key2's restore is rejected too, but its KV
    //    file still exists -> the meta must be KEPT
    let resp = app.clone().oneshot(post_json(&body2)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    assert!(
        td.path().join(meta_name(&key2)).exists(),
        "meta with a present KV file must be kept on a rejected restore"
    );

    // 5) orphan key2 as well. Both slots run key2 right now (their saves
    //    recorded it), so a restore of key2 would be skipped and the
    //    cleanup (which needs a *rejected* restore) could not fire: first
    //    rotate both slots off key2 with two unrelated big prompts, then a
    //    key2-matching request hits a slot that does not run key2 ->
    //    rejected restore -> the cleanup removes key2's stale meta (the
    //    request itself then saves a fresh entry, key3)
    std::fs::remove_file(kv.path().join(kv_name(&key2))).expect("rm kv");
    for p in ["promptU", "promptV"] {
        let filler = format!("{p} {}", words(518));
        let body = json!({
            "model": "m1",
            "stream": false,
            "messages": [{ "role": "user", "content": filler }]
        });
        let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
        assert_eq!(resp.status(), 200);
        let _ = to_bytes(resp.into_body(), usize::MAX).await;
    }
    let tail3 = format!("{tail} more words");
    let key3 = expected_key(&tail3);
    let body3 = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": tail3 }]
    });
    let resp = app.clone().oneshot(post_json(&body3)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    assert!(!td.path().join(meta_name(&key2)).exists());
    assert!(td.path().join(meta_name(&key3)).exists());
}

#[tokio::test]
async fn restore_rejected_keeps_meta_when_save_dir_unvisible() {
    // When the configured slot-save dir is not visible from the proxy's
    // host (e.g. a remote backend), a rejected restore can't be verified
    // as "file gone" -> the meta must be kept (status quo).
    let mock = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("meta dir");
    let cfg = Config::new(
        vec![BackendConf {
            url: mock.url(),
            n_slots: 2,
            slot_save_path: Some("/nonexistent/lpcache-unvisible-dir".to_string()),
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
    .with_meta_max(0); // 0 = unlimited
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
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
    let app = router(state);

    let prefix = format!("prompt {}", words(518));
    let key1 = expected_key(&prefix);
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": prefix }]
    });
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    assert!(td.path().join(meta_name(&key1)).exists());

    mock.state.restore_status.store(400, Ordering::SeqCst);
    let tail = format!("{prefix} tail words");
    let body2 = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": tail }]
    });
    let resp = app.clone().oneshot(post_json(&body2)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    assert!(
        td.path().join(meta_name(&key1)).exists(),
        "meta must be kept when the slot-save dir is not visible locally"
    );
}

// ---------------------------------------------------------------------------
// Request logging (the built-in `request_log` plugin: W3C-XLF records)
// ---------------------------------------------------------------------------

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
fn parse_xlf(content: &str) -> (Vec<String>, Vec<std::collections::HashMap<String, String>>) {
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

// ---------------------------------------------------------------------------
// Accounting plugin (built-in `accounting`, loaded through the plugin
// registry like every other adapter).
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// Dashboard plugin (built-in `dashboard`, loaded through the plugin
// registry like every other adapter).
// ---------------------------------------------------------------------------

/// A state with the built-in `dashboard` plugin loaded from a `dashboard`
/// plugin spec with `params` — the same dynamic loading path the `lpcache`
/// binary uses (`load_dashboard`).
async fn make_state_dashboard(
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

/// An `AppState` with the built-in payload log enabled (loaded through
/// the same plugin-spec path the `lpcache` binary uses, via
/// `REQUEST_PAYLOAD_DIR`).
async fn make_state_payload_log() -> (AppState, MockLlama, tempfile::TempDir, std::path::PathBuf) {
    let mock = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("tempdir");
    let dir = td.path().join("payloads");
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
    .with_request_payload_dir(Some(dir.clone()));
    let client = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![Arc::clone(&client) as Arc<dyn LlamaBackend>];
    let sm = Arc::new(SlotManager::new(&cfg.backends, clients.clone()));
    let (prefilter, result_store) = load_prefilter(&cfg);
    let specs = cfg.plugin_specs().expect("plugin specs");
    let payload_log = lpcache::plugins::load_payload_loggers(
        &lpcache::plugins::Registry::with_builtins(),
        &specs,
    )
    .expect("load payload log")
    .expect("payload log spec present");
    payload_log.prepare().expect("prepare payload log");
    let state = AppState {
        config: Arc::new(cfg),
        clients,
        sm,
        sf: Arc::new(SingleFlight::new()),
        prefilter,
        result_store,
        request_log: None,
        payload_log: Some(payload_log),
        dashboard: None,
        accounting: None,
        identity: None,
        meta_store: Arc::new(MetaStore::new()),
    };
    (state, mock, td, dir)
}

/// Wait up to ~5 s for at least `n` files to appear in `dir` (payload
/// writes run on the blocking pool, so they may lag the response).
async fn wait_for_files(dir: &std::path::Path, n: usize) -> Vec<std::path::PathBuf> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let files = std::fs::read_dir(dir)
            .expect("read_dir")
            .flatten()
            .map(|e| e.path())
            .collect::<Vec<_>>();
        if files.len() >= n || tokio::time::Instant::now() >= deadline {
            return files;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn payload_log_writes_one_file_per_request() {
    let (state, _mock, _td, dir) = make_state_payload_log().await;
    let app = router(state);
    // A valid request: a payload file with the exact body bytes plus a
    // paired headers file, both named with the request's KV cache key.
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "hello world" }]
    });
    let raw = body.to_string();
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    read_body(resp).await;
    let files = wait_for_files(&dir, 2).await;
    assert_eq!(files.len(), 2, "payload + headers file: {files:?}");
    let payload = files
        .iter()
        .find(|f| f.extension().is_some_and(|e| e == "json"))
        .expect("payload file");
    let headers = files
        .iter()
        .find(|f| f.extension().is_some_and(|e| e == "headers"))
        .expect("headers file");
    let name = payload.file_name().unwrap().to_string_lossy().to_string();
    assert!(name.starts_with("000001-"), "{name}");
    assert!(
        name.contains(&expected_key("hello world")[..16]),
        "key16 in {name}"
    );
    // Same base name (the headers file is the payload name with the
    // extension swapped).
    let headers_name = headers.file_name().unwrap().to_string_lossy().to_string();
    assert!(
        headers_name.starts_with(&name[..name.len() - ".json".len()]),
        "paired base names: {name} / {headers_name}"
    );
    assert_eq!(
        std::fs::read(payload).expect("payload file"),
        raw.as_bytes()
    );
    // The headers file holds the request's headers, one `name: value`
    // line each, names lowercased (post_json sends content-type).
    let headers_text = std::fs::read_to_string(headers).expect("headers file");
    assert!(
        headers_text.lines().all(|l| l.contains(':')),
        "name: value lines: {headers_text:?}"
    );
    assert!(
        headers_text.contains("content-type: application/json"),
        "content-type in {headers_text:?}"
    );

    // A malformed body is captured too (with `nokey`: the payload failed
    // to parse, so the key was never computed) — payload and headers
    // file.
    let req = axum::http::Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("content-type", "application/json")
        .body(Body::from("not json"))
        .expect("request");
    let resp = app.clone().oneshot(req).await.expect("resp");
    assert_eq!(resp.status(), 422);
    read_body(resp).await;
    let files = wait_for_files(&dir, 4).await;
    assert_eq!(files.len(), 4, "both requests captured: {files:?}");
    let bad = files
        .iter()
        .find(|f| {
            f.file_name()
                .unwrap()
                .to_string_lossy()
                .contains("-nokey.json")
        })
        .expect("nokey payload file");
    assert_eq!(std::fs::read(bad).expect("payload file"), b"not json");
    let bad_headers = files
        .iter()
        .find(|f| {
            f.file_name()
                .unwrap()
                .to_string_lossy()
                .contains("-nokey.headers")
        })
        .expect("nokey headers file");
    assert!(
        std::fs::read_to_string(bad_headers)
            .expect("read")
            .contains("content-type: application/json"),
        "headers captured for the malformed request too"
    );
}

// ---------- model-aware routing (per-backend model_id) ----------

/// Two backends with model-aware routing enabled (a `model_id` on both):
/// requests for `m1` may only run on backend 0, `m2` only on backend 1.
async fn make_state_multi_model() -> (
    AppState,
    MockLlama,
    MockLlama,
    tempfile::TempDir,
    tempfile::TempDir,
    tempfile::TempDir,
) {
    let kv0 = tempfile::tempdir().expect("kv0");
    let kv1 = tempfile::tempdir().expect("kv1");
    let mock0 = MockLlama::start_with_save_dir(BACKEND_MODEL, kv0.path()).await;
    let mock1 = MockLlama::start_with_save_dir(BACKEND_MODEL, kv1.path()).await;
    let td = tempfile::tempdir().expect("meta dir");
    let cfg = Config::new(
        vec![
            BackendConf {
                url: mock0.url(),
                n_slots: 1,
                slot_save_path: Some(kv0.path().to_string_lossy().into_owned()),
                kv_cache: true,
                model_id: Some("m1".into()),
                role: BackendRole::Both,
            },
            BackendConf {
                url: mock1.url(),
                n_slots: 1,
                slot_save_path: Some(kv1.path().to_string_lossy().into_owned()),
                kv_cache: true,
                model_id: Some("m2".into()),
                role: BackendRole::Both,
            },
        ],
        100, // words per block
        500, // big threshold words
        0.6, // LCP threshold
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0, // meta_max = unlimited
    );
    let c0 = Arc::new(
        LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("client 0"),
    );
    let c1 = Arc::new(
        LlamaClient::new(&cfg.backends[1].url, cfg.request_timeout, None).expect("client 1"),
    );
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![
        Arc::clone(&c0) as Arc<dyn LlamaBackend>,
        Arc::clone(&c1) as Arc<dyn LlamaBackend>,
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
    (state, mock0, mock1, td, kv0, kv1)
}

/// Cache key the proxy computes for a routed request: the (lowercased)
/// requested model is part of the hash, unlike the legacy mode where the
/// backend-reported model is.
fn routed_key(model: &str, prefix: &str) -> String {
    lpcache::hashing::prefix_key_sha256(&format!("{model}\n{prefix}"))
}

#[tokio::test]
async fn multi_model_routes_by_request_model() {
    let (state, mock0, mock1, _td, _kv0, _kv1) = make_state_multi_model().await;
    let app = router(state);
    let content = words(600);
    // m1 -> backend 0 only
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": content }]
    });
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    assert_eq!(v["model"], "m1");
    assert_eq!(mock0.state.chat_bodies().await.len(), 1);
    assert!(mock1.state.chat_bodies().await.is_empty());
    // m2 -> backend 1 only
    let body = json!({
        "model": "m2",
        "stream": false,
        "messages": [{ "role": "user", "content": "small hi" }]
    });
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    assert_eq!(mock1.state.chat_bodies().await.len(), 1);
    assert_eq!(
        mock0.state.chat_bodies().await.len(),
        1,
        "backend 0 only saw its own model"
    );
    // matching is case-insensitive: M1 still routes to backend 0
    let body = json!({
        "model": "M1",
        "stream": false,
        "messages": [{ "role": "user", "content": "small hi 2" }]
    });
    let resp = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    assert_eq!(mock0.state.chat_bodies().await.len(), 2);
    assert_eq!(mock1.state.chat_bodies().await.len(), 1);
}

#[tokio::test]
async fn multi_model_unknown_model_is_404() {
    let (state, mock0, mock1, td, _kv0, _kv1) = make_state_multi_model().await;
    let app = router(state);
    let body = json!({
        "model": "m9",
        "stream": false,
        "messages": [{ "role": "user", "content": "hi" }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 404);
    let v = read_body(resp).await;
    let msg = v["error"].as_str().expect("error string");
    assert!(msg.contains("model not found: m9"), "{msg}");
    assert!(
        msg.contains("m1") && msg.contains("m2"),
        "lists the available models: {msg}"
    );
    // the request never reached a backend
    assert!(mock0.state.chat_bodies().await.is_empty());
    assert!(mock1.state.chat_bodies().await.is_empty());
    // and left no meta behind
    assert!(
        std::fs::read_dir(td.path()).unwrap().next().is_none(),
        "no meta file for a 404"
    );
}

#[tokio::test]
async fn multi_model_lists_configured_ids() {
    let (state, _mock0, _mock1, _td, _kv0, _kv1) = make_state_multi_model().await;
    let app = router(state);
    let resp = app.oneshot(get_req("/v1/models")).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let v = read_body(resp).await;
    let ids: Vec<&str> = v["data"]
        .as_array()
        .expect("data array")
        .iter()
        .map(|m| m["id"].as_str().expect("id"))
        .collect();
    assert_eq!(ids, vec!["m1", "m2"]);
}

#[tokio::test]
async fn multi_model_cache_isolated_per_model() {
    let (state, mock0, mock1, td, kv0, kv1) = make_state_multi_model().await;
    let app = router(state);
    let content = words(600);
    let body1 = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": content.clone() }]
    });
    // 1) m1 + content: full prefill, saved on backend 0 as m1_{key1}
    let resp = app.clone().oneshot(post_json(&body1)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    let key1 = routed_key("m1", &content);
    assert!(
        kv0.path().join(format!("m1_{key1}")).exists(),
        "m1 KV file on backend 0's save dir"
    );
    assert!(
        td.path()
            .join(lpcache::hashing::meta_basename("m1", &key1))
            .exists(),
        "m1 meta file under its model-prefixed name"
    );

    // 2) the SAME prompt as m2: different key (the model is in the hash),
    // no restore of m1's cache, its own prefixed file on backend 1
    let body2 = json!({
        "model": "m2",
        "stream": false,
        "messages": [{ "role": "user", "content": content.clone() }]
    });
    let resp = app.clone().oneshot(post_json(&body2)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    let key2 = routed_key("m2", &content);
    assert_ne!(key1, key2, "the model id is part of the cache key");
    assert!(
        kv1.path().join(format!("m2_{key2}")).exists(),
        "m2 KV file on backend 1's save dir"
    );
    assert!(
        mock1.state.restores().await.is_empty(),
        "m2 never restores m1's cache"
    );
    assert_eq!(
        mock0.state.saves().await,
        vec![(0usize, format!("m1_{key1}"))]
    );
    assert_eq!(
        mock1.state.saves().await,
        vec![(0usize, format!("m2_{key2}"))]
    );

    // 3) rotate backend 0's slot off key1 (a near-identical m1 prompt: the
    // candidate key1 restore is a warm self-skip, then the new key is saved)
    let rot = format!("rotated {}", words(599));
    let body3 = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": rot.clone() }]
    });
    let resp = app.clone().oneshot(post_json(&body3)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    let key_rot = routed_key("m1", &rot);

    // 4) m1 + content again: the only m1 slot now runs key_rot, so the
    // restore of m1's own prefixed file is actually issued — on backend 0
    let resp = app.clone().oneshot(post_json(&body1)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    assert_eq!(
        mock0.state.restores().await,
        vec![(0usize, format!("m1_{key1}"))],
        "the restore carries the model-prefixed filename"
    );
    assert!(
        mock1.state.restores().await.is_empty(),
        "backend 1 is never touched by an m1 request"
    );
    // (no 3rd save: step 4 restored its own key, so the post-chat save is
    // skipped — the slot already runs key1)
    assert_eq!(
        mock0.state.saves().await,
        vec![
            (0usize, format!("m1_{key1}")),
            (0usize, format!("m1_{key_rot}")),
        ]
    );
    // all three m1 entries plus the m2 one are in META_DIR, each under its
    // own model-prefixed KV file
    for (m, k) in [("m1", &key1), ("m2", &key2), ("m1", &key_rot)] {
        assert!(
            td.path()
                .join(lpcache::hashing::meta_basename(m, k))
                .exists()
        );
    }
}

/// `POST` with an empty body (the operator drain-control endpoints take no
/// body).
fn control_post(uri: &str) -> axum::http::Request<Body> {
    axum::http::Request::builder()
        .method("POST")
        .uri(uri)
        .body(Body::empty())
        .expect("request")
}

/// Two live mock backends behind the proxy (one slot each). Returns the
/// state plus the two mocks and the `SlotManager` handle (so a test can
/// run probe rounds directly — the 1 s background loop only runs in
/// `main`, not in the harness).
async fn make_two_backend_state() -> (
    AppState,
    MockLlama,
    MockLlama,
    Arc<SlotManager>,
    tempfile::TempDir,
) {
    let mock0 = MockLlama::start(BACKEND_MODEL).await;
    let mock1 = MockLlama::start(BACKEND_MODEL).await;
    let td = tempfile::tempdir().expect("tempdir");
    let cfg = Config::new(
        vec![
            BackendConf {
                url: mock0.url(),
                n_slots: 1,
                slot_save_path: None,
                kv_cache: true,
                model_id: None,
                role: BackendRole::Both,
            },
            BackendConf {
                url: mock1.url(),
                n_slots: 1,
                slot_save_path: None,
                kv_cache: true,
                model_id: None,
                role: BackendRole::Both,
            },
        ],
        100,
        500,
        0.6,
        td.path().to_path_buf(),
        Duration::from_secs(30),
        "llama.cpp".to_string(),
        0,
    );
    let c0 =
        Arc::new(LlamaClient::new(&cfg.backends[0].url, cfg.request_timeout, None).expect("c0"));
    let c1 =
        Arc::new(LlamaClient::new(&cfg.backends[1].url, cfg.request_timeout, None).expect("c1"));
    let clients: Vec<Arc<dyn LlamaBackend>> = vec![
        Arc::clone(&c0) as Arc<dyn LlamaBackend>,
        Arc::clone(&c1) as Arc<dyn LlamaBackend>,
    ];
    let sm = Arc::new(SlotManager::new(&cfg.backends, clients.clone()));
    let sm_keep = Arc::clone(&sm);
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
    (state, mock0, mock1, sm_keep, td)
}

#[tokio::test]
async fn backend_drain_resume_keeps_in_flight_and_reroutes() {
    let (state, mock0, mock1, _sm, _td) = make_two_backend_state().await;
    let app = router(state);

    let body = |marker: &str| {
        json!({
            "model": "m1",
            "stream": false,
            "messages": [{ "role": "user", "content": marker }]
        })
    };

    // req A: free tier -> be0's slot (first in insertion order)
    let r = app
        .clone()
        .oneshot(post_json(&body("marker-a")))
        .await
        .expect("resp");
    assert_eq!(r.status(), 200);
    let _ = to_bytes(r.into_body(), usize::MAX).await;
    assert_eq!(mock0.state.chat_bodies().await.len(), 1);

    // req B: be0's slot is used -> free tier -> be1's slot; the mock takes
    // 800 ms to produce the body, so the request stays in flight on be1
    mock1.state.set_chat_body_delay(Duration::from_millis(800));
    let fb = post_json(&body("marker-b"));
    let app_b = app.clone();
    let fut = tokio::spawn(async move {
        let r = app_b.oneshot(fb).await.expect("resp");
        (
            r.status().as_u16(),
            to_bytes(r.into_body(), usize::MAX).await.unwrap(),
        )
    });
    // wait until the request has actually reached backend 1
    for _ in 0..400 {
        if !mock1.state.chat_bodies().await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        !mock1.state.chat_bodies().await.is_empty(),
        "req B must reach be1"
    );

    // drain backend 1 while req B is in flight
    let r = app
        .clone()
        .oneshot(control_post("/_control/backends/1/drain"))
        .await
        .expect("resp");
    assert_eq!(r.status(), 200);
    let v: Value =
        serde_json::from_slice(&to_bytes(r.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(v["drained"], true);
    assert_eq!(v["down"], true);

    // the in-flight request finishes normally on the drained backend
    let (st, _) = fut.await.expect("join");
    assert_eq!(st, 200);
    mock1.state.set_chat_body_delay(Duration::ZERO);

    // new requests never land on the drained backend
    for marker in ["marker-c", "marker-d"] {
        let r = app
            .clone()
            .oneshot(post_json(&body(marker)))
            .await
            .expect("resp");
        assert_eq!(r.status(), 200);
        let _ = to_bytes(r.into_body(), usize::MAX).await;
    }
    let b1 = mock1.state.chat_bodies().await;
    assert_eq!(b1.len(), 1, "no new request may reach the drained backend");
    assert_eq!(b1[0]["messages"][0]["content"].as_str(), Some("marker-b"));

    // resume: the mock is healthy, so the inline probe re-joins it at once
    let r = app
        .clone()
        .oneshot(control_post("/_control/backends/1/resume"))
        .await
        .expect("resp");
    assert_eq!(r.status(), 200);
    let v: Value =
        serde_json::from_slice(&to_bytes(r.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(v["drained"], false);
    assert_eq!(v["rejoined"], true);

    // req E: both slots are used and be1's is the oldest (LRU) -> be1 again
    let r = app
        .clone()
        .oneshot(post_json(&body("marker-e")))
        .await
        .expect("resp");
    assert_eq!(r.status(), 200);
    let _ = to_bytes(r.into_body(), usize::MAX).await;
    let b1 = mock1.state.chat_bodies().await;
    assert_eq!(b1.len(), 2, "the resumed backend receives traffic again");
    assert_eq!(b1[1]["messages"][0]["content"].as_str(), Some("marker-e"));
}

#[tokio::test]
async fn drain_all_backends_503s_fast_then_resume_recovers() {
    let (state, _mock0, _mock1, _sm, _td) = make_two_backend_state().await;
    let app = router(state);

    for i in [0usize, 1] {
        let r = app
            .clone()
            .oneshot(control_post(&format!("/_control/backends/{i}/drain")))
            .await
            .expect("resp");
        assert_eq!(r.status(), 200);
        let _ = to_bytes(r.into_body(), usize::MAX).await;
    }

    // every backend drained -> no slot is eligible -> the request fails
    // fast with 503 (no 300 s acquire wait)
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "marker-x" }]
    });
    let t0 = std::time::Instant::now();
    let r = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r.status(), 503);
    let _ = to_bytes(r.into_body(), usize::MAX).await;
    assert!(t0.elapsed() < Duration::from_secs(5), "must fail fast");

    // resume both -> traffic flows again
    for i in [0usize, 1] {
        let r = app
            .clone()
            .oneshot(control_post(&format!("/_control/backends/{i}/resume")))
            .await
            .expect("resp");
        assert_eq!(r.status(), 200);
        let _ = to_bytes(r.into_body(), usize::MAX).await;
    }
    let r = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r.status(), 200);
    let _ = to_bytes(r.into_body(), usize::MAX).await;
}

#[tokio::test]
async fn resume_of_down_backend_stays_out_until_the_probe_sees_it() {
    let (state, _mock0, mock1, sm, _td) = make_two_backend_state().await;
    let app = router(state);

    let r = app
        .clone()
        .oneshot(control_post("/_control/backends/1/drain"))
        .await
        .expect("resp");
    assert_eq!(r.status(), 200);
    let _ = to_bytes(r.into_body(), usize::MAX).await;

    // the backend is still starting up when it is resumed
    mock1.state.set_models_down(true);
    let r = app
        .clone()
        .oneshot(control_post("/_control/backends/1/resume"))
        .await
        .expect("resp");
    assert_eq!(r.status(), 200);
    let v: Value =
        serde_json::from_slice(&to_bytes(r.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(v["drained"], false);
    assert_eq!(v["rejoined"], false, "unhealthy probe: not re-joined yet");

    // it stays out of rotation until it answers /v1/models
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": "marker-y" }]
    });
    let r = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r.status(), 200);
    let _ = to_bytes(r.into_body(), usize::MAX).await;
    assert!(
        mock1.state.chat_bodies().await.is_empty(),
        "no request may reach the not-yet-healthy backend"
    );

    // the backend comes up; the next probe round (the 1 s background loop)
    // re-joins it
    mock1.state.set_models_down(false);
    assert_eq!(sm.probe_down_backends().await, 1);
    let r = app.clone().oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(r.status(), 200);
    let _ = to_bytes(r.into_body(), usize::MAX).await;
    assert!(!mock1.state.chat_bodies().await.is_empty(), "re-joined");
}

#[tokio::test]
async fn control_endpoints_reject_bad_index_and_resume_is_idempotent() {
    let (state, _mock0, _mock1, _sm, _td) = make_two_backend_state().await;
    let app = router(state);

    for uri in ["/_control/backends/9/drain", "/_control/backends/9/resume"] {
        let r = app.clone().oneshot(control_post(uri)).await.expect("resp");
        assert_eq!(r.status(), 404, "{uri}");
        let _ = to_bytes(r.into_body(), usize::MAX).await;
    }

    // resuming a backend that was never drained is a harmless no-op (it
    // probes and reports it healthy)
    let r = app
        .clone()
        .oneshot(control_post("/_control/backends/0/resume"))
        .await
        .expect("resp");
    assert_eq!(r.status(), 200);
    let v: Value =
        serde_json::from_slice(&to_bytes(r.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(v["drained"], false);
    assert_eq!(v["rejoined"], true);
}

#[tokio::test]
async fn legacy_bare_meta_file_is_migrated_to_prefixed_name_on_next_save() {
    // A meta file written by a pre-model-prefix build (`{key}.meta.json`)
    // must be migrated to `{lowercase(model_id)}_{key}.meta.json` by the
    // next save of that key — the key exists under exactly one name.
    let (app, _mock, td) = make_app().await;
    let content = words(600); // > 500 -> "big" -> saves + writes meta
    let key = expected_key(&content);
    let bare = format!("{key}.meta.json");
    let prefixed = meta_name(&key);
    // a legacy bare meta file for this key
    std::fs::write(
        td.path().join(&bare),
        r#"{"key":"x","model_id":"m","prefix_len":1,"wpb":100,"blocks":[],"timestamp":1.0}"#,
    )
    .unwrap();
    let body = json!({
        "model": "m1",
        "stream": false,
        "messages": [{ "role": "user", "content": content }]
    });
    let resp = app.oneshot(post_json(&body)).await.expect("resp");
    assert_eq!(resp.status(), 200);
    let _ = to_bytes(resp.into_body(), usize::MAX).await;
    assert!(
        td.path().join(&prefixed).exists(),
        "meta file must be written under the model-prefixed name ({prefixed})"
    );
    assert!(
        !td.path().join(&bare).exists(),
        "the legacy bare file must be migrated away"
    );
}
/// A GET request, optionally carrying an `Authorization` credential.
fn get_req_auth(uri: &str, auth: &str) -> axum::http::Request<Body> {
    axum::http::Request::builder()
        .method("GET")
        .uri(uri)
        .header(axum::http::header::AUTHORIZATION, auth)
        .body(Body::empty())
        .unwrap()
}

#[tokio::test]
async fn identity_middleware_gates_requests_and_revokes_without_restart() {
    let td = tempfile::TempDir::new().unwrap();
    let id_path = td.path().join("identities.json");
    std::fs::write(
        &id_path,
        serde_json::json!({ "identities": [
            { "id": "team-a", "key_sha256": lpcache::identity::key_hash_hex("sk-secret") }
        ] })
        .to_string(),
    )
    .unwrap();
    let reg = lpcache::identity::IdentityRegistry::load(&id_path).unwrap();
    let (mut state, _mock, _td) = make_state(1, None).await;
    state.identity = Some(Arc::new(reg));
    let app = router(state);

    // No credential / wrong credential: 401 before any backend work.
    let resp = app.clone().oneshot(get_req("/v1/models")).await.unwrap();
    assert_eq!(resp.status(), 401);
    let resp = app
        .clone()
        .oneshot(get_req_auth("/v1/models", "Bearer sk-wrong"))
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
    // A non-bearer scheme is not a credential either.
    let resp = app
        .clone()
        .oneshot(get_req_auth("/v1/models", "Basic sk-secret"))
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
    // Valid key: 200.
    let resp = app
        .clone()
        .oneshot(get_req_auth("/v1/models", "Bearer sk-secret"))
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // The control plane is not gated (trusted-network posture like the
    // other `/_control` routes) and the listing never exposes the raw
    // key — hashes only.
    let resp = app
        .clone()
        .oneshot(get_req("/_control/identity/list"))
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = read_body(resp).await;
    assert_eq!(body["identities"][0]["id"], "team-a");
    assert_eq!(
        body["identities"][0]["key_sha256"].as_str().unwrap().len(),
        64
    );
    assert!(!body.to_string().contains("sk-secret"));

    // Bulk import: a list of identities with raw keys in one call.
    let resp = app
        .clone()
        .oneshot(post_req(
            "/_control/identity/add",
            &serde_json::json!({ "identities": [
                { "id": "team-bulk-1", "key": "sk-bulk-1" },
                { "id": "team-bulk-2", "key": "sk-bulk-2" }
            ] }),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = read_body(resp).await;
    assert_eq!(body["ok"], true);
    assert_eq!(body["added"], 2);
    let resp = app
        .clone()
        .oneshot(get_req_auth("/v1/models", "Bearer sk-bulk-1"))
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    // A bad entry in the list rejects the whole call; nothing lands.
    let resp = app
        .clone()
        .oneshot(post_req(
            "/_control/identity/add",
            &serde_json::json!({ "identities": [
                { "id": "team-bulk-3", "key": "sk-bulk-3" },
                { "id": "team-bulk-4" }
            ] }),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);
    let resp = app
        .clone()
        .oneshot(get_req_auth("/v1/models", "Bearer sk-bulk-3"))
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);

    // Revocation without a restart: empty the file, reload, key dies.
    std::fs::write(
        &id_path,
        serde_json::json!({ "identities": [] }).to_string(),
    )
    .unwrap();
    let resp = app
        .clone()
        .oneshot(
            axum::http::Request::post("/_control/identity/reload")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let resp = app
        .oneshot(get_req_auth("/v1/models", "Bearer sk-secret"))
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}
