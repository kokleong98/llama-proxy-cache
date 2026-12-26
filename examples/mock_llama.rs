//! Run a mock llama.cpp backend for manual smoke testing:
//!
//! ```bash
//! cargo run --example mock_llama -- [port] [model-id] [save-dir] [body-delay-ms]
//! #   save-dir (optional): successful saves create a KV file there,
//! #   emulating the backend's --slot-save-path
//! #   body-delay-ms (optional): delay every non-streaming chat response by
//! #   this many milliseconds — e.g. 1500 makes tests/live/coalesce.py
//! #   runnable against the mock (the follower must join the leader's
//! #   in-flight window; the proxy default backend responds instantly)
//! ```
//!
//! Then point the proxy at it:
//!
//! ```bash
//! BACKENDS='[{"url":"http://127.0.0.1:8100","n_slots":4}]' \
//!   PORT=8081 META_DIR=/tmp/kv_meta cargo run
//! ```

use lpcache::mock_backend::MockLlama;
use std::net::SocketAddr;

#[tokio::main]
async fn main() {
    let port: u16 = std::env::args()
        .nth(1)
        .and_then(|p| p.parse().ok())
        .unwrap_or(8100);
    let model = std::env::args()
        .nth(2)
        .unwrap_or_else(|| "mock-model".to_string());
    let save_dir = std::env::args().nth(3);
    let body_delay_ms: u64 = std::env::args()
        .nth(4)
        .and_then(|d| d.parse().ok())
        .unwrap_or(0);
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().expect("bad addr");
    let mock = match save_dir {
        Some(dir) => MockLlama::start_on_with_save_dir(&model, addr, Some(dir.into())).await,
        None => MockLlama::start_on(&model, addr).await,
    };
    if body_delay_ms > 0 {
        mock.state
            .set_chat_body_delay(std::time::Duration::from_millis(body_delay_ms));
        println!("chat body delay: {body_delay_ms} ms");
    }
    println!("mock llama.cpp listening at {} (model={model})", mock.url());
    let _ = tokio::signal::ctrl_c().await;
    println!("bye");
}
