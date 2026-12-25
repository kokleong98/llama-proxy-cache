//! `accounting` plugin — usage accounting spool: one compact JSONL record
//! per finished request, handed over through a bounded non-blocking queue
//! to a dedicated writer thread, so request completion never waits on
//! accounting disk I/O.
//!
//! Every finished HTTP request becomes one [`AccountingRecord`]: the
//! per-request fields the dashboard's recent-requests view shows, plus
//! the HTTP identity fields (method, URI, client IP, request/response
//! bytes), the word count, the full cache key and the record version —
//! the KV restore/save diagnostics, the PD-disaggregation fields, the
//! backend-reported token counts and timings, and the proxy process's
//! per-request resource samples included. The writer thread appends it
//! as one JSON line to the day's spool file —
//! `{dir}/accounting-YYYY-MM-DD.jsonl` (the day comes from the record's
//! UTC completion timestamp; records without one land in
//! `accounting-unknown.jsonl`) — creating each day's file on first use.
//! Daily partitioning gives the consumer natural time buckets and lets
//! old spool files be pruned per file.
//!
//! The hand-off is the point: [`Accounting::record`] does one bounded
//! `try_send` on a fixed-capacity channel — no disk I/O, no mutex on the
//! request path, and it never blocks. When the queue is full (the writer
//! stalled on a slow disk, say), the record is dropped, counted, and
//! warned about (on the first drop, then every 1000th) — accounting is
//! best-effort and never breaks request serving. Records handed over
//! before [`Accounting::start`] buffer up to the capacity, then drops
//! the same way. The writer batches each round (up to 256 records) into
//! one `write_all` per day file.
//!
//! The spool is consumed **out of process** by the separate
//! `lpcache-accountant` binary (the `accountant` workspace crate):
//! `tail` (daemon) / `ingest` (one-shot) / `report` (json/csv/markdown)
//! modes aggregate the spool into per-model / per-day usage statistics
//! without touching the proxy.
//!
//! Params:
//! - `dir` (default `accounting`): the spool directory (relative paths
//!   resolve against the proxy's working directory; created at `prepare`).
//! - `queue_size` (default `4096`, must be >= 1): the bounded hand-off
//!   queue capacity.

use crate::api::{Accounting, RequestLogRecord};
use crate::registry::{PluginError, PluginFactory};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

/// Plugin name (registry key).
pub const NAME: &str = "accounting";
/// Default spool directory (relative paths resolve against the proxy's
/// working directory; created at `prepare`).
pub const DEFAULT_DIR: &str = "accounting";
/// Default bounded hand-off queue capacity.
pub const DEFAULT_QUEUE_SIZE: usize = 4096;
/// Records drained per writer round (the blocking `recv` takes the
/// first, the rest via `try_recv`): one file write per day per round.
const MAX_BATCH: usize = 256;

/// One accounting record: the per-request fields the dashboard's
/// recent-requests view carries (plus the HTTP identity fields, the word
/// count, the full cache key and the record version), serialized as one
/// JSON line per request to the daily spool file. Missing values are
/// omitted (the consumer treats an absent field as unknown).
#[derive(Debug, Clone, Default, Serialize)]
pub struct AccountingRecord {
    /// Record format version (currently `1`).
    pub v: u32,
    /// Request completion timestamp (UTC, `%Y-%m-%dT%H:%M:%S.%fZ`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ts: Option<String>,
    /// The HTTP method (`POST`, `GET`, ...).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    /// The request target (path + query string).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
    /// The client address.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_ip: Option<String>,
    /// Caller identity tenant id (present when the proxy authenticates
    /// callers against pre-hashed API keys; omitted otherwise).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    /// The response status code.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<u16>,
    /// The model the client asked for (the proxy model id when absent).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Whether the client asked for a streamed response.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream: Option<bool>,
    /// The request's KV cache key (first 16 hex chars).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// The request's KV cache key in full (64-hex sha256).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_full: Option<String>,
    /// Word count of the concatenated message contents.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub n_words: Option<usize>,
    /// Whether the request is cache-eligible.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_big: Option<bool>,
    /// The backend index the request ran on.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backend: Option<usize>,
    /// The slot id the request ran on.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub slot: Option<usize>,
    /// A KV cache restore was attempted and succeeded (the slot ended up
    /// running the request's KV — a `skipped` restore counts too).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restored: Option<bool>,
    /// How the restore decision turned out: `ok` (the backend's
    /// `action=restore` call loaded the KV), `skipped` (no call — the
    /// slot was already running the requested KV), `rejected` (the
    /// backend refused) or `failed` (transient backend error).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restore_call: Option<String>,
    /// The backend's `action=restore` call duration in ms (present only
    /// when that call was actually made — absent for `skipped` restores).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restore_ms: Option<f64>,
    /// The backend's `action=save` call total duration in ms (present
    /// when a save completed — even one the backend rejected with a 500).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub save_ms: Option<f64>,
    /// The first 16 hex chars of the key the LCP scan picked as the best
    /// restore candidate (differs from `key` on a closest-prefix match).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restore_candidate: Option<String>,
    /// The candidate's LCP selection ratio (0..=1; `1.0` for any prefix
    /// extension).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lcp_ratio: Option<f64>,
    /// The save-skip-rule similarity (0..=1) of the best restore
    /// candidate — the metric `SKIP_SAVE_SIMILARITY_TH` compares
    /// against.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub save_sim: Option<f64>,
    /// Whether a prefilter served the request without a backend call.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_hit: Option<bool>,
    /// `leader`/`follower` for coalesced requests.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub coalesced: Option<String>,
    /// The pipeline outcome for non-successful requests.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The slot that ran the PD prefill task (PD-served requests only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prefill_slot: Option<usize>,
    /// How a big request was served: `pd` (prefill and decode on
    /// separate slots), `sticky` (served in place) or `fallback` (PD was
    /// requested but fell back to the fused path).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pd_mode: Option<String>,
    /// The PD prefill's KV save duration in ms — the handoff the decode
    /// slot restores (PD-served requests only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kv_transfer_ms: Option<f64>,
    /// The request body size in bytes (Content-Length).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_bytes: Option<u64>,
    /// The response body size in bytes (handed to the client).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response_bytes: Option<u64>,
    /// Request duration in milliseconds (until the response body is
    /// complete or the client went away).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<f64>,
    /// Proxy-side time to first token in milliseconds (streaming only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ttft_ms: Option<f64>,
    /// Backend generation rate in tokens per second (`timings`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gen_tps: Option<f64>,
    /// The prompt token count (backend `usage`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_tokens: Option<u64>,
    /// The generated token count (backend `usage`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completion_tokens: Option<u64>,
    /// Prompt tokens served from the backend's KV cache (backend `usage`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cached_tokens: Option<u64>,
    /// Proxy process CPU time during the request in ms (a per-request
    /// delta; the llama.cpp backend is a separate process and never
    /// counts toward this).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu_ms: Option<f64>,
    /// Storage bytes read by the proxy process during the request.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk_read_bytes: Option<u64>,
    /// Storage bytes written by the proxy process during the request.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk_write_bytes: Option<u64>,
    /// The proxy process's resident memory (bytes) when the request
    /// completed (a gauge, not a delta).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ram_bytes: Option<u64>,
    /// The proxy process's peak resident memory (bytes, high-water mark
    /// since process start) when the request completed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peak_ram_bytes: Option<u64>,
}

impl AccountingRecord {
    /// The dashboard-recent-request fields (and more) of one finished
    /// request's log record.
    pub fn from_record(record: &RequestLogRecord) -> Self {
        Self {
            v: 1,
            ts: record.datetime.clone(),
            method: record.method.clone(),
            uri: record.uri.clone(),
            client_ip: record.client_ip.clone(),
            tenant: record.tenant.clone(),
            status: record.status,
            model: record.model.clone(),
            stream: record.stream,
            key: record.key.clone(),
            key_full: record.key_full.clone(),
            n_words: record.n_words,
            is_big: record.is_big,
            backend: record.backend,
            slot: record.slot,
            restored: record.restored,
            restore_call: record.restore_call.map(str::to_string),
            restore_ms: record.restore_ms,
            save_ms: record.save_ms,
            restore_candidate: record.restore_candidate.clone(),
            lcp_ratio: record.lcp_ratio,
            save_sim: record.save_sim,
            cache_hit: record.cache_hit,
            coalesced: record.coalesced.map(str::to_string),
            reason: record.reason.clone(),
            prefill_slot: record.prefill_slot,
            pd_mode: record.pd_mode.map(str::to_string),
            kv_transfer_ms: record.kv_transfer_ms,
            request_bytes: record.request_bytes,
            response_bytes: record.response_bytes,
            duration_ms: record.duration_secs.map(|s| s * 1000.0),
            ttft_ms: record.ttft_ms,
            gen_tps: record.gen_tps,
            prompt_tokens: record.prompt_tokens,
            completion_tokens: record.completion_tokens,
            cached_tokens: record.cached_tokens,
            cpu_ms: record.cpu_ms,
            disk_read_bytes: record.disk_read_bytes,
            disk_write_bytes: record.disk_write_bytes,
            ram_bytes: record.ram_bytes,
            peak_ram_bytes: record.peak_ram_bytes,
        }
    }
}

/// The spool day of a record: the date part of its UTC completion
/// timestamp (`YYYY-MM-DD`; `unknown` when the record carries none).
fn day_of(record: &AccountingRecord) -> String {
    record
        .ts
        .as_deref()
        .and_then(|ts| ts.get(..10))
        .filter(|day| day.len() == 10)
        .unwrap_or("unknown")
        .to_string()
}

/// The spool file of one day: `{dir}/accounting-YYYY-MM-DD.jsonl`.
fn spool_path(dir: &Path, day: &str) -> PathBuf {
    dir.join(format!("accounting-{day}.jsonl"))
}

/// Built-in usage accounting: one compact JSONL record per finished
/// request, appended to the daily spool file by a dedicated writer thread
/// (see the module docs).
///
/// The request path only ever touches the bounded hand-off queue (one
/// `try_send`, no I/O, no mutex): a full queue drops the record (counted
/// in [`Self::dropped`] and warned about), so accounting I/O never blocks
/// or breaks request serving. The writer thread does all disk I/O,
/// batching each queue round (up to [`MAX_BATCH`] records) into one write
/// per day file; file errors are warned about (throttled) and the
/// affected records dropped — the thread never dies on I/O errors.
pub struct AccountingSpool {
    dir: PathBuf,
    queue_size: usize,
    tx: SyncSender<AccountingRecord>,
    /// The receiving end, held until [`Accounting::start`] moves it into
    /// the writer thread. A `Receiver` is `Send` but not `Sync`; behind a
    /// `Mutex` the spool stays `Send + Sync` like every other adapter.
    rx: Mutex<Option<Receiver<AccountingRecord>>>,
    dropped: Arc<AtomicU64>,
    started: AtomicBool,
    writer: Mutex<Option<JoinHandle<()>>>,
}

impl AccountingSpool {
    /// Build a spool over `dir` (created at `prepare`) with a bounded
    /// hand-off queue of `queue_size` records (must be >= 1).
    pub fn new(dir: PathBuf, queue_size: usize) -> Result<Self, String> {
        if queue_size == 0 {
            return Err("`queue_size` must be >= 1".to_string());
        }
        let (tx, rx) = mpsc::sync_channel(queue_size);
        Ok(Self {
            dir,
            queue_size,
            tx,
            rx: Mutex::new(Some(rx)),
            dropped: Arc::new(AtomicU64::new(0)),
            started: AtomicBool::new(false),
            writer: Mutex::new(None),
        })
    }

    /// The spool directory.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The bounded hand-off queue capacity.
    pub fn queue_size(&self) -> usize {
        self.queue_size
    }

    /// Records dropped since construction (full hand-off queue or a dead
    /// writer).
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// Take the writer thread's handle (tests join it to drain
    /// deterministically; the proxy never needs to — the thread ends with
    /// the process).
    pub fn take_writer(&self) -> Option<JoinHandle<()>> {
        self.writer
            .lock()
            .expect("accounting spool mutex poisoned")
            .take()
    }
}

impl Accounting for AccountingSpool {
    fn name(&self) -> &str {
        NAME
    }

    fn prepare(&self) -> Result<(), String> {
        std::fs::create_dir_all(&self.dir)
            .map_err(|e| format!("create spool dir {}: {e}", self.dir.display()))
    }

    fn record(&self, record: &RequestLogRecord) -> Result<(), String> {
        match self.tx.try_send(AccountingRecord::from_record(record)) {
            Ok(()) => Ok(()),
            // Full queue: the writer is stalled (or not started) — drop,
            // count and warn (throttled). Accounting never breaks serving,
            // so this is not an error to the caller.
            Err(mpsc::TrySendError::Full(_)) => {
                let n = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
                if n == 1 || n.is_multiple_of(1000) {
                    tracing::warn!(
                        "accounting spool queue full (capacity {}); {n} records dropped",
                        self.queue_size
                    );
                }
                Ok(())
            }
            // The writer thread is gone (it only exits when the spool is
            // dropped at process shutdown, or it panicked): same
            // best-effort handling.
            Err(mpsc::TrySendError::Disconnected(_)) => {
                let n = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
                if n == 1 {
                    tracing::warn!(
                        "accounting spool writer is gone; dropping records ({n} so far)"
                    );
                }
                Ok(())
            }
        }
    }

    fn start(&self) {
        // Idempotent: only the first call spawns the writer thread.
        if self
            .started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let Some(rx) = self
            .rx
            .lock()
            .expect("accounting spool mutex poisoned")
            .take()
        else {
            return;
        };
        let dir = self.dir.clone();
        let dropped = Arc::clone(&self.dropped);
        let handle = std::thread::Builder::new()
            .name("lpcache-accounting".to_string())
            .spawn(move || writer_loop(rx, dir, dropped))
            .expect("spawn accounting writer thread");
        *self.writer.lock().expect("accounting spool mutex poisoned") = Some(handle);
    }
}

/// Open (or create) one day's spool file in append mode.
fn open_spool_file(dir: &Path, day: &str) -> std::io::Result<File> {
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(spool_path(dir, day))
}

/// Count one write failure and warn about it (on the first, then every
/// 100th — a persistently failing disk must not flood the log).
fn note_fail(fails: &mut u64, message: &str) {
    *fails += 1;
    if *fails == 1 || (*fails).is_multiple_of(100) {
        tracing::warn!("accounting spool write failed ({fails} so far): {message}");
    }
}

/// Append one record's JSON line to `buf`, switching day files when the
/// record's day differs from the open one (flushing the previous day's
/// buffer first). A record whose day file cannot be opened is dropped
/// (counted) — the thread never dies on I/O errors.
fn push_record(
    record: &AccountingRecord,
    dir: &Path,
    open_day: &mut Option<String>,
    file: &mut Option<File>,
    buf: &mut String,
    fails: &mut u64,
) {
    let day = day_of(record);
    if open_day.as_deref() != Some(day.as_str()) {
        flush_buf(buf, file, fails);
        match open_spool_file(dir, &day) {
            Ok(f) => {
                *file = Some(f);
                *open_day = Some(day);
            }
            Err(e) => {
                *file = None;
                *open_day = None;
                note_fail(fails, &format!("open spool file in {}: {e}", dir.display()));
                return;
            }
        }
    }
    match serde_json::to_string(record) {
        Ok(line) => {
            buf.push_str(&line);
            buf.push('\n');
        }
        Err(e) => note_fail(fails, &format!("serialize accounting record: {e}")),
    }
}

/// Write `buf` to the open day file (if any) and clear it.
fn flush_buf(buf: &mut String, file: &mut Option<File>, fails: &mut u64) {
    if buf.is_empty() {
        return;
    }
    if let Some(f) = file.as_mut()
        && let Err(e) = f.write_all(buf.as_bytes())
    {
        note_fail(fails, &format!("write spool file: {e}"));
    }
    buf.clear();
}

/// The writer thread: blocks on the queue for the first record of each
/// round, drains up to `MAX_BATCH` more without blocking, and appends the
/// round as one write per day file. The thread ends when the queue closes
/// (the spool is dropped — process shutdown), reporting the drop count
/// once.
fn writer_loop(rx: Receiver<AccountingRecord>, dir: PathBuf, dropped: Arc<AtomicU64>) {
    let mut open_day: Option<String> = None;
    let mut file: Option<File> = None;
    let mut buf = String::new();
    let mut fails: u64 = 0;
    while let Ok(first) = rx.recv() {
        push_record(&first, &dir, &mut open_day, &mut file, &mut buf, &mut fails);
        let mut extra = 1usize;
        while extra < MAX_BATCH {
            match rx.try_recv() {
                Ok(rec) => {
                    extra += 1;
                    push_record(&rec, &dir, &mut open_day, &mut file, &mut buf, &mut fails);
                }
                // Empty or closed: the round is done either way (a closed
                // queue still delivers everything queued before the close).
                Err(TryRecvError::Empty) | Err(TryRecvError::Disconnected) => break,
            }
        }
        flush_buf(&mut buf, &mut file, &mut fails);
    }
    let n = dropped.load(Ordering::Relaxed);
    if n > 0 {
        tracing::warn!(
            "accounting spool stopped: {n} records were dropped (hand-off queue full or writer gone)"
        );
    }
}

// ---------------------------------------------------------------------------
// Plugin factory (configurable, dynamically loadable)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct AccountingParams {
    #[serde(default = "default_dir")]
    dir: String,
    #[serde(default = "default_queue_size")]
    queue_size: usize,
}

fn default_dir() -> String {
    DEFAULT_DIR.to_string()
}

fn default_queue_size() -> usize {
    DEFAULT_QUEUE_SIZE
}

/// Factory for the `accounting` plugin (registered by
/// [`crate::builtin::register`]).
pub struct AccountingPluginFactory;

impl PluginFactory for AccountingPluginFactory {
    fn create_accounting(
        &self,
        params: &Value,
    ) -> Result<Option<Arc<dyn Accounting>>, PluginError> {
        let AccountingParams { dir, queue_size } =
            AccountingParams::deserialize(params).map_err(|e| PluginError::BadParams {
                name: NAME.to_string(),
                message: e.to_string(),
            })?;
        if dir.trim().is_empty() {
            return Err(PluginError::BadParams {
                name: NAME.to_string(),
                message: "`dir` must not be empty".to_string(),
            });
        }
        let spool = AccountingSpool::new(PathBuf::from(dir), queue_size).map_err(|message| {
            PluginError::BadParams {
                name: NAME.to_string(),
                message,
            }
        })?;
        Ok(Some(Arc::new(spool)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// `Result::expect` needs `T: Debug`; the accounting trait objects are
    /// not `Debug`, so these match instead (mirrors `request_log::tests`).
    fn ok_of<R, E: std::fmt::Display>(r: Result<R, E>) -> R {
        match r {
            Ok(v) => v,
            Err(e) => panic!("expected Ok: {e}"),
        }
    }

    fn err_of<R, E: std::fmt::Display>(r: Result<R, E>) -> E {
        match r {
            Err(e) => e,
            Ok(_) => panic!("expected an error"),
        }
    }

    /// A fully populated record (the fields the plugin does not carry are
    /// `None` via `Default`).
    fn record() -> RequestLogRecord {
        RequestLogRecord {
            datetime: Some("2026-01-01T00:00:00.000Z".to_string()),
            method: Some("POST".to_string()),
            uri: Some("/v1/chat/completions".to_string()),
            client_ip: Some("127.0.0.1:54321".to_string()),
            status: Some(200),
            model: Some("m1".to_string()),
            stream: Some(false),
            key: Some("abcdef0123456789".to_string()),
            key_full: Some(
                "abcdef012345678900112233445566778899aabbccddeeff0011223344556677".to_string(),
            ),
            n_words: Some(120),
            is_big: Some(false),
            backend: Some(0),
            slot: Some(1),
            restored: Some(true),
            restore_call: Some("ok"),
            restore_ms: Some(12.5),
            save_ms: Some(8.0),
            restore_candidate: Some("abcdef0123456789".to_string()),
            lcp_ratio: Some(1.0),
            save_sim: Some(0.9),
            cache_hit: Some(false),
            coalesced: Some("leader"),
            prefill_slot: Some(2),
            pd_mode: Some("sticky"),
            kv_transfer_ms: Some(3.5),
            request_bytes: Some(42),
            response_bytes: Some(17),
            duration_secs: Some(1.5),
            ttft_ms: Some(312.4),
            gen_tps: Some(42.0),
            prompt_tokens: Some(10),
            completion_tokens: Some(5),
            cached_tokens: Some(8),
            cpu_ms: Some(1.25),
            disk_read_bytes: Some(4096),
            disk_write_bytes: Some(2048),
            ram_bytes: Some(123_456_789),
            peak_ram_bytes: Some(234_567_890),
            ..Default::default()
        }
    }

    /// A spool in `<tempdir>/spool`, prepared and started.
    fn spool_in(td: &tempfile::TempDir) -> AccountingSpool {
        spool_in_with_capacity(td, 16)
    }

    /// Like [`spool_in`], but with an explicit queue capacity.
    fn spool_in_with_capacity(td: &tempfile::TempDir, capacity: usize) -> AccountingSpool {
        let spool = AccountingSpool::new(td.path().join("spool"), capacity).expect("spool");
        ok_of(spool.prepare());
        spool.start();
        spool
    }

    /// Drain deterministically: take the writer handle, drop the spool
    /// (closing the queue) and join the thread.
    fn drain(spool: AccountingSpool) {
        let writer = spool.take_writer().expect("writer started");
        drop(spool);
        writer.join().expect("writer thread");
    }

    fn spool_lines(td: &tempfile::TempDir, day: &str) -> Vec<Value> {
        let path = td
            .path()
            .join("spool")
            .join(format!("accounting-{day}.jsonl"));
        let content = std::fs::read_to_string(&path).unwrap_or_default();
        content
            .lines()
            .map(|line| serde_json::from_str(line).expect("json line"))
            .collect()
    }

    #[test]
    fn record_writes_one_json_line_per_request() {
        let td = tempfile::tempdir().expect("tempdir");
        let spool = spool_in(&td);
        ok_of(Accounting::record(&spool, &record()));
        drain(spool);
        // The writer flushed on the queue close; read the day's file.
        let path = td.path().join("spool").join("accounting-2026-01-01.jsonl");
        let content = std::fs::read_to_string(&path).expect("spool file");
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(lines.len(), 1, "one JSON line per request: {content}");
        let v: Value = serde_json::from_str(lines[0]).expect("json");
        assert_eq!(v["v"], 1);
        assert_eq!(v["ts"], "2026-01-01T00:00:00.000Z");
        assert_eq!(v["method"], "POST");
        assert_eq!(v["uri"], "/v1/chat/completions");
        assert_eq!(v["client_ip"], "127.0.0.1:54321");
        assert_eq!(v["status"], 200);
        assert_eq!(v["model"], "m1");
        assert_eq!(v["stream"], false);
        assert_eq!(v["key"], "abcdef0123456789");
        assert_eq!(v["backend"], 0);
        assert_eq!(v["slot"], 1);
        assert_eq!(v["restored"], true);
        assert_eq!(v["restore_call"], "ok");
        assert_eq!(v["restore_ms"], 12.5);
        assert_eq!(v["save_ms"], 8.0);
        assert_eq!(v["restore_candidate"], "abcdef0123456789");
        assert_eq!(v["lcp_ratio"], 1.0);
        assert_eq!(v["save_sim"], 0.9);
        assert_eq!(v["cache_hit"], false);
        assert_eq!(v["coalesced"], "leader");
        assert_eq!(v["prefill_slot"], 2);
        assert_eq!(v["pd_mode"], "sticky");
        assert_eq!(v["kv_transfer_ms"], 3.5);
        assert_eq!(v["request_bytes"], 42);
        assert_eq!(v["response_bytes"], 17);
        assert_eq!(v["duration_ms"], 1500.0, "duration_secs * 1000");
        assert_eq!(v["ttft_ms"], 312.4);
        assert_eq!(v["gen_tps"], 42.0);
        assert_eq!(v["prompt_tokens"], 10);
        assert_eq!(v["completion_tokens"], 5);
        assert_eq!(v["cached_tokens"], 8);
        assert_eq!(v["cpu_ms"], 1.25);
        assert_eq!(v["disk_read_bytes"], 4096);
        assert_eq!(v["disk_write_bytes"], 2048);
        assert_eq!(v["ram_bytes"], 123456789);
        assert_eq!(v["peak_ram_bytes"], 234567890);
        // The fields the record did not carry are omitted.
        assert!(v.get("reason").is_none());
    }

    #[test]
    fn daily_files_split_by_record_day() {
        let td = tempfile::tempdir().expect("tempdir");
        let spool = spool_in(&td);
        let mut a = record();
        a.datetime = Some("2026-01-01T23:59:59.000Z".to_string());
        let mut b = record();
        b.datetime = Some("2026-01-02T00:00:01.000Z".to_string());
        ok_of(Accounting::record(&spool, &a));
        ok_of(Accounting::record(&spool, &b));
        drain(spool);
        let day1 = spool_lines(&td, "2026-01-01");
        let day2 = spool_lines(&td, "2026-01-02");
        assert_eq!(day1.len(), 1, "first day: one record");
        assert_eq!(day2.len(), 1, "second day: one record");
        assert_eq!(day1[0]["ts"], "2026-01-01T23:59:59.000Z");
        assert_eq!(day2[0]["ts"], "2026-01-02T00:00:01.000Z");
        assert!(
            !td.path()
                .join("spool")
                .join("accounting-2026-01-03.jsonl")
                .exists(),
            "no file for a day without records"
        );
    }

    #[test]
    fn full_queue_drops_and_counts_without_blocking() {
        let td = tempfile::tempdir().expect("tempdir");
        // Not started: nobody drains the queue, so capacity 2 buffers two
        // records and the rest drop (counted) — `record` never blocks and
        // never errors.
        let spool = AccountingSpool::new(td.path().join("spool"), 2).expect("spool");
        for _ in 0..5 {
            ok_of(Accounting::record(&spool, &record()));
        }
        assert_eq!(spool.dropped(), 3, "3 of 5 dropped (capacity 2)");
        assert_eq!(spool.queue_size(), 2);
    }

    #[test]
    fn prepare_creates_spool_dir() {
        let td = tempfile::tempdir().expect("tempdir");
        let dir = td.path().join("nested").join("spool");
        let spool = AccountingSpool::new(dir.clone(), 8).expect("spool");
        ok_of(Accounting::prepare(&spool));
        assert!(dir.is_dir(), "spool dir created");
        // Idempotent: preparing again keeps the dir (and any spool files).
        ok_of(Accounting::prepare(&spool));
        assert!(dir.is_dir());
    }

    #[test]
    fn writer_batches_all_records() {
        let td = tempfile::tempdir().expect("tempdir");
        // Capacity 512 > 300 records: the producer cannot outrun the
        // writer into drops, so every record must land across several
        // rounds (batching never loses records).
        let spool = spool_in_with_capacity(&td, 512);
        for _ in 0..300 {
            ok_of(Accounting::record(&spool, &record()));
        }
        drain(spool);
        assert_eq!(spool_lines(&td, "2026-01-01").len(), 300);
    }

    #[test]
    fn missing_fields_omit_and_unknown_day() {
        let td = tempfile::tempdir().expect("tempdir");
        let spool = spool_in(&td);
        // A record without a timestamp: the line omits the missing fields
        // and lands in the `unknown` day file.
        let bare = RequestLogRecord {
            method: Some("GET".to_string()),
            status: Some(200),
            ..Default::default()
        };
        ok_of(Accounting::record(&spool, &bare));
        drain(spool);
        let lines = spool_lines(&td, "unknown");
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0]["v"], 1);
        assert_eq!(lines[0]["method"], "GET");
        assert_eq!(lines[0]["status"], 200);
        assert!(lines[0].get("ts").is_none());
        assert!(lines[0].get("model").is_none());
        assert!(lines[0].get("prompt_tokens").is_none());
        // The KV/PD/resource fields are omitted too when not carried.
        assert!(lines[0].get("restore_call").is_none());
        assert!(lines[0].get("restored").is_none());
        assert!(lines[0].get("pd_mode").is_none());
        assert!(lines[0].get("cpu_ms").is_none());
    }

    #[test]
    fn new_rejects_zero_queue_size() {
        let td = tempfile::tempdir().expect("tempdir");
        let err = err_of(AccountingSpool::new(td.path().join("spool"), 0));
        assert!(err.contains("queue_size"), "{err}");
    }

    #[test]
    fn factory_applies_params_and_defaults() {
        let factory = AccountingPluginFactory;
        // Defaults: no params -> `accounting` dir, default queue size.
        let a = ok_of(factory.create_accounting(&json!({}))).expect("accounting adapter");
        assert_eq!(a.name(), NAME);
        // Explicit params are applied (the spool writes where told).
        let td = tempfile::tempdir().expect("tempdir");
        let dir = td.path().join("custom-spool");
        let a = ok_of(factory.create_accounting(&json!({
            "dir": dir.to_string_lossy(),
            "queue_size": 7
        })))
        .expect("accounting adapter");
        ok_of(a.prepare());
        ok_of(a.record(&record()));
        // Started manually (the factory does not start): the writer
        // thread drains after the spool is dropped.
        a.start();
        a.start(); // idempotent — no second thread
        // Blank dir / zero queue size / wrong-typed params are BadParams.
        assert!(matches!(
            factory.create_accounting(&json!({ "dir": "   " })),
            Err(PluginError::BadParams { .. })
        ));
        assert!(matches!(
            factory.create_accounting(&json!({ "queue_size": 0 })),
            Err(PluginError::BadParams { .. })
        ));
        assert!(matches!(
            factory.create_accounting(&json!({ "queue_size": "big" })),
            Err(PluginError::BadParams { .. })
        ));
        // Other adapter kinds: the factory provides none of them.
        assert!(ok_of(factory.create_prefilter(&json!({}))).is_none());
        assert!(ok_of(factory.create_request_logger(&json!({}))).is_none());
        assert!(ok_of(factory.create_payload_logger(&json!({}))).is_none());
        assert!(ok_of(factory.create_dashboard(&json!({}))).is_none());
        assert!(ok_of(factory.create_backend(&json!({}))).is_none());
    }
}
