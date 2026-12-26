//! The background stream-reader task: pumps the upstream SSE chunks
//! through the per-request bounded channel into the HTTP response body,
//! observes them for the request log (ttft + the backend
//! `usage`/`timings`), shares them with the coalesced group's followers,
//! and — in its "finally" — runs the KV save stage (save_after + meta
//! write, gated on the backend's `kv_cache` flag and the save-skip
//! rules), releases the slot, stores the aggregated completion in the
//! result cache (when it opts into caching streaming results) and
//! finishes the coalesced flight.
//!
//! Client-disconnect handling: the response body carries a oneshot
//! sender; when the client drops its connection to the proxy, hyper
//! drops the body, which drops the sender and wakes the reader. The
//! reader then drops the upstream stream *immediately* (aborting the
//! in-flight request to llama-server — the backend has no cancel
//! endpoint, so the closed TCP connection is the cancellation) before
//! running the cleanup.

use super::kv::prune_cache;
use super::logging::{PerfInner, process_sse_perf};
use super::respond::short16;
use super::sse::sse_to_completion;
use crate::coalesce::{Flight, SharedOutcome, SingleFlight};
use crate::config::Config;
use crate::hashing;
use crate::meta_store::MetaStore;
use crate::slot_manager::{GSlot, SlotGuard, SlotManager};
use bytes::Bytes;
use futures::StreamExt;
use lpcache_plugins::{BackendError, ResultStore, StreamChat};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::sync::mpsc;

/// Everything the background stream reader needs, owned up front (the
/// task outlives the handler future): the slot + its guard, the upstream
/// stream, the disconnect wake-up and the response channel, the shared
/// state handles, the request's cache-key context, the result store, the
/// coalesced flight and the request-log cells.
pub(super) struct StreamReaderArgs {
    /// The slot the stream runs on.
    pub g: GSlot,
    /// The held slot guard — the reader's finally releases it.
    pub guard: SlotGuard,
    /// The upstream chat-stream response (200-verified by the caller;
    /// the reader pumps `sc.stream`).
    pub sc: StreamChat,
    /// Wakes the reader when the client drops the response body.
    pub client_gone_rx: tokio::sync::oneshot::Receiver<()>,
    /// The bounded channel feeding the HTTP response body.
    pub tx: mpsc::Sender<Result<Bytes, std::io::Error>>,
    pub sm: Arc<SlotManager>,
    pub cfg: Arc<Config>,
    pub sf: Arc<SingleFlight>,
    pub meta_store: Arc<MetaStore>,
    /// The request's cache key.
    pub key: String,
    /// The concatenated message contents (the meta file's prefix).
    pub prefix: String,
    /// The request's block hashes.
    pub blocks: Vec<String>,
    /// The backend model id the meta file records.
    pub backend_model_id: String,
    /// The lowercase model id the KV files are addressed by.
    pub kv_model: String,
    /// The model name the client asked for (echoed in the cached
    /// completion).
    pub client_model: String,
    /// The result store (set when the prefilter plugin is backed by
    /// one): a fully-streamed result is stored there when the store
    /// opts into caching streaming results.
    pub result_store: Option<Arc<dyn ResultStore>>,
    /// The coalesced group's flight (when coalescing is active): every
    /// SSE chunk is shared with the group's followers and the flight is
    /// finished when the stream ends.
    pub flight: Option<(String, Arc<Flight>)>,
    /// Request log: shared performance state (the reader fills in ttft
    /// + the backend `usage`/`timings` as the chunks arrive).
    pub perf: Option<Arc<Mutex<PerfInner>>>,
    /// Request log: shared save-duration cell — the reader's "finally"
    /// save runs after the response has started, so the request log
    /// reads the cell when the body completes.
    pub save_ms: Arc<Mutex<Option<f64>>>,
    /// Whether the post-request save is skipped (`SKIP_SAVE_ON_SELF_RESTORE`
    /// / `SKIP_SAVE_SIMILARITY_TH` — evaluated by the caller before the
    /// guard moves into the task).
    pub skip_save: bool,
    /// The `kv_save_skipped` log reason for the skip.
    pub skip_reason: String,
}

/// The background stream reader (spawned by the pipeline; see the module
/// docs for the disconnect and cleanup contract).
pub(super) async fn stream_reader(args: StreamReaderArgs) {
    let StreamReaderArgs {
        g,
        guard,
        sc,
        mut client_gone_rx,
        tx,
        sm,
        cfg,
        sf,
        meta_store,
        key: key2,
        prefix: prefix2,
        blocks: blocks2,
        backend_model_id: model_id2,
        kv_model: kv_model2,
        client_model: client_model2,
        result_store: result_store2,
        flight,
        perf,
        save_ms: save_ms_cell,
        skip_save,
        skip_reason,
    } = args;
    let mut s = sc.stream;
    let mut client_gone = false;
    // Full SSE bytes (for the result cache when enabled).
    let mut sse_all: Vec<u8> = Vec::new();
    let stream_t0 = Instant::now();
    let mut ttft_ms: Option<f64> = None;
    // Line buffer for SSE perf extraction (a chunk may split a
    // `data:` line; the remainder waits for the next chunk).
    let mut perf_buf = String::new();
    loop {
        tokio::select! {
            _ = &mut client_gone_rx => {
                // the client dropped its connection to the proxy
                // -> stop pumping and abort the upstream request
                tracing::warn!(
                    "stream_reader_client_gone g={g} key={} (aborting upstream request)",
                    short16(&key2)
                );
                client_gone = true;
                break;
            }
            chunk = s.next() => match chunk {
                None => break,
                Some(Ok(bytes)) if !bytes.is_empty() => {
                    sse_all.extend_from_slice(&bytes);
                    if let Some((_, f)) = &flight {
                        f.append_sse(&bytes);
                    }
                    if let Some(perf) = &perf {
                        if ttft_ms.is_none() {
                            ttft_ms =
                                Some(stream_t0.elapsed().as_secs_f64() * 1000.0);
                            if let Ok(mut pi) = perf.lock() {
                                pi.ttft_ms = ttft_ms;
                            }
                        }
                        perf_buf
                            .push_str(&String::from_utf8_lossy(&bytes));
                        process_sse_perf(&mut perf_buf, perf);
                    }
                    if tx.send(Ok(bytes)).await.is_err() {
                        // client went away (body dropped) -> stop
                        // pumping; still clean up
                        tracing::warn!(
                            "stream_reader_client_gone g={g} key={}",
                            short16(&key2)
                        );
                        client_gone = true;
                        break;
                    }
                }
                Some(Ok(_)) => {}
                Some(Err(e)) => {
                    tracing::warn!(
                        "stream_reader_error g={g} key={}: {e}",
                        short16(&key2)
                    );
                    break;
                }
            },
        }
    }
    if client_gone {
        // Abort the request to llama-server now: dropping the
        // stream closes the upstream TCP connection; the backend
        // frees its slot when it notices the closed connection.
        // The cleanup below (save + meta + release) still runs.
        drop(s);
    }
    // Per-backend `kv_cache` flag: a backend without slot-save
    // support must never be asked to save, and no meta file is
    // written (it could not be loaded back by this backend
    // anyway) — the same gating as the non-streaming save sites.
    let ok = if cfg.backends[g.be].kv_cache && skip_save {
        // `SKIP_SAVE_ON_SELF_RESTORE` / `SKIP_SAVE_SIMILARITY_TH`:
        // the request just restored its own key (the KV file
        // already holds this key's state) or a nearly identical
        // candidate (the new KV adds little beyond it) — skip
        // the redundant save + meta write; the slot bookkeeping
        // still runs.
        sm.report_success(g);
        sm.mark_used(g);
        tracing::info!(
            "kv_save_skipped g={g} key={} reason={skip_reason}",
            short16(&key2)
        );
        prune_cache(&cfg, &meta_store);
        false
    } else if cfg.backends[g.be].kv_cache {
        match sm.save_after(g, &key2, &kv_model2).await {
            Ok(out) => {
                sm.report_success(g);
                // Request log: the total duration of the
                // action=save API calls (the backend may still
                // have rejected the save with a 500).
                if let Ok(mut s) = save_ms_cell.lock() {
                    *s = Some(out.call_ms);
                }
                out.ok
            }
            Err(e) => {
                tracing::warn!("save_after_exception g={g} key={}: {e}", short16(&key2));
                if matches!(e, BackendError::Other(_)) {
                    sm.report_failure(g);
                }
                sm.mark_used(g);
                false
            }
        }
    } else {
        sm.report_success(g);
        // No save happens for this backend, so stamp `last_used`
        // here — otherwise its slots stay "never used" and the
        // free-tier pick pins all traffic to the first one.
        sm.mark_used(g);
        tracing::info!(
            "kv_save_skipped g={g} key={} reason=backend_kv_cache_disabled",
            short16(&key2)
        );
        false
    };
    if cfg.backends[g.be].kv_cache && !skip_save {
        // Save stage (streaming): same write-through as the
        // non-streaming path — the meta file is written, then
        // mirrored in the in-memory store; the slot is tagged
        // only when the backend save actually landed (a 500
        // leaves the slot's `last_kv` untouched, like
        // `save_after` does).
        let meta = hashing::meta_for(&key2, &prefix2, &blocks2, cfg.words_per_block, &model_id2);
        if let Err(e) = hashing::write_meta_meta(&cfg.meta_dir, &meta) {
            tracing::warn!("write_meta_exception key={}: {e}", short16(&key2));
        } else {
            meta_store.insert(meta);
            if ok {
                meta_store.set_slot(g, &key2);
            }
            prune_cache(&cfg, &meta_store);
        }
    }
    sm.release(guard);
    tracing::info!("stream_reader_done g={g} key={} saved={ok}", short16(&key2));
    // Result cache: a fully-streamed (not client-aborted) result
    // is aggregated into a non-streaming completion and stored,
    // so a later same-key request — streaming or not — can be
    // served from the cache.
    if !client_gone
        && let Some(store) = &result_store2
        && store.caches_streaming()
    {
        let completion = sse_to_completion(&sse_all, &client_model2);
        if let Err(e) = store.store(&model_id2, &key2, 200, &completion) {
            tracing::warn!("result_cache_store_fail key={}: {e}", short16(&key2));
        }
    }
    // Finish the coalesced group: followers receive the full
    // stream (whatever was produced before the client went away
    // or the upstream ended).
    if let Some((fk, f)) = &flight {
        let full = f.sse_bytes();
        f.finish(SharedOutcome::Sse(full));
        sf.forget(fk);
    }
    // tx is dropped here -> the response stream ends
}
