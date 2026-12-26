//! KV-cache side effects of the request pipeline: the big-request
//! `save_after` + meta write ([`save_big`]), the post-request save-skip
//! rules (`SKIP_SAVE_ON_SELF_RESTORE` / `SKIP_SAVE_SIMILARITY_TH`), the
//! restore LRU touch and stale-meta cleanup, the bounded LRU prune, and
//! the startup meta-dir cleanup (corrupt metas + optional orphan KV
//! files).

use super::AppState;
use super::respond::{json_error, short16};
use crate::coalesce::SharedOutcome;
use crate::config::Config;
use crate::hashing;
use crate::meta_store::MetaStore;
use crate::slot_manager::{GSlot, SaveOutcome, SlotGuard};
use axum::response::Response;
use lpcache_plugins::{BackendError, RestoreOutcome};
use serde_json::json;
use std::path::Path;

/// `SKIP_SAVE_ON_SELF_RESTORE`: whether this request's post-request KV save
/// can be skipped — true only when the request *successfully restored its
/// own key*: the LCP candidate equals the request key, the outcome is
/// `Restored`, and either the `action=restore` API call actually ran and
/// loaded the file (cold — the 200 response proves the KV file's presence
/// and contents) or the acquire was the no-op "already running" warm
/// variant and the key's meta file is still on disk (a pruned or deleted
/// meta file makes the save re-write the pair — heal). The KV file then
/// already holds this key's state and `touch_restored_meta` refreshed its
/// mtime, so re-saving would only rewrite the same key with this request's
/// fresh completion (growing the file every round). This is key *equality*,
/// not `lcp_ratio == 1.0`: a ratio-1.0 *prefix* match (a multi-turn
/// extension) is not a self-restore and must save — that save is what
/// extends the cache chain. `Rejected`/`Failed` restores always save (the
/// save heals a missing/corrupt file).
pub(super) fn skip_save_for_self_restore(
    enabled: bool,
    guard: &SlotGuard,
    restore_key: &Option<String>,
    key: &str,
    backend_model_id: &str,
    meta_dir: &Path,
) -> bool {
    enabled
        && guard.restored == Some(RestoreOutcome::Restored)
        && restore_key.as_deref() == Some(key)
        // A cold restore call re-verified the file (its 200 loaded it); a
        // warm no-op did not, so trust the file only while the meta is
        // still on disk (the stat runs only for warm self-restores).
        && (guard.restore_call || hashing::meta_exists(meta_dir, backend_model_id, key))
}

/// `SKIP_SAVE_SIMILARITY_TH`: whether this request's post-request KV save
/// can be skipped because its KV would add little beyond the restore
/// candidate it just restored from — true only when the threshold is
/// enabled (`> 0`), a restore candidate was picked, the restore
/// *succeeded*, and the candidate's shared block prefix covers at least
/// `th` of the request's own blocks (the block similarity,
/// `hashing::block_similarity(lcp, len(request blocks))`). The skip covers
/// the `action=save` API call and the meta write (the two are always a
/// pair — a meta without its KV file just triggers rejected restores).
/// `Rejected`/`Failed` restores always save (the save heals the chain),
/// and a request with no candidate saves (the first key of a chain must
/// always be cached). A self-restore (candidate == own key) has
/// similarity `1.0`, so it is skipped by this rule too for any
/// `0 < th < 1` (consistent with `SKIP_SAVE_ON_SELF_RESTORE`; either rule
/// may fire — they are independent OR'd conditions).
pub(super) fn skip_save_on_high_similarity(
    th: f64,
    guard: &SlotGuard,
    restore_key: &Option<String>,
    restore_lcp: Option<usize>,
    blocks: &[String],
) -> bool {
    th > 0.0
        && restore_key.is_some()
        && guard.restored == Some(RestoreOutcome::Restored)
        && restore_lcp.is_some_and(|lcp| hashing::block_similarity(lcp, blocks.len()) >= th)
}

/// The `kv_save_skipped` log reason for a skipped post-request save:
/// `self_restore` for the self-restore rule, otherwise
/// `high_similarity sim=… candidate=…` with the block similarity to the
/// restore candidate (the rule that fired — `skip_self` is checked first).
pub(super) fn kv_skip_reason(
    skip_self: bool,
    restore_lcp: Option<usize>,
    blocks: &[String],
    restore_key: &Option<String>,
) -> String {
    if skip_self {
        return "self_restore".to_string();
    }
    format!(
        "high_similarity sim={:.3} candidate={}",
        restore_lcp
            .map(|l| hashing::block_similarity(l, blocks.len()))
            .unwrap_or(0.0),
        restore_key.as_ref().map(|k| short16(k)).unwrap_or_default()
    )
}

/// LRU bookkeeping: a successful restore counts as a "use" of the cached
/// entry — bump its meta-file timestamp (see [`hashing::touch_meta`]).
/// Without this, a just-restored entry could be evicted by this very
/// request's post-save prune (README: pruning is by last save/restore
/// time). A meta file that a concurrent prune already removed is a no-op
/// with a warning.
///
/// The in-memory meta mirror is updated at the same events (see the
/// `meta_store` module): a successful restore bumps the entry's
/// in-memory timestamp and tags the slot with the key (the slot is
/// believed to run it now — the same belief as the slot manager's
/// `last_kv`); a failed or rejected restore cleared that `last_kv`, so
/// the slot's tag is dropped (the key's entry may survive — it can still
/// be restored onto another slot; only the *tag* is gone).
pub(super) fn touch_restored_meta(
    state: &AppState,
    guard: &SlotGuard,
    restore_key: &Option<String>,
    backend_model_id: &str,
) {
    if guard.restored == Some(RestoreOutcome::Restored)
        && let Some(rk) = restore_key
    {
        hashing::touch_meta(&state.config.meta_dir, backend_model_id, rk);
        state.meta_store.touch(rk);
        state.meta_store.set_slot(guard.slot, rk);
    } else if matches!(
        guard.restored,
        Some(RestoreOutcome::Failed) | Some(RestoreOutcome::Rejected)
    ) {
        state.meta_store.clear_slot(guard.slot);
    }
}

/// Stale-meta cleanup: a *rejected* restore (HTTP 400) means the backend
/// could not load the KV file (missing, corrupt, or too big for the slot
/// context). When the file is absent from every slot-save dir this host
/// can see, the meta entry can never be restored again: remove it so the
/// next matching request stops retrying a doomed restore (each retry
/// logs an error on the backend, e.g. `llama_state_seq_load_file: failed
/// to open ...`). If any visible dir still holds the file — or no dir is
/// visible locally (remote backend) — keep the meta: the 400 may be
/// transient for that one backend ("no available space in KV cache"), and
/// meta files are not backend-specific, so in a multi-backend setup the
/// file may live in another backend's dir.
pub(super) fn remove_stale_meta(
    state: &AppState,
    guard: &SlotGuard,
    restore_key: &Option<String>,
    backend_model_id: &str,
) {
    if guard.restored == Some(RestoreOutcome::Rejected)
        && let Some(rk) = restore_key
    {
        let dirs: Vec<&std::path::Path> = state
            .config
            .slot_save_dirs()
            .into_iter()
            .filter(|d| d.is_dir())
            .collect();
        if dirs.is_empty() {
            // Backend storage not visible from this host: can't verify
            // the file is gone — keep the meta (status quo).
            return;
        }
        // The meta file is found under its model-prefixed name (or the
        // legacy bare name of a pre-model-prefix write, see
        // `hashing::locate_meta`); the KV file is addressed by its
        // model-prefixed name ({lowercase(model_id)}_{key}; the model id
        // from the restore key's meta file) — or, for caches saved before
        // the prefix, by the legacy bare name.
        let meta_path = hashing::locate_meta(&state.config.meta_dir, backend_model_id, rk);
        let meta_model_id = meta_path.as_deref().and_then(|p| {
            std::fs::read_to_string(p)
                .ok()
                .and_then(|txt| serde_json::from_str::<hashing::Meta>(&txt).ok())
                .map(|m| m.model_id)
        });
        if dirs.iter().any(|d| {
            d.join(rk).is_file()
                || meta_model_id
                    .as_deref()
                    .filter(|m| !m.is_empty())
                    .is_some_and(|m| d.join(hashing::kv_basename(m, rk)).is_file())
        }) {
            // The file still exists somewhere (or the 400 was "no
            // available space"): it may still restore — keep the meta.
            return;
        }
        let Some(path) = meta_path else {
            // A concurrent prune already removed it: nothing to do.
            tracing::debug!("stale_meta_missing key={} (already pruned)", short16(rk));
            return;
        };
        match std::fs::remove_file(&path) {
            Ok(()) => {
                tracing::warn!(
                    "stale_meta_removed key={} (restore rejected; KV file missing from all slot-save dirs)",
                    short16(rk)
                );
                // Mirror the removal in the in-memory meta store.
                state.meta_store.remove(rk);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                tracing::debug!("stale_meta_missing key={} (already pruned)", short16(rk));
            }
            Err(e) => tracing::warn!("stale_meta_remove_fail key={}: {e}", short16(rk)),
        }
    }
}

/// Runs the big-request `save_after` + `write_meta` sequence.
///
/// Returns the save outcome on success (whether the backend accepted the
/// save, plus the total duration of the `action=save` API calls), or a 500
/// response (plus its shared coalescing outcome) when either step fails
/// (mirrors the Python `try / except` around `sm.save_after` +
/// `hs.write_meta`, which bubbles up to the outer 500 handler).
pub(super) async fn save_big(
    state: &AppState,
    g: GSlot,
    key: &str,
    prefix: &str,
    blocks: &[String],
    backend_model_id: &str,
    kv_model: &str,
) -> Result<SaveOutcome, Box<(Response, SharedOutcome)>> {
    let out = state.sm.save_after(g, key, kv_model).await.map_err(|e| {
        if matches!(e, BackendError::Other(_)) {
            tracing::warn!("save_error g={g} key={}: {e}", short16(key));
            state.sm.report_failure(g);
        }
        state.sm.mark_used(g);
        let msg = e.to_string();
        Box::new((
            json_error(500, msg.clone()),
            SharedOutcome::Json(500, json!({ "error": msg })),
        ))
    })?;
    // Save stage: the meta file is written atomically, then the SAME
    // value is mirrored in the in-memory meta store (write-through —
    // the store never holds an entry the disk does not have) and the
    // slot is tagged with the key (the slot now runs exactly this KV).
    let meta = hashing::meta_for(
        key,
        prefix,
        blocks,
        state.config.words_per_block,
        backend_model_id,
    );
    hashing::write_meta_meta(&state.config.meta_dir, &meta).map_err(|e| {
        let msg = e.to_string();
        Box::new((
            json_error(500, msg.clone()),
            SharedOutcome::Json(500, json!({ "error": msg })),
        ))
    })?;
    state.meta_store.insert(meta);
    state.meta_store.set_slot(g, key);
    prune_cache(&state.config, &state.meta_store);
    tracing::info!(
        "kv_saved g={g} key={} ok={} save_ms={:.1}",
        short16(key),
        out.ok,
        out.call_ms
    );
    Ok(out)
}

/// Bounded LRU cache pruning (deviation from Python, which never prunes).
///
/// After a successful save: if `META_DIR` holds more than `meta_max` meta
/// files, the oldest ones are removed — together with the KV files that
/// bear the model-prefixed name `{lowercase(model_id)}_{key}` (the model
/// id from the pruned meta file) in the configured `--slot-save-path`
/// directories (per-backend `slot_save_path` entries, or `SLOT_SAVE_PATH`
/// for the single-backend fallback). A missing prefixed file falls back
/// to removing the legacy bare `{key}` file (caches saved before the
/// model prefix self-heal). Pruning only ever deletes files, and a later
/// restore of a pruned key simply fails and falls back to a full prefill.
pub(super) fn prune_cache(config: &Config, store: &MetaStore) {
    if config.meta_max == 0 {
        return;
    }
    let pruned = hashing::prune_meta(&config.meta_dir, config.meta_max);
    if pruned.is_empty() {
        return;
    }
    let dirs = config.slot_save_dirs();
    for (key, model_id) in &pruned {
        hashing::remove_kv_files(&dirs, key, model_id);
        // Mirror the meta-file removal in the in-memory store (drops the
        // entry and any slot tag pointing at the pruned key).
        store.remove(key);
    }
}

/// Startup scan of `META_DIR` (see [`hashing::clean_corrupt_meta`]): the
/// corrupt `.meta.json` files are always removed; their orphan KV files
/// are removed as well only when `STARTUP_CLEANUP_KV` is enabled — with a
/// corrupt meta the `model_id` is unrecoverable, so the KV names are
/// matched by key suffix (see [`remove_orphan_kv`]). Called once at
/// startup, before the listener binds (no concurrent proxy writers yet),
/// and from the e2e tests. Returns the number of corrupt meta files and
/// KV files removed.
pub fn startup_meta_cleanup(config: &Config) -> (usize, usize) {
    let keys = hashing::clean_corrupt_meta(&config.meta_dir);
    if keys.is_empty() {
        return (0, 0);
    }
    let kv_removed = if config.startup_cleanup_kv {
        remove_orphan_kv(&config.slot_save_dirs(), &keys)
    } else {
        0
    };
    if config.startup_cleanup_kv {
        tracing::info!(
            "startup_meta_cleanup removed_corrupt={} kv_removed={kv_removed}",
            keys.len()
        );
    } else {
        tracing::info!(
            "startup_meta_cleanup removed_corrupt={} (orphan KV files left \
             in place; set STARTUP_CLEANUP_KV=true to remove them)",
            keys.len()
        );
    }
    (keys.len(), kv_removed)
}

/// Remove the orphan KV files of `keys` in `dirs`: the legacy bare
/// `{dir}/{key}` file plus any file whose name ends in `_{key}` (the
/// model-prefixed `{lowercase(model_id)}_{key}` form — when the meta file
/// is corrupt the model id is unrecoverable, so the key suffix is matched;
/// cache keys are 64-hex sha256, so a suffix match can only ever hit the
/// key's own files). A missing dir or file is normal (the KV file may live
/// in only some of the slot-save dirs, or in none when no dir is
/// configured). Returns the number of files removed.
pub fn remove_orphan_kv(dirs: &[&Path], keys: &[String]) -> usize {
    let mut removed = 0usize;
    for key in keys {
        for dir in dirs {
            // The legacy bare name (caches saved before the model prefix).
            if std::fs::remove_file(dir.join(key)).is_ok() {
                removed += 1;
            }
            // The model-prefixed form, matched by key suffix.
            let suffix = format!("_{key}");
            let rd = match std::fs::read_dir(dir) {
                Ok(rd) => rd,
                Err(e) => {
                    tracing::debug!(
                        "remove_orphan_kv read_dir failed dir={}: {e}",
                        dir.display()
                    );
                    continue;
                }
            };
            for entry in rd.flatten() {
                if entry.file_name().to_string_lossy().ends_with(&suffix)
                    && std::fs::remove_file(entry.path()).is_ok()
                {
                    removed += 1;
                }
            }
        }
    }
    removed
}
