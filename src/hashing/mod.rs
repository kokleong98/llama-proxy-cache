//! Hashing + meta files (port of `hashing.py`).
//!
//! - `raw_prefix`: message contents (no roles) joined by a double newline.
//! - Words: `\w+` on the lowercased text (letters, digits, underscore;
//!   Unicode aware, like Python's `\w` on `str`).
//! - Blocks: chunks of `wpb` words, each SHA256-hashed.
//! - Cache key: `sha256(model_id + "\n" + raw_prefix)`.
//! - Meta files: `{lowercase(model_id)}_{key}.meta.json` in META_DIR
//!   (mirroring the KV cache filename, see `kv_basename`) containing
//!   `key`, `model_id`, `prefix_len`, `wpb`, `blocks`, `timestamp`,
//!   `pinned` (operator pin — excluded from every cleanup path; see
//!   `Meta::pinned`).
//!   Pre-model-prefix writes used the legacy bare `{key}.meta.json`
//!   name; those are still read (`locate_meta`) and migrated on the next
//!   write (`write_meta_atomic`).
//!
//! ## Module layout
//!
//! - [`text`] — message prefix, word tokens, block hashes, the
//!   cache-key sha256, the block LCP and the save-skip block similarity.
//! - [`names`] — the filesystem-safe cache filename forms (model-prefix
//!   sanitization, KV/meta basenames, meta-file location, KV-file
//!   removal).
//! - [`meta`] — the [`Meta`] struct and the meta-file lifecycle (scan,
//!   build, atomic write, touch, exists, LRU prune, pin, corrupt
//!   cleanup).
//! - [`candidates`] — the restore-candidate selection (LCP ratio over an
//!   in-memory meta set or a fresh disk scan).

mod candidates;
mod meta;
mod names;
mod text;

#[cfg(test)]
mod tests;

pub use candidates::{find_best_restore_candidate, find_best_restore_candidate_metas};
pub use meta::{
    Meta, clean_corrupt_meta, meta_exists, meta_for, now_secs, prune_meta, scan_all_meta,
    set_pinned, touch_meta, write_meta, write_meta_meta,
};
pub use names::{kv_basename, locate_meta, meta_basename, remove_kv_files, sanitize_model_prefix};
pub use text::{
    block_hashes_from_text, block_similarity, lcp_blocks, prefix_key_sha256, raw_prefix,
    words_from_text,
};
