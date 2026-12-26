//! Restore-candidate selection: the best cached prefix for a request's
//! block hashes (LCP ratio >= threshold, same model + wpb), over an
//! in-memory meta set or a fresh disk scan.

use std::path::Path;

use super::meta::{Meta, scan_all_meta};
use super::text::lcp_blocks;

/// Find the best restore candidate among an in-memory meta set (the
/// proxy's [`crate::meta_store::MetaStore`] snapshot) with the same
/// `wpb`; requires LCP ratio `>= th`. Returns `(key, ratio, lcp)` — the
/// candidate's key, its LCP ratio (see the doc below), and the length
/// of the shared block prefix in blocks (the caller uses it for the
/// post-request save-skip similarity check, see `block_similarity`).
pub fn find_best_restore_candidate_metas(
    metas: &[Meta],
    req_blocks: &[String],
    wpb: usize,
    th: f64,
    model_id: &str,
) -> Option<(String, f64, usize)> {
    let mut best_key: Option<String> = None;
    let mut best_ratio = 0.0f64;
    let mut best_lcp = 0usize;
    for meta in metas {
        if meta.model_id != model_id {
            continue;
        }
        if meta.wpb != wpb {
            continue;
        }
        let lcp = lcp_blocks(req_blocks, &meta.blocks);
        let denom = 1usize.max(req_blocks.len().min(meta.blocks.len()));
        let ratio = lcp as f64 / denom as f64;
        if ratio >= th && ratio > best_ratio {
            best_ratio = ratio;
            best_key = Some(meta.key.clone());
            best_lcp = lcp;
        }
    }
    best_key.map(|k| (k, best_ratio, best_lcp))
}

/// Find the best restore candidate among the meta files of `model_id`
/// (port of `find_best_restore_candidate`): scans `meta_dir` and applies
/// [`find_best_restore_candidate_metas`] to the result.
pub fn find_best_restore_candidate(
    meta_dir: &Path,
    req_blocks: &[String],
    wpb: usize,
    th: f64,
    model_id: &str,
) -> Option<(String, f64, usize)> {
    find_best_restore_candidate_metas(&scan_all_meta(meta_dir), req_blocks, wpb, th, model_id)
}
