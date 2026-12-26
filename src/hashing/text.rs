//! Text -> cache-key primitives: the message prefix, word tokens, block
//! hashes, the cache-key sha256, the block LCP and the save-skip block
//! similarity (all pure functions).

use sha2::{Digest, Sha256};

/// Join message contents (no roles) with `"\n\n"`, skipping empty ones
/// (port of `raw_prefix`).
pub fn raw_prefix(messages: &[serde_json::Value]) -> String {
    let mut parts: Vec<String> = Vec::new();
    for msg in messages {
        let content = match msg.get("content") {
            None | Some(serde_json::Value::Null) => continue,
            Some(serde_json::Value::String(s)) => s.clone(),
            // Non-string content: use its JSON text representation
            // (Python used `str(content)`; null is treated as empty).
            Some(other) => other.to_string(),
        };
        let trimmed = content.trim();
        if !trimmed.is_empty() {
            parts.push(trimmed.to_string());
        }
    }
    let text = parts.join("\n\n").trim().to_string();
    tracing::debug!("raw_prefix len_chars={}", text.chars().count());
    text
}

/// Word tokens: `\w+` on the lowercased text
/// (Unicode letters/digits + underscore — same spirit as Python's `\w+`).
pub fn words_from_text(text: &str) -> Vec<String> {
    let mut words: Vec<String> = Vec::new();
    let mut cur = String::new();
    for c in text.to_lowercase().chars() {
        if c.is_alphanumeric() || c == '_' {
            cur.push(c);
        } else if !cur.is_empty() {
            words.push(std::mem::take(&mut cur));
        }
    }
    if !cur.is_empty() {
        words.push(cur);
    }
    words
}

/// SHA256 hex of each `wpb`-word block of the text (port of
/// `block_hashes_from_text`).
pub fn block_hashes_from_text(text: &str, wpb: usize) -> Vec<String> {
    let words = words_from_text(text);
    let mut hashes: Vec<String> = Vec::new();
    if wpb > 0 {
        for chunk in words.chunks(wpb) {
            let block = chunk.join(" ");
            hashes.push(prefix_key_sha256(&block));
        }
    }
    tracing::debug!("block_hashes n_blocks={} wpb={wpb}", hashes.len());
    hashes
}

/// Length of the common block prefix of two block-hash lists
/// (port of `lcp_blocks`).
pub fn lcp_blocks(a: &[String], b: &[String]) -> usize {
    let n = a.len().min(b.len());
    let mut i = 0;
    while i < n && a[i] == b[i] {
        i += 1;
    }
    i
}

/// SHA256 hex wrapper; the cache key is computed over
/// `model_id + "\n" + raw_prefix` (port of `prefix_key_sha256`).
pub fn prefix_key_sha256(text: &str) -> String {
    format!("{:x}", Sha256::digest(text.as_bytes()))
}

/// Block similarity of a request's key to the restore candidate it was
/// matched with: the shared block prefix's share of the request's blocks
/// (`lcp / len(request_blocks)`, `0.0` for a request with no blocks).
///
/// For a conversation extension (the candidate's blocks are a strict
/// prefix of the request's) this is `len(candidate) / len(request)` —
/// near `1.0` when the request only extends the candidate by a few
/// blocks (the new KV would add little beyond the candidate's), far from
/// `1.0` when it adds a lot. `1.0` when the candidate covers the whole
/// request (identical keys included). The LCP *ratio* used for candidate
/// selection (`lcp / min(len_req, len_meta)`) is always `1.0` for any
/// extension, so it cannot serve as this measure.
///
/// Feeds the `SKIP_SAVE_SIMILARITY_TH` save-skip rule (see `app`): when
/// the similarity meets or exceeds the threshold the post-request KV
/// save is skipped.
pub fn block_similarity(lcp: usize, n_req_blocks: usize) -> f64 {
    if n_req_blocks == 0 {
        return 0.0;
    }
    lcp.min(n_req_blocks) as f64 / n_req_blocks as f64
}
