#!/usr/bin/env python3
"""KV-cache save/restore load test against a running lpcache harness stack.

A structured, concurrent workload exercising the KV-cache paths the generic
`loadtest.py` deliberately avoids (unique short prompts = full result-cache
misses, no KV I/O): cold big-request saves, self-restore repeats, and
prefix-candidate restores — both with and without the post-request save.
Asserts end to end against the real llama-server: HTTP codes, on-disk KV/meta
file accounting, cumulative dashboard counters and per-phase XLF record fields.

Workload (defaults: --bases 3 --rounds 2 --words 700 --words-per-block 100):

  phase 1  cold-save       B prompts, each a unique run marker (first word —
                           so block 1 can never prefix-match any earlier key)
                           followed by a distinct base sentence padded to
                           exactly --words words = --words/--words-per-block
                           full hash blocks. No restore candidate can match =>
                           cold prefill, then the async KV+meta save.
  phase 2  self-restore    R rounds x B repeats of the phase-1 prompts with
                           `Cache-Control: no-cache` (the result cache would
                           otherwise serve them before the backend ever sees
                           them). Each repeat restores its own key (wire call
                           or warm slot skip) and — the self-restore
                           similarity (1.0) meets SKIP_SAVE_SIMILARITY_TH —
                           saves nothing: no new KV/meta file names may
                           appear.
  phase 3  candidate-save  B prompts = phase-1 words + a 2xwpb unique tail:
                           a prefix-candidate restore (save-sim =
                           words/(words+2*wpb) = 0.778 < 0.85 by default),
                           then the save fires — >= B new KV/meta files.
  phase 4  candidate-skip  B prompts = phase-1 words + a 1xwpb unique tail:
                           prefix-candidate restore with save-sim
                           0.875 >= SKIP_SAVE_SIMILARITY_TH — the save is
                           skipped, no new file names.

Phases run sequentially (XLF record-count snapshots attribute the log rows
per phase); within a phase all requests carry distinct keys and are fired at
--concurrency (default 4), so single-flight coalescing never engages (a gate
asserts zero follower records). Every prompt embeds the per-run marker, so
the tool is re-run safe against a dirty artifacts dir: stale keys can never
be hit (result_cache or KV), and the save/skip gates are set-diff based (a
freshly saved key always adds a new file name; LRU pruning only evicts the
oldest), so META_MAX pressure never breaks them.

Checks (gates):
  1.  every request returns 200; no XLF record is a coalesced follower
  2.  phase 1: restored=false everywhere; is-big/cache-hit flags as expected;
      >= B new KV+meta file names appear (async-save poll)
  3.  phase 2: restored=true + restore-call in {ok, skipped} everywhere;
      no new file names (self-restore save skip)
  4.  phase 3: restored=true + a restore-candidate recorded + lcp-ratio
      >= LCP_TH + save-sim < SKIP_SAVE_SIMILARITY_TH (a prefix-candidate
      restore whose save must fire); >= B new KV+meta file names
  5.  phase 4: restored=true + lcp-ratio >= LCP_TH + save-sim >=
      SKIP_SAVE_SIMILARITY_TH everywhere; no new file names (similarity
      save skip)
  6.  cumulative dashboard counters (?since=0): restored += at least
      B*rounds + 2B, big_requests += exactly N, cache_hits += 0

The gate thresholds mirror the proxy defaults (WORDS_PER_BLOCK=100,
BIG_THRESHOLD_WORDS=500, LCP_TH=0.1, SKIP_SAVE_SIMILARITY_TH=0.85,
META_MAX=10) — override the matching flags when the proxy runs non-default
values. --words must be a positive multiple of --words-per-block above the
big threshold (the skip/save arithmetic in phases 3-4 relies on full blocks).

Usage:
    python3 kv_loadtest.py                       # defaults: keys.env, 15 requests
    python3 kv_loadtest.py --bases 4 --rounds 3 --concurrency 4
"""

import argparse
import json
import os
import re
import statistics
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

# Distinct base sentences — pure [a-z0-9 ] words (the proxy tokenizes on
# [alphanumeric_]+ runs, so any punctuation would skew the exact word count
# the phase arithmetic relies on). The first wpb words must differ across
# bases so no two phase-1 prompts can prefix-match each other.
BASES = [
    "the quick brown fox jumps over the lazy dog near the river bank at dawn",
    "abandoned warehouse records whisper through cold winter nights under dim lights",
    "mountain rivers converge toward the distant sea beneath pale open skies",
    "quiet harbor lanterns flicker while fishermen mend their nets beyond the breakwater",
]
def load_keys_env(artifacts: str) -> dict:
    """Parse $ARTIFACTS/keys.env (`export KEY="value"` lines) into a dict."""
    env: dict[str, str] = {}
    path = os.path.join(artifacts, "keys.env")
    if os.path.exists(path):
        with open(path) as f:
            for k, v in re.findall(r'export ([A-Za-z0-9_]+)="([^"]*)"', f.read()):
                env[k] = v
    return env


def get_counters(base: str):
    """Cumulative dashboard counters (?since=0 = since epoch; the default
    windowed poll would under-count across a multi-phase run)."""
    try:
        with urllib.request.urlopen(base + "/dashboard/api/stats?since=0", timeout=10) as r:
            return json.loads(r.read())["counters"]
    except Exception:
        return None


def post_chat(url: str, key: str, body: dict, timeout: float, no_cache: bool):
    headers = {"Authorization": f"Bearer {key}", "Content-Type": "application/json"}
    if no_cache:
        headers["Cache-Control"] = "no-cache"
    req = urllib.request.Request(
        url + "/v1/chat/completions", data=json.dumps(body).encode(), headers=headers
    )
    t0 = time.monotonic()
    status = 0
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            status = r.status
            r.read()
    except urllib.error.HTTPError as e:
        status = e.code
    except Exception:
        status = -1
    return status, time.monotonic() - t0


def file_set(path: str, pattern: str | None = None) -> set[str]:
    """File names in `path` (optionally name-matching `pattern`)."""
    if not os.path.isdir(path):
        return set()
    return {
        n
        for n in os.listdir(path)
        if os.path.isfile(os.path.join(path, n)) and (not pattern or re.search(pattern, n))
    }


class Xlf:
    """The XLF request log, sliced per phase by record-count snapshots."""

    def __init__(self, path: str):
        self.path = path

    def record_count(self) -> int:
        try:
            with open(self.path, encoding="utf-8", errors="replace") as f:
                return max(0, sum(1 for _ in f) - 4)
        except OSError:
            return -1

    def wait_records(self, expected: int, timeout: float) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.record_count() >= expected:
                return True
            time.sleep(0.5)
        return self.record_count() >= expected

    def slice_since(self, prev_records: int) -> list[dict]:
        """Parse the records appended after the first `prev_records` records."""
        if prev_records < 0:
            return []
        try:
            with open(self.path, encoding="utf-8", errors="replace") as f:
                lines = f.read().splitlines()
        except OSError:
            return []
        if len(lines) < 5:
            return []
        fields = lines[3][len("#Fields: "):].split()
        out = []
        for line in lines[4:][prev_records:]:
            if not line.strip():
                continue
            vals = line.split(" ")
            out.append(dict(zip(fields, vals)) if len(vals) == len(fields) else {"_raw": line})
        return out
def fld(rec: dict, name: str) -> str:
    return rec.get("lpcache-" + name, "-")


def fld_float(rec: dict, name: str):
    try:
        return float(rec.get("lpcache-" + name, "-"))
    except ValueError:
        return None


def build_content(run: str, idx: int, base: str, words: int, tail_words: int) -> str:
    """marker + base padding = exactly `words` words (all \\w+), then the tail.

    The marker is the FIRST word: block 1 differs from any earlier key of the
    same base (the marker text is per-run), so phase-1 prompts can never
    prefix-match stale metas — cold is guaranteed. Phase 3/4 reuse the marker
    and base words, so their blocks 1..words/wpb are an exact prefix of the
    phase-1 key's blocks (the candidate-restore arithmetic)."""
    marker = f"mk{run}{idx}"
    pool = base.split()
    body = (pool * (words // len(pool) + 1))[: words - 1]
    tail = [f"t{run}{idx}{j}" for j in range(tail_words)]
    return " ".join([marker] + body + tail)


def main() -> None:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--url", default=os.environ.get("LPCACHE_URL", "http://127.0.0.1:8085"))
    ap.add_argument(
        "--artifacts",
        default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "artifacts"),
    )
    ap.add_argument("--key", action="append", default=[], help="tenant API key (repeatable; default: keys.env)")
    ap.add_argument("--model", default="llama")
    ap.add_argument("--bases", type=int, default=3, help="distinct cold base prompts (B; max %d)" % len(BASES))
    ap.add_argument("--rounds", type=int, default=2, help="self-restore repeat rounds (R)")
    ap.add_argument("--concurrency", type=int, default=4)
    ap.add_argument("--words", type=int, default=700, help="phase-1 prompt word count (multiple of --words-per-block, > 500)")
    ap.add_argument("--words-per-block", type=int, default=100, help="must match the proxy's WORDS_PER_BLOCK")
    ap.add_argument("--lcp-th", type=float, default=0.1, help="must match the proxy's LCP_TH (gate floor for a candidate restore)")
    ap.add_argument("--skip-save-th", type=float, default=0.85, help="must match the proxy's SKIP_SAVE_SIMILARITY_TH")
    ap.add_argument("--meta-max", type=int, default=10, help="the proxy's META_MAX (informational — the file gates are set-diff based, prune-safe)")
    ap.add_argument("--max-tokens", type=int, default=4)
    ap.add_argument("--reqlog", default=None)
    ap.add_argument("--meta-dir", default=None)
    ap.add_argument("--kv-dir", default=None)
    ap.add_argument("--save-timeout", type=float, default=30.0, help="poll ceiling for the async KV/meta save and XLF record writes")
    ap.add_argument("--settle", type=float, default=5.0, help="seconds to let stray async writes land before the unchanged-file gates")
    ap.add_argument("--timeout", type=float, default=300.0)
    args = ap.parse_args()

    # --- config validation ---------------------------------------------------
    if args.bases < 1 or args.bases > len(BASES):
        sys.exit(f"--bases must be 1..{len(BASES)}")
    if args.rounds < 1:
        sys.exit("--rounds must be >= 1")
    if args.words % args.words_per_block != 0:
        sys.exit("--words must be a multiple of --words-per-block (the phase 3/4 skip arithmetic relies on full blocks)")
    if args.words <= 500:
        sys.exit("--words must exceed BIG_THRESHOLD_WORDS (500) so every request is big")

    # --- keys / paths ----------------------------------------------------------
    keys = list(args.key)
    env = load_keys_env(args.artifacts)
    if not keys:
        keys = [env[k] for k in ("LPCACHE_KEY_A", "LPCACHE_KEY_B") if env.get(k)]
    if not keys:
        keys = [os.environ[v] for v in ("LPCACHE_KEY_A", "LPCACHE_KEY_B") if os.environ.get(v)]
    if not keys:
        sys.exit("no API key: run start-proxy.sh first (or pass --key)")
    meta_dir = args.meta_dir or env.get("LPCACHE_META_DIR") or os.path.join(args.artifacts, "meta")
    kv_dir = args.kv_dir or env.get("LPCACHE_KV_DIR") or os.path.join(args.artifacts, "kvcache")
    reqlog = args.reqlog or os.path.join(args.artifacts, "lpcache-request.log")

    c0 = get_counters(args.url)
    if c0 is None:
        sys.exit(f"proxy not reachable at {args.url} — run start-server.sh + start-proxy.sh first")
    xlf = Xlf(reqlog)

    run = os.urandom(3).hex()
    B, R, W, wpb = args.bases, args.rounds, args.words, args.words_per_block
    N = B + B * R + 2 * B  # total requests
    print(f"== lpcache KV save/restore loadtest @ {args.url} (run {run}) ==")
    print(f"   B={B} R={R} words={W} wpb={wpb} concurrency={args.concurrency} "
          f"lcp_th={args.lcp_th} skip_save_th={args.skip_save_th} meta_max={args.meta_max}")

    def mk_body(content: str) -> dict:
        return {
            "model": args.model,
            "max_tokens": args.max_tokens,
            "messages": [{"role": "user", "content": content}],
        }

    p1 = [build_content(run, i, BASES[i], W, 0) for i in range(B)]
    p3 = [build_content(run, i, BASES[i], W, 2 * wpb) for i in range(B)]
    p4 = [build_content(run, i, BASES[i], W, 1 * wpb) for i in range(B)]
    all_lat: list[tuple[str, int, float]] = []
    lock = threading.Lock()

    def fire(specs: list[dict]) -> float:
        """Fire distinct-key specs at --concurrency; returns wall seconds."""

        def one(i: int, spec: dict) -> None:
            status, el = post_chat(args.url, keys[i % len(keys)], spec["body"], args.timeout, spec["no_cache"])
            with lock:
                all_lat.append((spec["tag"], status, el))

        t0 = time.monotonic()
        with ThreadPoolExecutor(max_workers=min(args.concurrency, len(specs))) as ex:
            futs = [ex.submit(one, i, s) for i, s in enumerate(specs)]
            for f in futs:
                f.result()
        return time.monotonic() - t0

    META_PAT = r"\.meta\.json$"

    def kv_set() -> set[str]:
        return file_set(kv_dir)

    def meta_set() -> set[str]:
        return file_set(meta_dir, META_PAT)

    def wait_new(before: set[str], getter, min_new: int) -> set[str]:
        """Poll until at least `min_new` file names beyond `before` exist.

        Set-diff based (not count based): META_MAX pruning evicts the OLDEST
        entries once the cap is hit, so at the cap the count cannot grow even
        when every save fires — but freshly saved keys always add new names."""
        deadline = time.monotonic() + args.save_timeout
        cur = getter()
        while time.monotonic() < deadline and len(cur - before) < min_new:
            time.sleep(0.5)
            cur = getter()
        return cur

    # --- phase 1: cold saves ----------------------------------------------------
    kv0, meta0 = kv_set(), meta_set()
    x0 = xlf.record_count()
    wall1 = fire([{"body": mk_body(c), "no_cache": False, "tag": f"cold{i}"} for i, c in enumerate(p1)])
    kv1 = wait_new(kv0, kv_set, B)
    meta1 = wait_new(meta0, meta_set, B)
    xlf.wait_records(x0 + B, args.save_timeout)
    recs1 = xlf.slice_since(x0)

    # --- phase 2: self-restore repeats (rounds sequential, distinct keys within) --
    x1 = xlf.record_count()
    walls2 = []
    for r in range(R):
        walls2.append(fire([{"body": mk_body(c), "no_cache": True, "tag": f"self{r}b{i}"} for i, c in enumerate(p1)]))
    time.sleep(args.settle)  # let any (incorrect) stray async save land before the unchanged gate
    kv2, meta2 = kv_set(), meta_set()
    xlf.wait_records(x1 + B * R, args.save_timeout)
    recs2 = xlf.slice_since(x1)
    # --- phase 3: prefix-candidate restore + save --------------------------------
    x2 = xlf.record_count()
    wall3 = fire([{"body": mk_body(c), "no_cache": False, "tag": f"cand{i}"} for i, c in enumerate(p3)])
    kv3 = wait_new(kv2, kv_set, B)
    meta3 = wait_new(meta2, meta_set, B)
    xlf.wait_records(x2 + B, args.save_timeout)
    recs3 = xlf.slice_since(x2)

    # --- phase 4: prefix-candidate restore + similarity save-skip -----------------
    x3 = xlf.record_count()
    wall4 = fire([{"body": mk_body(c), "no_cache": False, "tag": f"skip{i}"} for i, c in enumerate(p4)])
    time.sleep(args.settle)
    kv4, meta4 = kv_set(), meta_set()
    xlf.wait_records(x3 + B, args.save_timeout)
    recs4 = xlf.slice_since(x3)

    c1 = get_counters(args.url) or {}

    # --- report ---------------------------------------------------------------------
    def lat_line(wall: float, prefix: str) -> str:
        els = sorted(e for t, _, e in all_lat if t.startswith(prefix))
        if not els:
            return f"{wall:.1f}s"
        return f"{wall:.1f}s  lat min/med/max {els[0]:.2f}/{statistics.median(els):.2f}/{els[-1]:.2f}s"

    def split(recs: list[dict]) -> str:
        ok = sum(1 for r in recs if fld(r, "restore-call") == "ok")
        warm = sum(1 for r in recs if fld(r, "restore-call") == "skipped")
        return f"wire {ok} warm {warm}"

    print(f"phase 1 cold-save      : {B} reqs  {lat_line(wall1, 'cold')}  kv {len(kv0)}->{len(kv1)}  meta {len(meta0)}->{len(meta1)}")
    print(f"phase 2 self-restore   : {B * R} reqs ({R} rounds x {B})  {lat_line(sum(walls2), 'self')}  {split(recs2)}  kv {len(kv1)}->{len(kv2)}  meta {len(meta1)}->{len(meta2)}")
    print(f"phase 3 candidate-save : {B} reqs  {lat_line(wall3, 'cand')}  {split(recs3)}  kv {len(kv2)}->{len(kv3)}  meta {len(meta2)}->{len(meta3)}")
    print(f"phase 4 candidate-skip : {B} reqs  {lat_line(wall4, 'skip')}  {split(recs4)}  kv {len(kv3)}->{len(kv4)}  meta {len(meta3)}->{len(meta4)}")
    # --- checks ---------------------------------------------------------------------
    checks: list[tuple[str, bool, str]] = []

    def add(name: str, passed: bool, detail: str) -> None:
        checks.append((name, passed, detail))

    oks = sum(1 for _, s, _ in all_lat if s == 200)
    add("all_requests_200", oks == N and len(all_lat) == N, f"{oks}/{N} (records={len(all_lat)})")

    all_recs = recs1 + recs2 + recs3 + recs4
    followers = [r for r in all_recs if fld(r, "coalesced") == "follower"]
    add("no_coalesced_followers", len(all_recs) == N and not followers,
        f"{len(all_recs)} records, {len(followers)} followers")

    def restored(rec: dict) -> bool:
        return fld(rec, "restored") == "true"

    def calls_ok(rec: dict) -> bool:
        return fld(rec, "restore-call") in ("ok", "skipped")

    add("cold_no_restore", len(recs1) == B and all(not restored(r) for r in recs1),
        f"{sum(1 for r in recs1 if restored(r))}/{len(recs1)} restored (want 0)")
    add("cold_flags", len(recs1) == B
        and all(fld(r, "is-big") == "true" and fld(r, "cache-hit") == "false" for r in recs1),
        f"is-big/cache-hit over {len(recs1)} records")
    add("cold_saves_kv_meta", len(kv1 - kv0) >= B and len(meta1 - meta0) >= B,
        f"kv +{len(kv1 - kv0)} new (want >= {B}), meta +{len(meta1 - meta0)} new (want >= {B})")

    add("selfrestore_all", len(recs2) == B * R and all(restored(r) and calls_ok(r) for r in recs2),
        f"{sum(1 for r in recs2 if restored(r) and calls_ok(r))}/{len(recs2)} restored, {split(recs2)}")
    add("selfrestore_saves_skipped", not (kv2 - kv1) and not (meta2 - meta1),
        f"kv +{len(kv2 - kv1)} new, meta +{len(meta2 - meta1)} new (want 0 — self-restore save skip)")

    def candidate_gate(rec: dict) -> bool:
        """restored + a recorded restore candidate + the LCP_TH-gated ratio.

        XLF semantics (src/hashing/candidates.rs): lcp-ratio = lcp over
        min(request, candidate) blocks — the ratio LCP_TH gates, 1.000 when
        the request fully covers the candidate; save-sim = lcp over request
        blocks — the save-skip rule's metric."""
        v = fld_float(rec, "lcp-ratio")
        return (
            restored(rec)
            and calls_ok(rec)
            and fld(rec, "restore-candidate") != "-"
            and v is not None
            and v >= args.lcp_th
        )

    def sim_below(rec: dict) -> bool:
        v = fld_float(rec, "save-sim")
        return v is not None and v < args.skip_save_th

    add("candidate_all_restored", len(recs3) == B and all(candidate_gate(r) and sim_below(r) for r in recs3),
        f"{sum(1 for r in recs3 if candidate_gate(r) and sim_below(r))}/{len(recs3)} ok, {split(recs3)}")
    add("candidate_saves_fire", len(kv3 - kv2) >= B and len(meta3 - meta2) >= B,
        f"kv +{len(kv3 - kv2)} new (want >= {B}), meta +{len(meta3 - meta2)} new (want >= {B})")

    def sim_above(rec: dict) -> bool:
        v = fld_float(rec, "save-sim")
        return v is not None and v >= args.skip_save_th

    add("skiprestore_all", len(recs4) == B and all(candidate_gate(r) and sim_above(r) for r in recs4),
        f"{sum(1 for r in recs4 if candidate_gate(r) and sim_above(r))}/{len(recs4)} ok, {split(recs4)}")
    add("skiprestore_saves_skipped", not (kv4 - kv3) and not (meta4 - meta3),
        f"kv +{len(kv4 - kv3)} new, meta +{len(meta4 - meta3)} new (want 0 — similarity save skip)")

    r_delta = c1.get("restored", 0) - c0.get("restored", 0)
    add("counter_restored_delta", r_delta >= B * R + 2 * B, f"+{r_delta} (want >= {B * R + 2 * B})")
    b_delta = c1.get("big_requests", 0) - c0.get("big_requests", 0)
    add("counter_big_requests_delta", b_delta == N, f"+{b_delta} (want == {N})")
    h_delta = c1.get("cache_hits", 0) - c0.get("cache_hits", 0)
    add("counter_cache_hits_zero", h_delta == 0, f"+{h_delta} (want 0)")

    failed = 0
    for name, passed, detail in checks:
        print(f"{'PASS' if passed else 'FAIL'}  {name:<28} {detail}")
        failed += 0 if passed else 1
    print(f"KV LOADTEST {'PASS' if failed == 0 else 'FAIL'}  ({len(checks) - failed}/{len(checks)} checks, {N} requests)")
    sys.exit(0 if failed == 0 else 1)


if __name__ == "__main__":
    main()