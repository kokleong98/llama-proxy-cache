#!/usr/bin/env python3
"""Coalescing live check against a running lpcache harness stack.

Fires two *identical* big (>500-word → slow prefill on CPU) non-streaming
requests: the leader runs the backend while the follower joins its
single-flight group (no slot acquired, no backend call — the request-log
row shows `lpcache-slot=-`) and both return the same completion id.

Requires `COALESCE_REQUESTS=true` (start-proxy.sh sets it; the proxy
default is false) and a unique prompt per run — a stale result_cache entry
would serve both requests from cache and bypass coalescing entirely (the
result cache is consulted *before* coalescing).

Checks:
  1. both requests return 200
  2. both return the *same* non-empty completion id
  3. dashboard `counters.coalesced_followers` increments by exactly 1

Usage:
    python3 coalesce.py                       # defaults: keys.env, 600 words
    python3 coalesce.py --url http://host:8085 --words 700 --delay 0.5
"""

import argparse
import json
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.request


def load_keys(artifacts: str, cli_keys: list[str]) -> list[str]:
    keys = list(cli_keys)
    if not keys:
        env_path = os.path.join(artifacts, "keys.env")
        if os.path.exists(env_path):
            with open(env_path) as f:
                keys = re.findall(r'LPCACHE_KEY_[A-Z0-9]+="([^"]+)"', f.read())
    if not keys:
        keys = [os.environ[v] for v in ("LPCACHE_KEY_A", "LPCACHE_KEY_B") if os.environ.get(v)]
    return keys


def post_chat(url: str, key: str, body: dict, timeout: float):
    req = urllib.request.Request(
        url + "/v1/chat/completions",
        data=json.dumps(body).encode(),
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
    )
    t0 = time.monotonic()
    status, obj = 0, {}
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            status = r.status
            obj = json.loads(r.read())
    except urllib.error.HTTPError as e:
        status = e.code
    except Exception:
        status = -1
    return status, obj, time.monotonic() - t0


def get_followers(base: str):
    try:
        with urllib.request.urlopen(base + "/dashboard/api/stats", timeout=10) as r:
            return json.loads(r.read())["counters"]["coalesced_followers"]
    except Exception:
        return None


def main() -> None:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--url", default=os.environ.get("LPCACHE_URL", "http://127.0.0.1:8085"))
    ap.add_argument(
        "--artifacts",
        default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "artifacts"),
    )
    ap.add_argument("--key", action="append", default=[])
    ap.add_argument("--model", default="llama")
    ap.add_argument("--words", type=int, default=600, help="prompt size (must exceed BIG_THRESHOLD_WORDS=500)")
    ap.add_argument(
        "--max-tokens",
        type=int,
        default=32,
        help="leader generation size — widens the in-flight window the follower must join (keep it big enough for the leader to still be running at --delay)",
    )
    ap.add_argument("--delay", type=float, default=0.3, help="seconds between leader and follower")
    ap.add_argument("--timeout", type=float, default=300.0)
    args = ap.parse_args()

    keys = load_keys(args.artifacts, args.key)
    if not keys:
        sys.exit("no API key: run start-proxy.sh first (or pass --key)")
    if args.words <= 500:
        print(f"warning: --words {args.words} <= BIG_THRESHOLD_WORDS (500): the leader may be too fast to coalesce against")

    run = os.urandom(4).hex()
    # Common words (~1 token each): synthetic "w<i><run>" words tokenize to
    # ~5 tokens each and would exceed the backend's per-slot context
    # (llama-server "-c 8192 -np 4" -> 2048 tokens per slot) with a 400.
    base = "the quick brown fox jumps over the lazy dog".split()
    words = (base * (args.words // len(base) + 1))[: args.words - 1] + [run]
    content = " ".join(words)
    body = {
        "model": args.model,
        "max_tokens": args.max_tokens,
        "messages": [{"role": "user", "content": content}],
    }

    c0 = get_followers(args.url)
    results: dict[str, tuple] = {}

    def fire(name: str) -> None:
        results[name] = post_chat(args.url, keys[0], body, args.timeout)

    t_leader = threading.Thread(target=fire, args=("leader",))
    t_leader.start()
    time.sleep(args.delay)
    t_follower = threading.Thread(target=fire, args=("follower",))
    t_follower.start()
    t_leader.join()
    t_follower.join()
    c1 = get_followers(args.url)

    (ls, lob, le) = results["leader"]
    (fs, fob, fe) = results["follower"]
    lid = lob.get("id")
    fid = fob.get("id")

    checks = [
        ("leader_200", ls == 200, f"status={ls}"),
        ("follower_200", fs == 200, f"status={fs}"),
        ("same_completion_id", bool(lid) and lid == fid, f"leader={lid} follower={fid}"),
        (
            "coalesced_followers_+1",
            c0 is not None and c1 is not None and c1 - c0 == 1,
            f"before={c0} after={c1}",
        ),
    ]
    print(f"leader  : HTTP {ls}  id={lid}  {le:.3f}s")
    print(f"follower: HTTP {fs}  id={fid}  {fe:.3f}s")
    failed = 0
    for name, passed, detail in checks:
        print(f"{'PASS' if passed else 'FAIL'}  {name:<24} {detail}")
        failed += 0 if passed else 1
    print("COALESCE PASS" if failed == 0 else "COALESCE FAIL")
    sys.exit(0 if failed == 0 else 1)


if __name__ == "__main__":
    main()