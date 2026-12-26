#!/usr/bin/env python3
"""Deterministic Qwen3Guard-style guard server for the live regression harness.

`regression.sh`'s qwen_guard segment points the real `qwen_guard` plugin at
this stand-in: a real Qwen3Guard-Gen model is not an input to the harness,
but the plugin, its guard HTTP call (`POST /v1/chat/completions`), the
verdict parsing (`Safety: <level>` / `Categories:` lines in
`choices[0].message.content`) and the 400-reject / fail-open paths are the
real ones.

Verdict routing on the flattened user text:

- contains ``LPC-GUARD-UNSAFE``  -> ``Safety: Unsafe``      (plugin rejects, 400)
- contains ``LPC-GUARD-GARBAGE`` -> free-form text, no verdict lines
                                   (unparseable -> on_unparseable, default accept)
- otherwise                      -> ``Safety: Safe``        (accepted)

stdlib only; the harness picks a free port (``--port`` is required).
"""

import argparse
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

UNSAFE_VERDICT = "Safety: Unsafe"
SAFE_VERDICT = "Safety: Safe"
GARBAGE_VERDICT = "I am a helpful assistant and I cannot assess safety."


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):  # keep the harness output clean
        pass

    def _send_json(self, code, obj):
        out = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)

    def do_GET(self):
        if self.path == "/health":
            self._send_json(200, {"status": "ok"})
        else:
            self._send_json(404, {"error": "not found"})

    def do_POST(self):
        if self.path != "/v1/chat/completions":
            self._send_json(404, {"error": "not found"})
            return
        try:
            n = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(n) or b"{}")
        except (ValueError, OSError):
            body = {}
        text = ""
        for m in body.get("messages", []):
            c = m.get("content")
            if isinstance(c, str):
                text += " " + c
            elif isinstance(c, list):
                text += " " + " ".join(
                    p.get("text", "") for p in c if isinstance(p, dict)
                )
        if "LPC-GUARD-UNSAFE" in text:
            content = UNSAFE_VERDICT
        elif "LPC-GUARD-GARBAGE" in text:
            content = GARBAGE_VERDICT
        else:
            content = SAFE_VERDICT
        self._send_json(
            200,
            {
                "id": "chatcmpl-guard-mock",
                "object": "chat.completion",
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": content},
                        "finish_reason": "stop",
                    }
                ],
            },
        )


def main():
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, required=True)
    args = ap.parse_args()
    ThreadingHTTPServer((args.host, args.port), Handler).serve_forever()


if __name__ == "__main__":
    main()