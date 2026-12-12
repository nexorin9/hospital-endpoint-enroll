#!/usr/bin/env python3
"""Local mock for the three real outbound endpoints (T37 evidence).

Starts one HTTP server on 127.0.0.1:8099 that answers the bastion / MDM /
ITSM paths the Go clients actually call. Each request line (method, path,
headers, body) is appended to a capture file so `curl` can be pointed here to
record the real wire shape of each call. Tokens are masked before writing.

Usage:
    python scripts/mock_outbound.py <capture_dir> &
    # then run scripts/capture_outbound.sh
"""
import json
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

CAPTURE_DIR = sys.argv[1] if len(sys.argv) > 1 else "/tmp/outbound_capture"
os.makedirs(CAPTURE_DIR, exist_ok=True)


def mask(line: str) -> str:
    low = line.lower()
    for key in ("authorization:", "token=", "client_secret=", "api_key="):
        i = low.find(key)
        if i >= 0:
            if key == "authorization:":
                return line[:i + len(key)] + " Bearer ***MASKED***"
            j = i + len(key)
            k = j
            while k < len(line) and line[k] not in "&\r\n \"'":
                k += 1
            return line[:j] + "***MASKED***" + line[k:]
    return line


class Handler(BaseHTTPRequestHandler):
    def _record(self):
        length = int(self.headers.get("Content-Length", "0") or "0")
        body = self.rfile.read(length) if length else b""
        path = self.path
        if "/devices/register" in path:
            name = "bastion"
        elif "/policy" in path or path.endswith("/devices"):
            name = "mdm"
        elif "/incidents" in path or "/oauth/token" in path:
            name = "itsm"
        else:
            name = "unknown"
        out = [
            f"# {name} outbound capture (token masked)",
            f"{self.command} {path} {self.request_version}",
        ]
        for k, v in self.headers.items():
            out.append(mask(f"{k}: {v}"))
        out.append("")
        try:
            out.append(json.dumps(json.loads(body), ensure_ascii=False, indent=2))
        except Exception:
            out.append(body.decode("utf-8", "replace"))
        with open(os.path.join(CAPTURE_DIR, f"{name}.txt"), "a", encoding="utf-8") as f:
            f.write("\n".join(out) + "\n\n")
        return body

    def _respond(self, path):
        if "/oauth/token" in path:
            payload = {"access_token": "MASKED", "token_type": "Bearer", "expires_in": 3600}
        elif path.endswith("/status") or "/devices/" in path and "/policy" not in path:
            payload = {"endpoint_id": "sample", "bastion_status": "reachable"}
        elif path.endswith("/devices"):
            payload = {"devices": []}
        elif "/incidents" in path:
            payload = {"incident_id": "INC-SAMPLE-1", "status": "open"}
        else:
            payload = {"ok": True}
        data = json.dumps(payload).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        p = self.path
        self._record()
        self._respond(p)

    def do_PATCH(self):
        p = self.path
        self._record()
        self._respond(p)

    def do_GET(self):
        p = self.path
        self._record()
        self._respond(p)

    def log_message(self, *args):
        pass  # keep stderr quiet; capture file is the evidence


if __name__ == "__main__":
    srv = ThreadingHTTPServer(("127.0.0.1", 8099), Handler)
    print("mock outbound listening on 127.0.0.1:8099", flush=True)
    srv.serve_forever()
