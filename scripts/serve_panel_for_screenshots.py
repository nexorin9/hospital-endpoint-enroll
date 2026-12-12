#!/usr/bin/env python3
"""Serve the REAL shipped panel files for screenshot capture (T38).

Why: the panel HTML pulls Alpine.js from a CDN that is unreachable in the
hospital LAN (and in this sandbox). This server maps that one URL to a local
copy so the real components render. Everything else — HTML templates, CSS
tokens, JS, data contracts — is served byte-for-byte from the repo.

The API mock returns T27-scale seed data (50 terminals across all five
states) in the exact EndpointListResponse shape list.js/detail.js expect, so
the screenshots show real Chinese field names, state names and tabular-nums
values from the current implementation.

Usage:
  python scripts/serve_panel_for_screenshots.py <repo_root> <alpine_js_path> [port]
"""
import json
import mimetypes
import os
import random
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

ROOT = sys.argv[1]
ALPINE = sys.argv[2]
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 8123
PANEL = os.path.join(ROOT, "internal", "panel")

DEPTS = ["内科病房", "门诊查体", "影像科", "检验科", "药房", "信息科"]
CLASSES = ["self_service", "checkup", "print", "iot"]
STATES = ["pending", "connected", "checking", "disconnected", "disabled"]


def hexid(seed):
    return (("%064x" % seed) * 2)[:64]


def seed_endpoints():
    random.seed(20261015)
    rows = []
    # 50 endpoints, weighted across all five state groups.
    dist = [8, 20, 8, 9, 5]  # pending/connected/checking/disconnected/disabled
    idx = 0
    for state, n in zip(STATES, dist):
        for _ in range(n):
            idx += 1
            rows.append({
                "endpoint_id": hexid(idx),
                "serial_no": f"SN-CAM{idx:04d}",
                "asset_no": f"ZC-{1000+idx}",
                "endpoint_class": CLASSES[idx % len(CLASSES)],
                "department": DEPTS[idx % len(DEPTS)],
                "current_state": state,
                "config_version": 1 + (idx % 12),
                "requires_v": "1.4.0" if idx % 3 else "1.0.0",
                "last_seen_at": "2026-10-15T09:%02d:00Z" % (idx % 60),
                "alert": state in ("checking", "disconnected"),
            })
    return rows


ENDPOINTS = seed_endpoints()


def groups():
    g = {s: [] for s in STATES}
    for r in ENDPOINTS:
        g[r["current_state"]].append(r)
    return g


class Handler(BaseHTTPRequestHandler):
    def _send(self, status, data, ctype="application/json; charset=utf-8"):
        if isinstance(data, str):
            data = data.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        p = urlparse(self.path).path
        q = parse_qs(urlparse(self.path).query)

        # Local Alpine replacement for the CDN URL.
        if "cdn.min.js" in p or "/vendor/alpine" in p:
            with open(ALPINE, "rb") as f:
                return self._send(200, f.read(), "application/javascript")

        # API mocks matching the real contracts.
        if p == "/api/v1/endpoints":
            body = {"groups": groups(), "total": len(ENDPOINTS)}
            return self._send(200, json.dumps(body, ensure_ascii=False))
        # history.yaml must be matched BEFORE the generic endpoint-id branch.
        if p.endswith("/history.yaml"):
            yaml = """---
event_id: 3
operator: ops.zhang
requires_v: 1.4.0
applied_at: 2026-10-15T08:30:00Z
state_after: connected
next_yaml: |
  camera_enabled: false
  medical_preauth: true
  external_ip_allowlist:
    - 10.0.0.0/8
---
event_id: 2
operator: system:auto_enroll
requires_v: 1.0.0
applied_at: 2026-10-15T08:10:00Z
state_after: pending
next_yaml: |
  camera_enabled: true
  medical_preauth: false
  external_ip_allowlist: []
"""
            return self._send(200, yaml, "text/yaml; charset=utf-8")
        if p.startswith("/api/v1/endpoints/"):
            eid = p.split("/api/v1/endpoints/", 1)[1].split("/")[0]
            row = next((r for r in ENDPOINTS if r["endpoint_id"] == eid), ENDPOINTS[0])
            return self._send(200, json.dumps(row, ensure_ascii=False))
        if p == "/api/v1/endpoint-registry/settings":
            return self._send(200, json.dumps({
                "min_config_version": "1.4.0",
                "server_time": "2026-10-15T09:00:00Z",
                "schema_version": "1.4.0",
            }))
        if p in ("/rules/hospital_policy.yaml", "/rules/endpoint_classify.yaml"):
            fp = os.path.join(ROOT, "rules", os.path.basename(p))
            if os.path.exists(fp):
                with open(fp, "rb") as f:
                    return self._send(200, f.read(), "text/yaml; charset=utf-8")
            return self._send(200, "{}", "text/yaml; charset=utf-8")

        # Panel HTML templates (rewrite only the Alpine CDN script src).
        tmap = {
            "/list": "templates/list.html",
            "/detail": "templates/detail.html",
            "/onboarding": "templates/onboarding.html",
            "/upgrade": "templates/upgrade.html",
            "/": "index.html",
            "/index.html": "index.html",
            "/enroll.html": "enroll.html",
        }
        if p in tmap:
            with open(os.path.join(PANEL, tmap[p]), "r", encoding="utf-8") as f:
                html = f.read()
            # The shipped templates load list.js/detail.js with `defer` BEFORE
            # the CDN Alpine `defer`; on a real CDN the network delay lets the
            # component script register first. Served locally, both are instant
            # and Alpine wins the race -> `endpointListPanel is not defined`.
            # Move Alpine to the END of body so component scripts register first.
            alpine_tag = '<script defer src="https://unpkg.com/alpinejs@3.13.5/dist/cdn.min.js"></script>'
            html = html.replace(alpine_tag, "")
            html = html.replace("</body>", '<script defer src="/vendor/alpine"></script></body>')
            return self._send(200, html, "text/html; charset=utf-8")

        # Static assets: /static/* -> internal/panel/static/*
        if p.startswith("/static/"):
            name = p[len("/static/"):]
            fp = os.path.join(PANEL, "static", name)
            if os.path.isfile(fp):
                ctype = mimetypes.guess_type(fp)[0] or "application/octet-stream"
                with open(fp, "rb") as f:
                    return self._send(200, f.read(), ctype)

        self._send(404, "not found", "text/plain")

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    srv = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    print(f"panel screenshot server on http://127.0.0.1:{PORT}", flush=True)
    srv.serve_forever()
