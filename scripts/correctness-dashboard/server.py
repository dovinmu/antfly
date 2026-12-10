#!/usr/bin/env python3
# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///

"""Serve the read-only correctness dashboard over the run store.

By default it listens on this machine's Tailscale IPv4 address and on
127.0.0.1 (never 0.0.0.0). There is no authentication: anyone who can reach
the address (the tailnet, or local users) can read run results. The server
only reads run directories; it cannot start, stop, or change runs.

  uv run scripts/correctness-dashboard/server.py [--port 47821] [--host ADDR ...]
"""

from __future__ import annotations

import argparse
import hashlib
import ipaddress
import json
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

import runstore
import runview

STATIC = runstore.HERE / "static"
STATIC_FILES = {"/": ("index.html", "text/html; charset=utf-8"),
                "/index.html": ("index.html", "text/html; charset=utf-8"),
                "/app.js": ("app.js", "text/javascript; charset=utf-8"),
                "/app.css": ("app.css", "text/css; charset=utf-8")}
DEFAULT_PORT = 47821
TAILNET = ipaddress.ip_network("100.64.0.0/10")


def tailscale_cli() -> str | None:
    for cand in (shutil.which("tailscale"), "/Applications/Tailscale.app/Contents/MacOS/Tailscale"):
        if cand and Path(cand).exists():
            return cand
    return None


def tailscale_identity() -> tuple[str | None, list[str]]:
    """(Tailscale IPv4, DNS names) for this machine, or (None, [])."""
    cli = tailscale_cli()
    if not cli:
        return None, []
    try:
        out = subprocess.run([cli, "ip", "-4"], capture_output=True, text=True, timeout=5).stdout
    except (OSError, subprocess.SubprocessError):
        return None, []
    ip = None
    for line in out.split():
        try:
            if ipaddress.ip_address(line) in TAILNET:
                ip = line
                break
        except ValueError:
            continue
    names: list[str] = []
    try:
        st = json.loads(subprocess.run([cli, "status", "--json"], capture_output=True, text=True, timeout=5).stdout)
        dns = (st.get("Self") or {}).get("DNSName", "").rstrip(".")
        if dns:
            names += [dns, dns.split(".")[0]]
    except (OSError, subprocess.SubprocessError, ValueError):
        pass
    return ip, names


class Handler(BaseHTTPRequestHandler):
    server_version = "correctness-dashboard"
    allowed_hosts: set[str] = set()
    quiet = False

    def log_message(self, fmt, *args):
        if not self.quiet:
            sys.stderr.write("%s %s\n" % (self.address_string(), fmt % args))

    # Read-only: every method but GET/HEAD is refused.
    def do_POST(self):  # noqa: N802
        self.send_error(405)

    do_PUT = do_DELETE = do_PATCH = do_POST

    def _headers(self, status: int, ctype: str, length: int | None = None):
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Content-Security-Policy",
                         "default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; script-src 'self'; "
                         "connect-src 'self'; frame-ancestors 'none'")
        if length is not None:
            self.send_header("Content-Length", str(length))
        self.end_headers()

    def _send(self, status: int, body: bytes, ctype: str):
        self._headers(status, ctype, len(body))
        if self.command != "HEAD":
            self.wfile.write(body)

    def _json(self, value, status: int = 200):
        self._send(status, json.dumps(value, separators=(",", ":")).encode(), "application/json")

    def _host_ok(self) -> bool:
        # DNS-rebinding guard: only answer for names/addresses we expect.
        host = (self.headers.get("Host") or "").strip().lower()
        if host.startswith("["):
            name = host[1:].split("]", 1)[0]
        else:
            name = host.rsplit(":", 1)[0] if ":" in host else host
        return name in self.allowed_hosts

    def do_HEAD(self):  # noqa: N802
        self.do_GET()

    def do_GET(self):  # noqa: N802
        if not self._host_ok():
            self._send(421, b"unexpected Host header\n", "text/plain")
            return
        url = urlsplit(self.path)
        path = unquote(url.path)
        query = parse_qs(url.query)
        try:
            if path in STATIC_FILES:
                name, ctype = STATIC_FILES[path]
                self._send(200, (STATIC / name).read_bytes(), ctype)
            elif path == "/api/runs":
                self._json(runview.overview())
            elif path == "/api/stream":
                self._stream(query.get("run", [None])[0])
            elif path.startswith("/api/runs/"):
                self._run_api(path[len("/api/runs/"):].split("/"), query)
            else:
                self._send(404, b"not found\n", "text/plain")
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _run_api(self, parts: list[str], query: dict):
        run_dir = runview.run_path(parts[0])
        if run_dir is None:
            self._json({"error": "unknown run"}, 404)
            return
        if len(parts) == 1:
            self._json(runview.run_view(run_dir, True))
        elif len(parts) == 2 and parts[1] == "output":
            log = runview.run_file(run_dir, "output.log")
            body = runview.tail_text(log, 24000) if log else "(output.log is outside the run directory; not shown)\n"
            self._send(200, body.encode(), "text/plain; charset=utf-8")
        elif len(parts) == 4 and parts[1] == "check" and parts[3] in ("counterexample", "log"):
            rec = runview.check_record(run_dir, parts[2])
            if rec is None:
                self._json({"error": "unknown or unfinished check"}, 404)
            elif parts[3] == "counterexample":
                self._json(runview.counterexample(run_dir, parts[2]))
            else:
                p = runview.artifact_path(run_dir, rec.get("log"))
                body = runview.tail_text(p, 48000) if p else "(no log kept for this check)\n"
                self._send(200, body.encode(), "text/plain; charset=utf-8")
        else:
            self._json({"error": "not found"}, 404)

    def _stream(self, run_id: str | None):
        """Server-Sent Events: push the overview (and one run's detail) when they
        change. A browser connecting mid-run gets the current state at once."""
        run_dir = runview.run_path(run_id) if run_id else None
        self._headers(200, "text/event-stream")
        last: dict[str, str] = {}
        last_write = 0.0
        deadline = time.time() + 30 * 60  # browsers reconnect; bound thread lifetime
        while time.time() < deadline and not self.server.stopping.is_set():  # type: ignore[attr-defined]
            payloads = {"overview": runview.overview()}
            if run_dir is not None:
                payloads["run"] = runview.run_view(run_dir, True)
            chunks = []
            for name, value in payloads.items():
                if name == "overview":
                    value = dict(value, now=None)  # do not count the clock as a change
                data = json.dumps(value, separators=(",", ":"))
                digest = hashlib.sha1(data.encode()).hexdigest()
                if last.get(name) != digest:
                    last[name] = digest
                    chunks.append(f"event: {name}\ndata: {data}\n\n")
            if not chunks and time.time() - last_write > 15:
                chunks.append(": keepalive\n\n")
            if chunks:
                self.wfile.write("".join(chunks).encode())
                self.wfile.flush()
                last_write = time.time()
            self.server.stopping.wait(1.0)  # type: ignore[attr-defined]


class Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, addr, handler, stopping: threading.Event):
        self.stopping = stopping
        self.address_family = socket.AF_INET6 if ":" in addr[0] else socket.AF_INET
        super().__init__(addr, handler)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--port", type=int, default=DEFAULT_PORT)
    ap.add_argument("--host", action="append",
                    help="address to bind (repeatable; default: Tailscale IPv4 + 127.0.0.1)")
    ap.add_argument("--local", action="store_true", help="bind 127.0.0.1 only")
    ap.add_argument("--allow-host", action="append", default=[], help="extra accepted Host header name")
    ap.add_argument("--quiet", action="store_true", help="no request log")
    args = ap.parse_args()

    ts_ip, ts_names = (None, []) if args.local or args.host else tailscale_identity()
    if args.host:
        hosts = args.host
    elif args.local:
        hosts = ["127.0.0.1"]
    elif ts_ip:
        hosts = [ts_ip, "127.0.0.1"]
    else:
        hosts = ["127.0.0.1"]
        print("correctness-dashboard: Tailscale is unavailable (no `tailscale ip -4` in 100.64.0.0/10); "
              "serving on localhost only.", file=sys.stderr)
    for h in hosts:
        if h in ("0.0.0.0", "::"):
            ap.error("refusing to bind all interfaces; pass specific addresses")

    Handler.allowed_hosts = {h.lower() for h in [*hosts, "localhost", socket.gethostname(), *ts_names,
                                                 *args.allow_host]}
    Handler.quiet = args.quiet
    stopping = threading.Event()
    servers = []
    for h in hosts:
        try:
            servers.append(Server((h, args.port), Handler, stopping))
        except OSError as exc:
            print(f"correctness-dashboard: cannot bind {h}:{args.port}: {exc}", file=sys.stderr)
            for s in servers:
                s.server_close()
            return 1
    for s in servers:
        threading.Thread(target=s.serve_forever, kwargs={"poll_interval": 0.5}, daemon=True).start()

    runstore.runs_dir().mkdir(parents=True, exist_ok=True)
    print(f"correctness-dashboard: reading runs from {runstore.runs_dir()}")
    for h in hosts:
        shown = f"[{h}]" if ":" in h else h
        print(f"  http://{shown}:{args.port}/")
    if ts_ip and ts_names:
        print(f"  http://{ts_names[0]}:{args.port}/  (MagicDNS)")
    print("No authentication: anyone who can reach these addresses can read run results. Ctrl-C stops.",
          flush=True)

    done = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: done.set())
    try:
        done.wait()
    except KeyboardInterrupt:
        pass
    stopping.set()
    for s in servers:
        s.shutdown()
        s.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
