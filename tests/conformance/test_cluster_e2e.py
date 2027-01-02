"""Black-box cluster & TB5 RDMA E2E conformance suite against the compiled Rust binary."""
from __future__ import annotations

import json
import os
import re
import subprocess
import tempfile
import threading
import time
import unittest
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Optional

from tests.stubs import STOP_POLL_S, StubBackend
from tests.test_e2e import _http_call, _safe_health_ok, _stop_router_subprocess, _wait_until

_REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))


def _resolve_rust_bin() -> Optional[str]:
    env_bin = os.environ.get("ROUTER_BIN")
    if env_bin and os.path.isfile(env_bin) and os.access(env_bin, os.X_OK):
        return env_bin
    for candidate in (
        os.path.join(_REPO_ROOT, "target", "release", "mlx-router"),
        "/tmp/mlx-router-build/release/mlx-router",
    ):
        if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            return candidate
    return None


def _start_rust_router(bin_path: str, cfg: dict[str, Any], tmpdir: str):
    cfg_path = os.path.join(tmpdir, "router.json")
    with open(cfg_path, "w", encoding="utf-8") as f:
        json.dump(cfg, f)

    proc = subprocess.Popen(
        [bin_path, "-c", cfg_path],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert proc.stdout is not None
    deadline = time.monotonic() + 5.0
    listen_port: Optional[int] = None
    first_lines: list[str] = []
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            break
        line = proc.stdout.readline()
        if line:
            first_lines.append(line.strip())
            m = re.search(r"mlx-router\s+\S+\s+listening on\s+(?:\[[^\]]+\]|[^:\s]+):(\d+)\s+\((\d+) backends\)", line)
            if m:
                listen_port = int(m.group(1))
                break
        else:
            time.sleep(0.02)

    if listen_port is None:
        stderr_out = proc.stderr.read() if proc.stderr else ""
        proc.kill()
        proc.wait(timeout=2)
        raise AssertionError(
            f"mlx-router failed to bind (rc={proc.returncode}): stdout={first_lines!r}, stderr={stderr_out!r}"
        )

    if not _wait_until(lambda: _safe_health_ok("127.0.0.1", listen_port), timeout_s=3.0):
        proc.kill()
        proc.wait(timeout=2)
        raise AssertionError(f"mlx-router on port {listen_port} did not become healthy")
    return proc, listen_port


class _SwitchableStubBackend(StubBackend):
    """StubBackend extended with TP4 switch handlers and optional /v1/cache/rdma/offer 404 injection."""

    def __init__(self, *, offer_route_404: bool = False, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.offer_route_404 = offer_route_404
        self.internal_events: list[str] = []

    def start(self) -> "_SwitchableStubBackend":
        if self._httpd is not None:
            return self
        stub = self

        class _Threaded(ThreadingHTTPServer):
            daemon_threads = True
            allow_reuse_address = True

        class _Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt, *args):
                pass

            def _send_json(self, status: int, obj: Any) -> None:
                data = json.dumps(obj).encode("utf-8")
                self.close_connection = True
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(data)
                self.wfile.flush()

            def _send_bytes(self, status: int, ctype: str, data: bytes) -> None:
                self.close_connection = True
                self.send_response(status)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Connection", "close")
                self.end_headers()
                if data:
                    self.wfile.write(data)
                self.wfile.flush()

            def _check_internal_auth(self) -> bool:
                if not stub.internal_key:
                    return True
                auth = self.headers.get("Authorization") or ""
                bearer = auth[7:].strip() if auth.lower().startswith("bearer ") else ""
                if bearer == stub.internal_key:
                    return True
                self._send_json(401, {"error": "unauthorized"})
                return False

            def _handle(self) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length) if length > 0 else b""
                with stub._lock:
                    stub.requests.append(
                        {
                            "method": self.command,
                            "path": self.path,
                            "headers": dict(self.headers.items()),
                            "body": body,
                        }
                    )

                parsed_path = urllib.parse.urlsplit(self.path).path

                if parsed_path == "/health":
                    self._send_json(200 if stub.healthy else 503, {"status": "ok" if stub.healthy else "unhealthy"})
                    return

                if parsed_path == "/props" and self.command == "GET":
                    with stub._lock:
                        ver = stub.build_id
                        rdma = stub.cache_rdma
                    self._send_json(
                        200,
                        {
                            "settings": {"version": ver},
                            "cache_transfer": {"enabled": True, "http": True, "rdma": rdma},
                        },
                    )
                    return

                if parsed_path == "/metrics.json":
                    self._send_json(200, stub.metrics_payload)
                    return

                if parsed_path == "/v1/cache/rdma/quiesce" and self.command == "POST":
                    if not self._check_internal_auth():
                        return
                    with stub._lock:
                        stub.rdma_quiesce_count += 1
                        stub.internal_events.append("/v1/cache/rdma/quiesce")
                    self._send_json(200, {"ok": True})
                    return

                if parsed_path == "/v1/cache/rdma/offer" and self.command == "POST" and stub.offer_route_404:
                    self._send_json(404, {"error": "route not implemented"})
                    return

                if parsed_path.startswith("/v1/cache/rdma/"):
                    if not stub.cache_rdma:
                        self._send_json(404, {"error": "not found"})
                        return
                    if not self._check_internal_auth():
                        return
                    if parsed_path == "/v1/cache/rdma/offer" and self.command == "POST":
                        req_obj = json.loads(body.decode("utf-8")) if body else {}
                        if not isinstance(req_obj.get("peer_id"), str) or not req_obj["peer_id"]:
                            self._send_json(400, {"error": {"reason": "bad_request", "message": "Missing peer_id"}})
                            return
                        sid = req_obj.get("session_key", "")
                        with stub._lock:
                            blob = stub.cached_sessions.get(sid)
                            if blob is None:
                                self._send_json(404, {"error": {"reason": "cache_miss"}})
                                return
                            tx_id = f"tx-{len(stub.active_rdma_offers) + 1}"
                            offer = {
                                "transfer_id": tx_id,
                                "server_version": stub.build_id,
                                "byte_len": len(blob),
                                "import_peak": len(blob) + 1024,
                                "token_count": 512,
                                "rdma_dev": req_obj.get("rdma_dev", "rdma_en2"),
                                "qp_mode": "persistent",
                                "gid": "fe80::1",
                                "qpn": 1001,
                                "psn": 42,
                                "regions": [{"addr": 4096, "rkey": 12345, "len": len(blob)}],
                                "metadata_b64": "",
                                "expires_ms": int(req_obj.get("expires_ms", 15000)),
                            }
                            stub.active_rdma_offers[tx_id] = {"sid": sid, "offer": offer}
                        self._send_json(200, offer)
                        return
                    if parsed_path.startswith("/v1/cache/rdma/offer/") and self.command == "DELETE":
                        tx_id = parsed_path.rsplit("/", 1)[-1]
                        with stub._lock:
                            stub.active_rdma_offers.pop(tx_id, None)
                        self._send_json(200, {"unpinned": True, "transfer_id": tx_id})
                        return
                    if parsed_path == "/v1/cache/rdma/pull" and self.command == "POST":
                        req_obj = json.loads(body.decode("utf-8")) if body else {}
                        if not isinstance(req_obj.get("peer_id"), str) or not req_obj["peer_id"]:
                            self._send_json(400, {"error": {"reason": "bad_request", "message": "Missing peer_id"}})
                            return
                        offer = req_obj.get("offer") or {}
                        if offer.get("server_version") != stub.build_id:
                            self._send_json(409, {"error": {"reason": "version_mismatch"}})
                            return
                        if stub.import_no_room:
                            self._send_json(400, {"error": {"reason": "import_no_room"}})
                            return
                        sid = req_obj.get("session_key", "")
                        byte_len = int(offer.get("byte_len") or 0)
                        with stub._lock:
                            stub.cached_sessions[sid] = b"K" * byte_len
                        self._send_json(200, {"status": "imported", "bytes": byte_len, "rdma_ms": 1.1, "attach_ms": 0.2})
                        return
                    self._send_json(404, {"error": "not found"})
                    return

                if parsed_path.startswith("/v1/internal/"):
                    if not self._check_internal_auth():
                        return
                    if parsed_path == "/v1/internal/mode" and self.command == "GET":
                        with stub._lock:
                            rep = dict(stub.mode_state)
                            rep["build_id"] = stub.build_id
                            rep["cache_rdma"] = stub.cache_rdma
                            rep["clock_ms"] = int(time.time() * 1000)
                        self._send_json(200, rep)
                        return
                    req_obj = json.loads(body.decode("utf-8")) if body else {}
                    arg_n = int(req_obj.get("n") or 0)
                    if parsed_path == "/v1/internal/drain" and self.command == "POST":
                        with stub._lock:
                            stub.internal_events.append("/v1/internal/drain")
                            stub.mode_state["n"] = arg_n
                            stub.mode_state["high_water"] = max(stub.mode_state["high_water"], arg_n)
                            stub.mode_state["state"] = "draining"
                        self._send_json(200, {"drained": True})
                        return
                    if parsed_path == "/v1/internal/tp4" and self.command == "POST":
                        with stub._lock:
                            stub.internal_events.append("/v1/internal/tp4")
                            stub.mode_state["mode"] = "tp4"
                            stub.mode_state["n"] = arg_n
                            stub.mode_state["high_water"] = max(stub.mode_state["high_water"], arg_n)
                            stub.mode_state["state"] = "formed"
                            stub.mode_state["role"] = "leader"
                            stub.mode_state["peers"] = 1
                        self._send_json(200, {"ok": True})
                        return
                    if parsed_path == "/v1/internal/join" and self.command == "POST":
                        with stub._lock:
                            stub.internal_events.append("/v1/internal/join")
                            stub.mode_state["mode"] = "tp4"
                            stub.mode_state["n"] = arg_n
                            stub.mode_state["high_water"] = max(stub.mode_state["high_water"], arg_n)
                            stub.mode_state["state"] = "formed"
                            stub.mode_state["role"] = "follower"
                            stub.mode_state["peers"] = 1
                        self._send_json(200, {"ok": True})
                        return
                    if parsed_path == "/v1/internal/tp1" and self.command == "POST":
                        with stub._lock:
                            stub.internal_events.append("/v1/internal/tp1")
                            stub.mode_state["mode"] = "tp1"
                            stub.mode_state["state"] = "released"
                            stub.mode_state["role"] = "none"
                            stub.mode_state["peers"] = 0
                        self._send_json(200, {"ok": True})
                        return
                    if parsed_path == "/v1/internal/abort" and self.command == "POST":
                        with stub._lock:
                            stub.internal_events.append("/v1/internal/abort")
                            stub.mode_state["mode"] = "tp1"
                            stub.mode_state["state"] = "aborted"
                            stub.mode_state["role"] = "none"
                        self._send_json(200, {"ok": True})
                        return
                    self._send_json(404, {"error": "not found"})
                    return

                if parsed_path == "/v1/cache/export" and self.command == "POST":
                    req_obj = json.loads(body.decode("utf-8")) if body else {}
                    sid = req_obj.get("session_key") or ""
                    with stub._lock:
                        blob = stub.cached_sessions.get(sid)
                    if blob is None:
                        self._send_json(404, {"error": {"reason": "cache_miss"}})
                        return
                    self._send_bytes(200, "application/octet-stream", blob)
                    return

                if parsed_path == "/v1/cache/import" and self.command == "POST":
                    if stub.import_no_room:
                        self._send_json(400, {"error": {"reason": "import_no_room"}})
                        return
                    sid = self.headers.get("X-Session-Key") or "imported"
                    with stub._lock:
                        stub.cached_sessions[sid] = body
                    self._send_json(200, {"status": "imported", "bytes": len(body)})
                    return

                if parsed_path == "/v1/chat/completions" and self.command == "POST":
                    self._send_json(
                        200,
                        {
                            "id": "chatcmpl-stub",
                            "object": "chat.completion",
                            "choices": [{"index": 0, "message": {"role": "assistant", "content": "hello"}, "finish_reason": "stop"}],
                            "usage": {"prompt_tokens": 12, "prompt_tokens_details": {"cached_tokens": 4}, "completion_tokens": 8, "total_tokens": 20},
                        },
                    )
                    return

                self._send_json(404, {"error": {"message": f"unknown path {parsed_path}"}})

            def do_GET(self):
                self._handle()

            def do_POST(self):
                self._handle()

            def do_DELETE(self):
                self._handle()

        self._httpd = _Threaded((self._bind_host, self._bind_port), _Handler)
        self._thread = threading.Thread(target=self._httpd.serve_forever, args=(STOP_POLL_S,), daemon=True)
        self._thread.start()
        return self


def _cluster_cfg(
    *,
    s1: StubBackend,
    s2: StubBackend,
    layout_dir: str,
    internal_key_file: str,
    cache_transfer_key_file: Optional[str] = None,
    switcher_enabled: bool = False,
) -> dict[str, Any]:
    ct_key_file = cache_transfer_key_file if cache_transfer_key_file is not None else internal_key_file
    return {
        "listen": "127.0.0.1:0",
        "title": "Cluster E2E",
        "backends": [
            {"name": "S1", "url": s1.url, "box": "studio1", "mem_total_gb": 256},
            {"name": "S2", "url": s2.url, "box": "studio2", "mem_total_gb": 256},
        ],
        "sampler": {"interval_s": 0.2, "history": 10},
        "display": {"enabled": False},
        "cluster": {
            "enabled": True,
            "layout_dir": layout_dir,
            "internal_key_file": internal_key_file,
            "cache_transfer_key_file": ct_key_file,
            "node_addrs": {"studio1": "127.0.0.1", "studio2": "127.0.0.1"},
            "rdma_links": [
                {
                    "a": "studio1",
                    "a_dev": "rdma_en2",
                    "a_ip": "127.0.0.1",
                    "b": "studio2",
                    "b_dev": "rdma_en2",
                    "b_ip": "127.0.0.1",
                }
            ],
            "peer_fetch": {
                "enabled": True,
                "transport": "auto",
                "timeout_s": 5.0,
                "offer_grace_ms": 5000,
                "min_bytes_per_s": 50000000,
            },
            "mover": {"enabled": False, "interval_s": 1.0, "max_concurrent": 1},
            "switcher": {
                "enabled": switcher_enabled,
                "leader": "S1",
                "up_stable_s": 0.0,
                "calm_s": 0.0,
                "backoff_s": 0.5,
                "hold_max_s": 2.0,
                "down_drain_s": 2.0,
                "recover_hold_s": 5.0,
                "recover_hold_max": 8,
                "tp4_floor_mib": 16384,
            },
            "watchdog": {"enabled": False, "poll_s": 5.0, "stall_s": 120.0, "prefill_stall_s": 300.0},
        },
    }


def _last_session_key(stub: StubBackend) -> str:
    for r in reversed(stub.requests):
        if r["method"] == "POST" and r["path"] == "/v1/chat/completions":
            for k, v in r["headers"].items():
                if k.lower() == "x-session-key":
                    return v
    raise AssertionError("X-Session-Key not found in stub requests")


class TestClusterConformanceE2E(unittest.TestCase):
    def setUp(self) -> None:
        self.rust_bin = _resolve_rust_bin()
        if not self.rust_bin:
            self.skipTest("Rust mlx-router binary not found (set ROUTER_BIN)")

    def test_rdma_happy_path_offer_pull_and_unpin(self):
        internal_secret = "cluster-internal-secret-111"
        s1 = _SwitchableStubBackend(internal_key=internal_secret, build_id="b-100", cache_rdma=True)
        s2 = _SwitchableStubBackend(internal_key=internal_secret, build_id="b-100", cache_rdma=True)

        with s1, s2, tempfile.TemporaryDirectory() as tmpdir:
            layout_dir = os.path.join(tmpdir, "layout")
            os.makedirs(layout_dir, exist_ok=True)
            with open(os.path.join(layout_dir, "fetch.on"), "w", encoding="utf-8") as f:
                f.write("")
            ikey_path = os.path.join(tmpdir, "internal.key")
            with open(ikey_path, "w", encoding="utf-8") as f:
                f.write(internal_secret + "\n")

            cfg = _cluster_cfg(s1=s1, s2=s2, layout_dir=layout_dir, internal_key_file=ikey_path)
            proc, port = _start_rust_router(self.rust_bin, cfg, tmpdir)
            try:
                msg1 = {"role": "user", "content": "rdma migrate root"}
                st, hdrs, _ = _http_call(
                    "127.0.0.1",
                    port,
                    "POST",
                    "/v1/chat/completions",
                    {"model": "stub", "messages": [msg1]},
                    headers={"X-DS41-Pin-Group": "S1"},
                )
                self.assertEqual(st, 200)
                self.assertEqual(hdrs.get("x-ds41-group"), "S1")
                sid = _last_session_key(s1)
                s1.cached_sessions[sid] = b"RDMA-KV-DATA-" * 64

                # Drain S1 so turn 2 migrates to S2 and triggers direct TB5 RDMA transfer.
                with open(os.path.join(layout_dir, "drain.S1"), "w", encoding="utf-8") as f:
                    f.write("")

                st2, hdrs2, _ = _http_call(
                    "127.0.0.1",
                    port,
                    "POST",
                    "/v1/chat/completions",
                    {
                        "model": "stub",
                        "messages": [msg1, {"role": "assistant", "content": "hello"}, {"role": "user", "content": "turn2"}],
                    },
                )
                self.assertEqual(st2, 200)
                self.assertEqual(hdrs2.get("x-ds41-group"), "S2")

                self.assertIn(sid, s2.cached_sessions)
                self.assertEqual(len(s1.active_rdma_offers), 0)

                s1_paths = [(r["method"], r["path"]) for r in s1.requests]
                s2_paths = [(r["method"], r["path"]) for r in s2.requests]
                self.assertIn(("POST", "/v1/cache/rdma/offer"), s1_paths)
                self.assertTrue(
                    any(m == "DELETE" and p.startswith("/v1/cache/rdma/offer/") and "clean=1" in p for m, p in s1_paths),
                    s1_paths,
                )
                self.assertIn(("POST", "/v1/cache/rdma/pull"), s2_paths)
                self.assertNotIn(("POST", "/v1/cache/import"), s2_paths)

                _, _, raw_stats = _http_call("127.0.0.1", port, "GET", "/stats.json")
                self.assertNotIn(internal_secret.encode("utf-8"), raw_stats)
                cluster = json.loads(raw_stats)["cluster"]
                self.assertTrue(cluster["enabled"])
                self.assertEqual(cluster["peer_fetch"]["rdma"], 1)
                self.assertEqual(cluster["peer_fetch"]["relay"], 0)
                self.assertEqual(cluster["peer_fetch"]["imported"], 1)
            finally:
                rc = _stop_router_subprocess(proc)
            self.assertEqual(rc, 0)

    def test_import_no_room_terminal_refusal_no_relay_fallback(self):
        internal_secret = "cluster-internal-secret-222"
        s1 = _SwitchableStubBackend(internal_key=internal_secret, build_id="b-100", cache_rdma=True)
        s2 = _SwitchableStubBackend(
            internal_key=internal_secret, build_id="b-100", cache_rdma=True, import_no_room=True
        )

        with s1, s2, tempfile.TemporaryDirectory() as tmpdir:
            layout_dir = os.path.join(tmpdir, "layout")
            os.makedirs(layout_dir, exist_ok=True)
            with open(os.path.join(layout_dir, "fetch.on"), "w", encoding="utf-8") as f:
                f.write("")
            ikey_path = os.path.join(tmpdir, "internal.key")
            with open(ikey_path, "w", encoding="utf-8") as f:
                f.write(internal_secret + "\n")

            cfg = _cluster_cfg(s1=s1, s2=s2, layout_dir=layout_dir, internal_key_file=ikey_path)
            proc, port = _start_rust_router(self.rust_bin, cfg, tmpdir)
            try:
                msg1 = {"role": "user", "content": "no room root"}
                st, _, _ = _http_call(
                    "127.0.0.1",
                    port,
                    "POST",
                    "/v1/chat/completions",
                    {"model": "stub", "messages": [msg1]},
                    headers={"X-DS41-Pin-Group": "S1"},
                )
                self.assertEqual(st, 200)
                sid = _last_session_key(s1)
                s1.cached_sessions[sid] = b"BIG-KV-" * 100

                with open(os.path.join(layout_dir, "drain.S1"), "w", encoding="utf-8") as f:
                    f.write("")

                st2, hdrs2, _ = _http_call(
                    "127.0.0.1",
                    port,
                    "POST",
                    "/v1/chat/completions",
                    {
                        "model": "stub",
                        "messages": [msg1, {"role": "assistant", "content": "hello"}, {"role": "user", "content": "turn2"}],
                    },
                )
                self.assertEqual(st2, 200)
                self.assertEqual(hdrs2.get("x-ds41-group"), "S2")

                # Offer was unpinned cleanly and relay import was NEVER attempted.
                self.assertEqual(len(s1.active_rdma_offers), 0)
                self.assertTrue(
                    any(r["method"] == "DELETE" and r["path"].startswith("/v1/cache/rdma/offer/") for r in s1.requests)
                )
                self.assertFalse(any(r["path"] == "/v1/cache/import" for r in s2.requests))

                _, _, raw_stats = _http_call("127.0.0.1", port, "GET", "/stats.json")
                pf = json.loads(raw_stats)["cluster"]["peer_fetch"]
                self.assertEqual(pf["fallback"], 0)
                self.assertEqual(pf["relay"], 0)
                self.assertEqual(pf["failed"], 1)
            finally:
                rc = _stop_router_subprocess(proc)
            self.assertEqual(rc, 0)

    def test_route_404_on_rdma_offer_falls_back_to_relay(self):
        internal_secret = "cluster-internal-secret-333"
        s1 = _SwitchableStubBackend(
            internal_key=internal_secret, build_id="b-100", cache_rdma=True, offer_route_404=True
        )
        s2 = _SwitchableStubBackend(internal_key=internal_secret, build_id="b-100", cache_rdma=True)

        with s1, s2, tempfile.TemporaryDirectory() as tmpdir:
            layout_dir = os.path.join(tmpdir, "layout")
            os.makedirs(layout_dir, exist_ok=True)
            with open(os.path.join(layout_dir, "fetch.on"), "w", encoding="utf-8") as f:
                f.write("")
            ikey_path = os.path.join(tmpdir, "internal.key")
            with open(ikey_path, "w", encoding="utf-8") as f:
                f.write(internal_secret + "\n")

            cfg = _cluster_cfg(s1=s1, s2=s2, layout_dir=layout_dir, internal_key_file=ikey_path)
            proc, port = _start_rust_router(self.rust_bin, cfg, tmpdir)
            try:
                msg1 = {"role": "user", "content": "fallback 404 root"}
                st, _, _ = _http_call(
                    "127.0.0.1",
                    port,
                    "POST",
                    "/v1/chat/completions",
                    {"model": "stub", "messages": [msg1]},
                    headers={"X-DS41-Pin-Group": "S1"},
                )
                self.assertEqual(st, 200)
                sid = _last_session_key(s1)
                payload = b"RELAY-KV-BLOB-" * 128
                s1.cached_sessions[sid] = payload

                with open(os.path.join(layout_dir, "drain.S1"), "w", encoding="utf-8") as f:
                    f.write("")

                st2, hdrs2, _ = _http_call(
                    "127.0.0.1",
                    port,
                    "POST",
                    "/v1/chat/completions",
                    {
                        "model": "stub",
                        "messages": [msg1, {"role": "assistant", "content": "hello"}, {"role": "user", "content": "turn2"}],
                    },
                )
                self.assertEqual(st2, 200)
                self.assertEqual(hdrs2.get("x-ds41-group"), "S2")
                self.assertEqual(s2.cached_sessions.get(sid), payload)
                self.assertTrue(any(r["path"] == "/v1/cache/rdma/offer" for r in s1.requests))
                self.assertTrue(any(r["path"] == "/v1/cache/import" for r in s2.requests))

                _, _, raw_stats = _http_call("127.0.0.1", port, "GET", "/stats.json")
                pf = json.loads(raw_stats)["cluster"]["peer_fetch"]
                self.assertEqual(pf["fallback"], 1)
                self.assertEqual(pf["relay"], 1)
                self.assertEqual(pf["imported"], 1)
            finally:
                rc = _stop_router_subprocess(proc)
            self.assertEqual(rc, 0)

    def test_mixed_build_id_skips_kv_transfer_cleanly(self):
        internal_secret = "cluster-internal-secret-444"
        s1 = _SwitchableStubBackend(internal_key=internal_secret, build_id="build-alpha", cache_rdma=True)
        s2 = _SwitchableStubBackend(internal_key=internal_secret, build_id="build-beta", cache_rdma=True)

        with s1, s2, tempfile.TemporaryDirectory() as tmpdir:
            layout_dir = os.path.join(tmpdir, "layout")
            os.makedirs(layout_dir, exist_ok=True)
            with open(os.path.join(layout_dir, "fetch.on"), "w", encoding="utf-8") as f:
                f.write("")
            ikey_path = os.path.join(tmpdir, "internal.key")
            with open(ikey_path, "w", encoding="utf-8") as f:
                f.write(internal_secret + "\n")

            cfg = _cluster_cfg(s1=s1, s2=s2, layout_dir=layout_dir, internal_key_file=ikey_path)
            proc, port = _start_rust_router(self.rust_bin, cfg, tmpdir)
            try:
                msg1 = {"role": "user", "content": "mixed build root"}
                st, _, _ = _http_call(
                    "127.0.0.1",
                    port,
                    "POST",
                    "/v1/chat/completions",
                    {"model": "stub", "messages": [msg1]},
                    headers={"X-DS41-Pin-Group": "S1"},
                )
                self.assertEqual(st, 200)
                sid = _last_session_key(s1)
                s1.cached_sessions[sid] = b"SHOULD-NOT-TRANSFER"

                with open(os.path.join(layout_dir, "drain.S1"), "w", encoding="utf-8") as f:
                    f.write("")

                st2, hdrs2, _ = _http_call(
                    "127.0.0.1",
                    port,
                    "POST",
                    "/v1/chat/completions",
                    {
                        "model": "stub",
                        "messages": [msg1, {"role": "assistant", "content": "hello"}, {"role": "user", "content": "turn2"}],
                    },
                )
                self.assertEqual(st2, 200)
                self.assertEqual(hdrs2.get("x-ds41-group"), "S2")
                self.assertNotIn(sid, s2.cached_sessions)
                self.assertFalse(any(r["path"] == "/v1/cache/rdma/offer" for r in s1.requests))
                self.assertFalse(any(r["path"] == "/v1/cache/import" for r in s2.requests))

                _, _, raw_stats = _http_call("127.0.0.1", port, "GET", "/stats.json")
                pf = json.loads(raw_stats)["cluster"]["peer_fetch"]
                self.assertEqual(pf["imported"], 0)
                self.assertEqual(pf["fallback"], 0)
                self.assertEqual(pf["failed"], 1)
            finally:
                rc = _stop_router_subprocess(proc)
            self.assertEqual(rc, 0)

    def test_switcher_tp1_to_tp4_quiesces_rdma_and_exposes_secret_free_stats(self):
        internal_secret = "cluster-internal-secret-555"
        s1 = _SwitchableStubBackend(internal_key=internal_secret, build_id="b-100", cache_rdma=True)
        s2 = _SwitchableStubBackend(internal_key=internal_secret, build_id="b-100", cache_rdma=True)

        with s1, s2, tempfile.TemporaryDirectory() as tmpdir:
            layout_dir = os.path.join(tmpdir, "layout")
            os.makedirs(layout_dir, exist_ok=True)
            with open(os.path.join(layout_dir, "switch.on"), "w", encoding="utf-8") as f:
                f.write("")
            ikey_path = os.path.join(tmpdir, "internal.key")
            with open(ikey_path, "w", encoding="utf-8") as f:
                f.write(internal_secret + "\n")

            cfg = _cluster_cfg(
                s1=s1,
                s2=s2,
                layout_dir=layout_dir,
                internal_key_file=ikey_path,
                switcher_enabled=True,
            )
            proc, port = _start_rust_router(self.rust_bin, cfg, tmpdir)
            try:
                self.assertTrue(
                    _wait_until(
                        lambda: json.loads(_http_call("127.0.0.1", port, "GET", "/stats.json")[2])["cluster"]["mode"] == "tp4",
                        timeout_s=6.0,
                    ),
                    "SwitchController did not transition to tp4",
                )

                _, _, raw_stats = _http_call("127.0.0.1", port, "GET", "/stats.json")
                self.assertNotIn(internal_secret.encode("utf-8"), raw_stats)
                cluster = json.loads(raw_stats)["cluster"]
                self.assertTrue(cluster["enabled"])
                self.assertEqual(cluster["mode"], "tp4")
                self.assertGreaterEqual(cluster["N"], 1)
                self.assertEqual(cluster["leader"], "S1")
                self.assertGreaterEqual(cluster["switcher"]["switches_up"], 1)

                # Verify quiesce was called BEFORE drain/tp4 on S1 and BEFORE drain/join on S2.
                self.assertGreaterEqual(s1.rdma_quiesce_count, 1)
                self.assertGreaterEqual(s2.rdma_quiesce_count, 1)
                self.assertLess(
                    s1.internal_events.index("/v1/cache/rdma/quiesce"),
                    s1.internal_events.index("/v1/internal/drain"),
                )
                self.assertLess(
                    s1.internal_events.index("/v1/internal/drain"),
                    s1.internal_events.index("/v1/internal/tp4"),
                )
                self.assertLess(
                    s2.internal_events.index("/v1/cache/rdma/quiesce"),
                    s2.internal_events.index("/v1/internal/drain"),
                )
                self.assertLess(
                    s2.internal_events.index("/v1/internal/drain"),
                    s2.internal_events.index("/v1/internal/join"),
                )

                # Requests in TP4 route to leader S1 only.
                st, hdrs, _ = _http_call(
                    "127.0.0.1",
                    port,
                    "POST",
                    "/v1/chat/completions",
                    {"model": "stub", "messages": [{"role": "user", "content": "tp4 turn"}]},
                )
                self.assertEqual(st, 200)
                self.assertEqual(hdrs.get("x-ds41-group"), "S1")
            finally:
                rc = _stop_router_subprocess(proc)
            self.assertEqual(rc, 0)


if __name__ == "__main__":
    unittest.main()
