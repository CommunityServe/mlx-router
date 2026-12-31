"""End-to-end tests running real `mlx-router -c ...` server subprocesses."""
from __future__ import annotations

import http.client
import json
import os
import re
import signal
import socket
import subprocess
import tempfile
import time
import unittest
from typing import Any, Optional

from tests.stubs import StubBackend, StubRelay

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _rich_metrics_payload(gpu: float = 42.0, mem_mb: float = 65536.0) -> dict[str, Any]:
    return {
        "gauges": {
            "process_start_time_seconds": time.time() - 60.0,
            "generation_tokens_live": 120,
            "prefill_tokens_live": 32,
            "requests_running": 1,
            "requests_waiting": 0,
            "requests_prefilling": 0,
            "memory_mb": mem_mb,
            "gpu_utilization_pct": gpu,
        },
        "counters": {
            "generation_tokens_total": 500,
            "prefill_tokens_total": 1000,
            "prefix_cache_hits_total": 8,
            "prefix_cache_queries_total": 10,
            "requests_total": 4,
        },
        "histograms": {
            "decode_time_seconds": {"buckets": [{"le": "+Inf", "count": 4}], "sum": 5.0, "count": 4},
            "prefill_time_seconds": {"buckets": [{"le": "+Inf", "count": 4}], "sum": 1.0, "count": 4},
            "time_to_first_token_ms": {
                "buckets": [
                    {"le": 10.0, "count": 1},
                    {"le": 50.0, "count": 3},
                    {"le": 100.0, "count": 4},
                    {"le": "+Inf", "count": 4},
                ],
                "sum": 120.0,
                "count": 4,
            },
        },
        "sessions": [
            {
                "phase": "decode",
                "context_tokens": 256,
                "cached_tokens": 128,
                "generated_tokens": 32,
                "client": "127.0.0.1",
            }
        ],
        "recent_requests": [],
    }


def _http_call(
    host: str,
    port: int,
    method: str,
    path: str,
    body: Any = None,
    headers: Optional[dict[str, str]] = None,
    timeout: float = 5.0,
) -> tuple[int, dict[str, str], bytes]:
    conn = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        hdrs = dict(headers or {})
        raw: Optional[bytes] = None
        if isinstance(body, (dict, list)):
            raw = json.dumps(body).encode("utf-8")
            hdrs.setdefault("Content-Type", "application/json")
        elif isinstance(body, (bytes, bytearray)):
            raw = bytes(body)
        conn.request(method, path, body=raw, headers=hdrs)
        resp = conn.getresponse()
        resp_hdrs = {k.lower(): v for k, v in resp.getheaders()}
        return resp.status, resp_hdrs, resp.read()
    finally:
        conn.close()


def _wait_until(predicate, timeout_s: float = 4.0, step_s: float = 0.05) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        val = predicate()
        if val:
            return True
        time.sleep(step_s)
    return bool(predicate())


def _non_loopback_ipv4() -> Optional[str]:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.connect(("10.255.255.255", 1))
        ip = sock.getsockname()[0]
    except OSError:
        return None
    finally:
        sock.close()
    if not ip or ip.startswith("127.") or ip == "0.0.0.0":
        return None
    return ip


def _start_router_subprocess(cfg: dict[str, Any], tmpdir: str, extra_env: Optional[dict[str, str]] = None):
    cfg_path = os.path.join(tmpdir, "router.json")
    with open(cfg_path, "w", encoding="utf-8") as f:
        json.dump(cfg, f)

    env = os.environ.copy()
    if extra_env:
        env.update(extra_env)

    router_bin = os.environ.get("ROUTER_BIN")
    if not router_bin:
        default_bin = os.path.join(ROOT, "target", "release", "mlx-router")
        if os.path.isfile(default_bin):
            router_bin = default_bin
        else:
            raise AssertionError(
                "mlx-router binary not found: set ROUTER_BIN or run `cargo build --release`"
            )
    cmd = [router_bin, "-c", cfg_path]
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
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
            m = re.search(r"listening on (?:\[[^\]]+\]|[^:\s]+):(\d+)", line)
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
            f"mlx-router subprocess failed to bind (rc={proc.returncode}): "
            f"stdout={first_lines!r}, stderr={stderr_out!r}"
        )

    # Confirm HTTP socket accepts /health before returning
    ready = _wait_until(
        lambda: _safe_health_ok("127.0.0.1", listen_port),
        timeout_s=3.0,
    )
    if not ready:
        proc.kill()
        proc.wait(timeout=2)
        raise AssertionError(f"mlx-router on port {listen_port} did not become healthy")
    return proc, listen_port


def _safe_health_ok(host: str, port: int) -> bool:
    try:
        st, _, _ = _http_call(host, port, "GET", "/health", timeout=0.5)
        return st == 200
    except OSError:
        return False


def _stop_router_subprocess(proc: subprocess.Popen) -> int:
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
    try:
        rc = proc.wait(timeout=5.0)
    except subprocess.TimeoutExpired:
        proc.kill()
        rc = proc.wait(timeout=2.0)
    if proc.stdout is not None:
        proc.stdout.close()
    if proc.stderr is not None:
        proc.stderr.close()
    return rc


class TestE2E(unittest.TestCase):
    def test_full_surface_display_enabled_and_clean_shutdown(self):
        router_secret = "e2e-router-secret-991"
        ingest_secret = "e2e-ingest-secret-772"
        relay_secret = "e2e-relay-secret-553"

        direct_row = {
            "id": "direct-srv-1",
            "ts_end": time.time(),
            "path": "/v1/chat/completions",
            "stream": False,
            "outcome": "success",
            "router_id": None,
            "prompt_tokens": 14,
            "cached_tokens": 4,
            "generation_tokens": 9,
            "ttft_ms": 11.0,
            "dur_ms": 25.0,
            "client": "127.0.0.1",
            "peer": "127.0.0.1",
            "prompt_tail": "direct backend prompt tail",
        }

        s1 = StubBackend(
            auth_key=router_secret,
            metrics_payload=_rich_metrics_payload(gpu=35.0, mem_mb=49152.0),
            recent_requests=[direct_row],
        )
        s2 = StubBackend(
            auth_key=router_secret,
            metrics_payload=_rich_metrics_payload(gpu=55.0, mem_mb=98304.0),
            recent_requests=[],
        )
        relay = StubRelay(required_key=relay_secret)

        with s1, s2, relay, tempfile.TemporaryDirectory() as tmpdir:
            ingest_key_file = os.path.join(tmpdir, "ingest.key")
            mirror_key_file = os.path.join(tmpdir, "mirror.key")
            state_file = os.path.join(tmpdir, "display_state.json")
            request_log_path = os.path.join(tmpdir, "requests.jsonl")
            sticky_file = os.path.join(tmpdir, "sticky.json")

            with open(ingest_key_file, "w", encoding="utf-8") as f:
                f.write(ingest_secret + "\n")
            with open(mirror_key_file, "w", encoding="utf-8") as f:
                f.write(relay_secret + "\n")

            cfg = {
                "listen": "0.0.0.0:0",
                "title": "E2E Studio Cluster",
                "api_key_env": "MLX_ROUTER_E2E_KEY",
                "read_timeout_s": 10,
                "probe_ttl_s": 0.5,
                "backends": [
                    {"name": "S1", "url": s1.url, "box": "studio1", "mem_total_gb": 256},
                    {"name": "S2", "url": s2.url, "box": "studio2", "mem_total_gb": 256},
                ],
                "sticky": {"table_size": 256, "file": sticky_file},
                "request_log": {"path": request_log_path, "max_mb": 16},
                "feed": {"size": 100, "prompt_tail_chars": 200},
                "sampler": {"interval_s": 0.2, "history": 30},
                "display": {
                    "enabled": True,
                    "nodes": ["studio1", "studio2"],
                    "layout": "auto",
                    "rotate_s": 15,
                    "ttl_s": 10,
                    "ingest_key_file": ingest_key_file,
                    "state_file": state_file,
                    "dim": None,
                    "tz": "UTC",
                    "mirror": {
                        "enabled": True,
                        "url": relay.url,
                        "key_file": mirror_key_file,
                    },
                },
            }

            proc, port = _start_router_subprocess(
                cfg,
                tmpdir,
                extra_env={"MLX_ROUTER_E2E_KEY": router_secret},
            )
            try:
                # 1. GET / -> 302 redirect to /dashboard
                st, hdrs, _ = _http_call("127.0.0.1", port, "GET", "/")
                self.assertEqual(st, 302)
                self.assertEqual(hdrs.get("location"), "/dashboard")

                # 2. GET /health -> 200 {"status": "ok"}
                st, _, raw = _http_call("127.0.0.1", port, "GET", "/health")
                self.assertEqual(st, 200)
                self.assertEqual(json.loads(raw), {"status": "ok"})

                # 3. GET /stats.json -> valid shape, no secrets leaked
                st, _, raw = _http_call("127.0.0.1", port, "GET", "/stats.json")
                self.assertEqual(st, 200)
                stats = json.loads(raw)
                self.assertEqual(stats["title"], "E2E Studio Cluster")
                self.assertIn("S1", stats["groups"])
                self.assertIn("S2", stats["groups"])
                for secret in (router_secret, ingest_secret, relay_secret):
                    self.assertNotIn(secret.encode("utf-8"), raw)

                # 4. GET /backends.json -> valid §5.1 shape once sampled, NO recent_requests
                self.assertTrue(
                    _wait_until(
                        lambda: json.loads(_http_call("127.0.0.1", port, "GET", "/backends.json")[2])["backends"]["S1"]["ok"],
                        timeout_s=3.0,
                    ),
                    "sampler did not populate S1 in /backends.json",
                )
                st, _, raw = _http_call("127.0.0.1", port, "GET", "/backends.json")
                self.assertEqual(st, 200)
                self.assertNotIn(b"recent_requests", raw)
                backends_doc = json.loads(raw)
                self.assertIn("now", backends_doc)
                self.assertEqual(backends_doc["interval_s"], 0.2)
                for bname in ("S1", "S2"):
                    binfo = backends_doc["backends"][bname]
                    for key in ("at", "box", "ok", "latest", "series", "window_5m", "sessions"):
                        self.assertIn(key, binfo)
                    self.assertNotIn("recent_requests", binfo)

                # 5. GET /metrics.json?node=studio1 -> 200; ?node=nope -> 404
                st, _, raw = _http_call("127.0.0.1", port, "GET", "/metrics.json?node=studio1")
                self.assertEqual(st, 200)
                m_doc = json.loads(raw)
                self.assertIn("gauges", m_doc)
                self.assertIn("recent_requests", m_doc)  # loopback has feed auth

                st, _, _ = _http_call("127.0.0.1", port, "GET", "/metrics.json?node=nope")
                self.assertEqual(st, 404)

                # 6. Dashboard static assets + traversal block
                for dash_path, expected_ctype in (
                    ("/dashboard", "text/html"),
                    ("/dashboard/app.js", "javascript"),
                    ("/dashboard/style.css", "text/css"),
                ):
                    st, hdrs, body = _http_call("127.0.0.1", port, "GET", dash_path)
                    self.assertEqual(st, 200, dash_path)
                    self.assertIn(expected_ctype, hdrs.get("content-type", ""))
                    self.assertTrue(len(body) > 0)

                for trav in ("/dashboard/../config.py", "/dashboard/%2e%2e/config.py"):
                    st, _, _ = _http_call("127.0.0.1", port, "GET", trav)
                    self.assertEqual(st, 404, trav)

                # 7. Display state, PNGs (all 5 layouts + invalid), RGB (24576 bytes)
                st, _, raw = _http_call("127.0.0.1", port, "GET", "/display/state.json")
                self.assertEqual(st, 200)
                dstate = json.loads(raw)
                self.assertEqual(dstate["layouts"], ["rows", "cols", "quad", "spark", "focus"])
                self.assertEqual([n["name"] for n in dstate["nodes"]], ["studio1", "studio2"])
                self.assertIn("mirror", dstate)
                for secret in (router_secret, ingest_secret, relay_secret):
                    self.assertNotIn(secret.encode("utf-8"), raw)

                for layout_name in dstate["layouts"]:
                    st, hdrs, png_bytes = _http_call(
                        "127.0.0.1", port, "GET", f"/display/frame.png?layout={layout_name}"
                    )
                    self.assertEqual(st, 200, layout_name)
                    self.assertEqual(hdrs.get("content-type"), "image/png")
                    self.assertTrue(png_bytes.startswith(b"\x89PNG\r\n\x1a\n"), layout_name)

                st, _, _ = _http_call("127.0.0.1", port, "GET", "/display/frame.png?layout=invalid")
                self.assertEqual(st, 400)

                st, hdrs, rgb_before = _http_call("127.0.0.1", port, "GET", "/display/frame.rgb?layout=rows")
                self.assertEqual(st, 200)
                self.assertEqual(hdrs.get("content-type"), "application/octet-stream")
                self.assertEqual(len(rgb_before), 24576)

                # 8. POST /display/select, POST /layout, POST /display/mirror
                st, _, raw = _http_call("127.0.0.1", port, "POST", "/display/select", {"layout": "quad"})
                self.assertEqual(st, 200)
                self.assertEqual(json.loads(raw)["layout"], "quad")

                st, _, _ = _http_call("127.0.0.1", port, "POST", "/display/select", {"layout": "nope"})
                self.assertEqual(st, 400)

                st, _, raw = _http_call("127.0.0.1", port, "POST", "/display/select", {"layout": "auto"})
                self.assertEqual(st, 200)
                self.assertEqual(json.loads(raw)["layout"], "auto")

                st, _, _ = _http_call("127.0.0.1", port, "POST", "/layout", {"layout": "spark"})
                self.assertEqual(st, 401)
                st, _, _ = _http_call(
                    "127.0.0.1", port, "POST", "/layout", {"layout": "spark"}, headers={"X-Api-Key": "wrong"}
                )
                self.assertEqual(st, 401)
                st, _, raw = _http_call(
                    "127.0.0.1",
                    port,
                    "POST",
                    "/layout",
                    {"layout": "spark"},
                    headers={"X-Api-Key": ingest_secret},
                )
                self.assertEqual(st, 200)
                self.assertEqual(json.loads(raw)["layout"], "spark")

                # 9. Relay mirror received at least one 24576-byte frame with X-Api-Key
                self.assertTrue(
                    _wait_until(lambda: len(relay.frames) >= 1, timeout_s=3.5),
                    "StubRelay did not receive mirrored frame",
                )
                first_frame = relay.frames[0]
                self.assertEqual(first_frame["path"], "/frame")
                self.assertEqual(first_frame["query"], "fmt=888")
                self.assertEqual(first_frame["headers"].get("X-Api-Key"), relay_secret)
                self.assertEqual(len(first_frame["body"]), 24576)

                st, _, raw = _http_call("127.0.0.1", port, "POST", "/display/mirror", {"enabled": False})
                self.assertEqual(st, 200)
                self.assertFalse(json.loads(raw)["enabled"])
                st, _, raw = _http_call("127.0.0.1", port, "POST", "/display/mirror", {"enabled": True})
                self.assertEqual(st, 200)
                self.assertTrue(json.loads(raw)["enabled"])

                # 10. POST /ingest auth rejection and live frame change
                ingest_payload = {
                    "node": "studio1",
                    "gpu": 88,
                    "mem_gb": 180.0,
                    "mem_total_gb": 256,
                    "dec": 95.4,
                    "pre": 1420.0,
                    "running": 2,
                    "serving": True,
                    "temp": 71,
                    "watts": 210,
                    "cpu": 45,
                }
                st, _, _ = _http_call("127.0.0.1", port, "POST", "/ingest", ingest_payload)
                self.assertEqual(st, 401)
                st, _, _ = _http_call(
                    "127.0.0.1", port, "POST", "/ingest", ingest_payload, headers={"X-Api-Key": "bad-key"}
                )
                self.assertEqual(st, 401)
                st, _, _ = _http_call(
                    "127.0.0.1", port, "POST", "/ingest", ingest_payload, headers={"X-Api-Key": ingest_secret}
                )
                self.assertEqual(st, 200)

                st, _, rgb_after = _http_call("127.0.0.1", port, "GET", "/display/frame.rgb?layout=rows")
                self.assertEqual(st, 200)
                self.assertEqual(len(rgb_after), 24576)
                self.assertNotEqual(rgb_before, rgb_after)

                # 11. Forwarded chat completions (non-streaming + streaming SSE + sticky routing)
                msg1 = {"role": "user", "content": "e2e sticky conversation root"}
                st, hdrs1, raw1 = _http_call(
                    "127.0.0.1",
                    port,
                    "POST",
                    "/v1/chat/completions",
                    {"model": "stub-model", "messages": [msg1]},
                )
                self.assertEqual(st, 200)
                group1 = hdrs1.get("x-ds41-group")
                self.assertIn(group1, ("S1", "S2"))
                self.assertEqual(json.loads(raw1)["choices"][0]["message"]["content"], "hello")

                # Follow-up turn in same conversation must route to the same sticky group
                st, hdrs2, raw2 = _http_call(
                    "127.0.0.1",
                    port,
                    "POST",
                    "/v1/chat/completions",
                    {
                        "model": "stub-model",
                        "stream": True,
                        "messages": [
                            msg1,
                            {"role": "assistant", "content": "hello"},
                            {"role": "user", "content": "e2e follow-up tail"},
                        ],
                    },
                )
                self.assertEqual(st, 200)
                self.assertEqual(hdrs2.get("x-ds41-group"), group1)
                self.assertIn("text/event-stream", hdrs2.get("content-type", ""))
                self.assertIn(b"data: [DONE]", raw2)

                # Verify X-DS41-Request-Id was stamped on the backend request
                target_stub = s1 if group1 == "S1" else s2
                chat_posts = [r for r in target_stub.requests if r["method"] == "POST" and r["path"] == "/v1/chat/completions"]
                self.assertGreaterEqual(len(chat_posts), 2)
                for req in chat_posts[-2:]:
                    rid = req["headers"].get("X-DS41-Request-Id")
                    self.assertTrue(rid and len(rid) == 16)

                # Wrong client Authorization header is forwarded and rejected by backend (key header behavior)
                st, _, _ = _http_call(
                    "127.0.0.1",
                    port,
                    "POST",
                    "/v1/chat/completions",
                    {"model": "stub-model", "messages": [{"role": "user", "content": "bad auth"}]},
                    headers={"Authorization": "Bearer wrong-client-key"},
                )
                self.assertEqual(st, 401)

                # 12. Blocked paths never forwarded to backends
                s1_before = len(s1.requests)
                s2_before = len(s2.requests)
                for method, blocked_path in (
                    ("GET", "/v1/cache/export"),
                    ("POST", "/v1/cache/export"),
                    ("GET", "/v1/internal/status"),
                    ("POST", "/v1/internal/status"),
                ):
                    st, _, _ = _http_call(
                        "127.0.0.1",
                        port,
                        method,
                        blocked_path,
                        {"x": 1} if method == "POST" else None,
                    )
                    self.assertEqual(st, 404, (method, blocked_path))
                self.assertFalse(
                    any(r["path"].startswith(("/v1/cache", "/v1/internal")) for r in s1.requests[s1_before:])
                )
                self.assertFalse(
                    any(r["path"].startswith(("/v1/cache", "/v1/internal")) for r in s2.requests[s2_before:])
                )

                # 13. GET /requests.json?limit=50 -> prompt_tail + direct rows + request_log JSONL
                self.assertTrue(
                    _wait_until(
                        lambda: len(json.loads(_http_call("127.0.0.1", port, "GET", "/requests.json?limit=50")[2])["recent"]) >= 2,
                        timeout_s=2.0,
                    )
                )
                st, _, raw = _http_call("127.0.0.1", port, "GET", "/requests.json?limit=50")
                self.assertEqual(st, 200)
                req_doc = json.loads(raw)
                tails = [row.get("prompt_tail") or "" for row in req_doc["recent"]]
                self.assertTrue(any("e2e follow-up tail" in t for t in tails), tails)
                self.assertTrue(any("e2e sticky conversation root" in t for t in tails), tails)
                self.assertIn("S1", req_doc["direct"])
                self.assertTrue(req_doc["direct"]["S1"]["available"])
                self.assertTrue(
                    any(r.get("prompt_tail") == "direct backend prompt tail" for r in req_doc["direct"]["S1"]["rows"])
                )

                self.assertTrue(
                    _wait_until(lambda: os.path.isfile(request_log_path) and os.path.getsize(request_log_path) > 0, timeout_s=2.0)
                )
                with open(request_log_path, "r", encoding="utf-8") as f:
                    log_entries = [json.loads(line) for line in f if line.strip()]
                self.assertGreaterEqual(len(log_entries), 2)
                self.assertTrue(any(e.get("group") == group1 and e.get("status") == 200 for e in log_entries))

                # 14. Non-loopback feed auth check (if host has a reachable non-loopback IPv4)
                non_lo = _non_loopback_ipv4()
                if non_lo is not None:
                    try:
                        st, _, _ = _http_call(non_lo, port, "GET", "/requests.json", timeout=1.0)
                    except OSError:
                        non_lo = None
                    if non_lo is not None:
                        self.assertEqual(st, 401)
                        st, _, _ = _http_call(
                            non_lo, port, "GET", "/requests.json", headers={"Authorization": "Bearer wrong"}, timeout=1.0
                        )
                        self.assertEqual(st, 401)
                        st, _, _ = _http_call(
                            non_lo,
                            port,
                            "GET",
                            "/requests.json",
                            headers={"Authorization": f"Bearer {router_secret}"},
                            timeout=1.0,
                        )
                        self.assertEqual(st, 200)
                        st, _, _ = _http_call(
                            non_lo,
                            port,
                            "GET",
                            "/requests.json",
                            headers={"X-Api-Key": router_secret},
                            timeout=1.0,
                        )
                        self.assertEqual(st, 200)

                        # /display/state.json strips mirror url/last_error without feed auth
                        st, _, raw_pub = _http_call(non_lo, port, "GET", "/display/state.json", timeout=1.0)
                        self.assertEqual(st, 200)
                        self.assertNotIn("url", json.loads(raw_pub)["mirror"])
                        st, _, raw_priv = _http_call(
                            non_lo,
                            port,
                            "GET",
                            "/display/state.json",
                            headers={"Authorization": f"Bearer {router_secret}"},
                            timeout=1.0,
                        )
                        self.assertEqual(st, 200)
                        self.assertIn("url", json.loads(raw_priv)["mirror"])

                        # /metrics.json?node=studio1 requires superuser or ingest key;
                        # ingest key succeeds with recent_requests stripped, superuser keeps it
                        st, _, _ = _http_call(non_lo, port, "GET", "/metrics.json?node=studio1", timeout=1.0)
                        self.assertEqual(st, 401)
                        st, _, raw_m = _http_call(
                            non_lo,
                            port,
                            "GET",
                            "/metrics.json?node=studio1",
                            headers={"X-Api-Key": ingest_secret},
                            timeout=1.0,
                        )
                        self.assertEqual(st, 200)
                        self.assertNotIn("recent_requests", json.loads(raw_m))
                        st, _, raw_m_su = _http_call(
                            non_lo,
                            port,
                            "GET",
                            "/metrics.json?node=studio1",
                            headers={"Authorization": f"Bearer {router_secret}"},
                            timeout=1.0,
                        )
                        self.assertEqual(st, 200)
                        self.assertIn("recent_requests", json.loads(raw_m_su))

                # 15. Unreachable backend for /metrics.json?node=studio2 -> 503
                s2.stop()
                st, _, _ = _http_call("127.0.0.1", port, "GET", "/metrics.json?node=studio2")
                self.assertEqual(st, 503)
            finally:
                rc = _stop_router_subprocess(proc)

            # 16. Clean SIGTERM shutdown (exit code 0, state_file & sticky_file persisted)
            self.assertEqual(rc, 0)
            self.assertTrue(os.path.isfile(state_file))
            with open(state_file, "r", encoding="utf-8") as f:
                saved_state = json.load(f)
            self.assertEqual(saved_state["layout"], "spark")
            self.assertTrue(saved_state["mirror_enabled"])
            self.assertIn("peaks", saved_state)

            self.assertTrue(os.path.isfile(sticky_file))
            with open(sticky_file, "r", encoding="utf-8") as f:
                saved_sticky = json.load(f)
            self.assertGreaterEqual(len(saved_sticky), 1)

    def test_display_disabled_returns_404_and_never_forwards(self):
        s1 = StubBackend()
        s2 = StubBackend()
        with s1, s2, tempfile.TemporaryDirectory() as tmpdir:
            cfg = {
                "listen": "127.0.0.1:0",
                "title": "E2E Display Off",
                "backends": [
                    {"name": "S1", "url": s1.url, "box": "studio1", "mem_total_gb": 256},
                    {"name": "S2", "url": s2.url, "box": "studio2", "mem_total_gb": 256},
                ],
                "sampler": {"interval_s": 0.5, "history": 10},
                "display": {"enabled": False},
            }
            proc, port = _start_router_subprocess(cfg, tmpdir)
            try:
                s1_before = len(s1.requests)
                s2_before = len(s2.requests)

                for method, path, body in (
                    ("GET", "/display/state.json", None),
                    ("GET", "/display/frame.png", None),
                    ("GET", "/display/frame.rgb", None),
                    ("POST", "/display/select", {"layout": "rows"}),
                    ("POST", "/display/mirror", {"enabled": True}),
                    ("POST", "/layout", {"layout": "rows"}),
                    ("POST", "/ingest", {"node": "studio1", "gpu": 50}),
                ):
                    st, _, _ = _http_call(
                        "127.0.0.1",
                        port,
                        method,
                        path,
                        body=body,
                        headers={"X-Api-Key": "do-not-leak-to-backend"},
                    )
                    self.assertEqual(st, 404, (method, path))

                for req in s1.requests[s1_before:] + s2.requests[s2_before:]:
                    self.assertFalse(
                        req["path"].startswith(("/display", "/layout", "/ingest")),
                        f"display route leaked to backend: {req['path']}",
                    )
            finally:
                rc = _stop_router_subprocess(proc)
            self.assertEqual(rc, 0)


if __name__ == "__main__":
    unittest.main()
