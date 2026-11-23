import http.client
import io
import json
import os
import subprocess
import sys
import tempfile
import types
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest import mock

import mlx_router
from mlx_router.cli import main
from mlx_router.config import validate_config
from mlx_router.server import create_server
from tests.stubs import StubBackend, StubRelay


REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EXAMPLE_CONFIG = os.path.join(REPO_ROOT, "examples", "router.json")


def _http_request(host, port, method, path, body=None, headers=None):
    conn = http.client.HTTPConnection(host, port, timeout=5)
    try:
        hdrs = dict(headers or {})
        raw = None
        if body is not None:
            raw = body if isinstance(body, bytes) else json.dumps(body).encode("utf-8")
            hdrs.setdefault("Content-Type", "application/json")
        conn.request(method, path, body=raw, headers=hdrs)
        resp = conn.getresponse()
        data = resp.read()
        return resp.status, {k.lower(): v for k, v in resp.getheaders()}, data
    finally:
        conn.close()


class TestStubs(unittest.TestCase):
    def test_stub_backend_endpoints_and_modes(self):
        with StubBackend() as b:
            # /health healthy vs unhealthy
            st, _, raw = _http_request(b.host, b.port, "GET", "/health")
            self.assertEqual(st, 200)
            self.assertEqual(json.loads(raw)["status"], "ok")

            b.healthy = False
            st, _, _ = _http_request(b.host, b.port, "GET", "/health")
            self.assertEqual(st, 503)
            b.healthy = True

            # /v1/models
            st, _, raw = _http_request(b.host, b.port, "GET", "/v1/models")
            self.assertEqual(st, 200)
            self.assertEqual(json.loads(raw)["object"], "list")

            # Plain /v1/chat/completions
            st, _, raw = _http_request(
                b.host,
                b.port,
                "POST",
                "/v1/chat/completions",
                body={"messages": [{"role": "user", "content": "hi"}]},
                headers={"X-DS41-Request-Id": "req-123"},
            )
            self.assertEqual(st, 200)
            obj = json.loads(raw)
            self.assertEqual(obj["usage"]["prompt_tokens_details"]["cached_tokens"], 4)

            # SSE /v1/chat/completions
            st, hdrs, raw = _http_request(
                b.host,
                b.port,
                "POST",
                "/v1/chat/completions",
                body={"messages": [{"role": "user", "content": "stream"}], "stream": True},
            )
            self.assertEqual(st, 200)
            self.assertIn("text/event-stream", hdrs.get("content-type", ""))
            self.assertIn(b"prompt_tokens_details", raw)
            self.assertIn(b"data: [DONE]", raw)

            # /v1/completions and /v1/messages
            for path in ("/v1/completions", "/v1/messages"):
                st, _, raw = _http_request(b.host, b.port, "POST", path, body={"prompt": "hi"})
                self.assertEqual(st, 200)
                self.assertIn("usage", json.loads(raw))

            # /metrics.json shape and recent_requests recording
            st, _, raw = _http_request(b.host, b.port, "GET", "/metrics.json")
            self.assertEqual(st, 200)
            metrics = json.loads(raw)
            for g in (
                "process_start_time_seconds",
                "generation_tokens_live",
                "prefill_tokens_live",
                "requests_running",
                "requests_waiting",
                "requests_prefilling",
                "memory_mb",
                "gpu_utilization_pct",
            ):
                self.assertIn(g, metrics["gauges"])
            for c in (
                "generation_tokens_total",
                "prefill_tokens_total",
                "prefix_cache_hits_total",
                "prefix_cache_queries_total",
                "requests_total",
            ):
                self.assertIn(c, metrics["counters"])
            for h in ("decode_time_seconds", "prefill_time_seconds", "time_to_first_token_ms"):
                self.assertIn("buckets", metrics["histograms"][h])
                self.assertIn("sum", metrics["histograms"][h])
                self.assertIn("count", metrics["histograms"][h])
            self.assertIn("sessions", metrics)
            self.assertTrue(any(r.get("router_id") == "req-123" for r in metrics["recent_requests"]))

            # memory_refusal and stream_memory_refusal
            b.memory_refusal = True
            st, _, raw = _http_request(
                b.host, b.port, "POST", "/v1/chat/completions", body={"messages": []}
            )
            self.assertEqual(st, 400)
            self.assertEqual(json.loads(raw)["error"]["reason"], "memory_refused")
            b.memory_refusal = False

            b.stream_memory_refusal = True
            st, _, raw = _http_request(
                b.host, b.port, "POST", "/v1/chat/completions", body={"messages": [], "stream": True}
            )
            self.assertEqual(st, 200)
            self.assertIn(b"memory_refused", raw)
            b.stream_memory_refusal = False

            # auth_key
            b.auth_key = "secret-backend"
            st, _, _ = _http_request(b.host, b.port, "GET", "/metrics.json")
            self.assertEqual(st, 401)
            st, _, _ = _http_request(
                b.host, b.port, "GET", "/metrics.json", headers={"Authorization": "Bearer secret-backend"}
            )
            self.assertEqual(st, 200)
            b.auth_key = None

            # status_override
            b.status_override = 502
            st, _, _ = _http_request(b.host, b.port, "GET", "/v1/models")
            self.assertEqual(st, 502)
            b.status_override = None

            # cut_after_bytes triggers IncompleteRead / truncated body
            b.cut_after_bytes = 5
            conn = http.client.HTTPConnection(b.host, b.port, timeout=5)
            try:
                conn.request(
                    "POST",
                    "/v1/chat/completions",
                    body=b'{"messages":[]}',
                    headers={"Content-Type": "application/json"},
                )
                resp = conn.getresponse()
                with self.assertRaises(http.client.IncompleteRead):
                    resp.read()
            finally:
                conn.close()
            b.cut_after_bytes = None

            self.assertGreaterEqual(len(b.requests), 5)

    def test_stub_relay(self):
        with StubRelay(required_key="relay-secret") as relay:
            frame = b"\x01\x02\x03" * 8192  # 24,576 bytes

            # Missing key -> 401
            st, _, _ = _http_request(relay.host, relay.port, "POST", "/frame?fmt=888", body=frame)
            self.assertEqual(st, 401)

            # Bad fmt -> 400
            st, _, _ = _http_request(
                relay.host,
                relay.port,
                "POST",
                "/frame?fmt=565",
                body=frame,
                headers={"X-Api-Key": "relay-secret"},
            )
            self.assertEqual(st, 400)

            # Good request -> 200 & recorded
            st, _, _ = _http_request(
                relay.host,
                relay.port,
                "POST",
                "/frame?fmt=888",
                body=frame,
                headers={"X-Api-Key": "relay-secret"},
            )
            self.assertEqual(st, 200)
            self.assertEqual(len(relay.frames), 1)
            self.assertEqual(relay.frames[0]["path"], "/frame")
            self.assertEqual(relay.frames[0]["query"], "fmt=888")
            self.assertEqual(relay.frames[0]["body"], frame)

            # redirect_to & status_override
            relay.redirect_to = "http://127.0.0.1:1/other"
            st, hdrs, _ = _http_request(
                relay.host,
                relay.port,
                "POST",
                "/frame?fmt=888",
                body=frame,
                headers={"X-Api-Key": "relay-secret"},
            )
            self.assertEqual(st, 302)
            self.assertEqual(hdrs.get("location"), "http://127.0.0.1:1/other")
            relay.redirect_to = None

            relay.status_override = 503
            st, _, _ = _http_request(
                relay.host,
                relay.port,
                "POST",
                "/frame?fmt=888",
                body=frame,
                headers={"X-Api-Key": "relay-secret"},
            )
            self.assertEqual(st, 503)


class TestCLI(unittest.TestCase):
    def test_version_flag(self):
        out = io.StringIO()
        with redirect_stdout(out):
            rc = main(["--version"])
        self.assertEqual(rc, 0)
        self.assertIn(mlx_router.__version__, out.getvalue())

    def test_check_example_config_and_module_invocation(self):
        out = io.StringIO()
        with redirect_stdout(out):
            rc = main(["--check", "-c", EXAMPLE_CONFIG])
        self.assertEqual(rc, 0)

        proc = subprocess.run(
            [sys.executable, "-m", "mlx_router", "--check", "--config", EXAMPLE_CONFIG],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)

    def test_missing_or_bad_config_exits_2_without_printing_secret(self):
        with tempfile.TemporaryDirectory() as tmp:
            err = io.StringIO()
            with redirect_stderr(err):
                rc = main(["--check", "-c", os.path.join(tmp, "nope.json")])
            self.assertEqual(rc, 2)
            self.assertTrue(err.getvalue().strip())

            bad_cfg = os.path.join(tmp, "bad.json")
            with open(bad_cfg, "w", encoding="utf-8") as f:
                json.dump({"unknown_field": 123}, f)
            err = io.StringIO()
            with redirect_stderr(err):
                rc = main(["--check", "-c", bad_cfg])
            self.assertEqual(rc, 2)
            self.assertIn("unknown_field", err.getvalue())

            # Unreadable secret file fails with exit code 2 without leaking secrets
            good_cfg = os.path.join(tmp, "good.json")
            with open(good_cfg, "w", encoding="utf-8") as f:
                json.dump({"api_key_file": os.path.join(tmp, "missing.key")}, f)
            err = io.StringIO()
            with redirect_stderr(err):
                rc = main(["-c", good_cfg])
            self.assertEqual(rc, 2)

            # Startup never prints the resolved API key
            secret_value = "super-secret-do-not-print-xyz"
            secret_file = os.path.join(tmp, "api.key")
            with open(secret_file, "w", encoding="utf-8") as f:
                f.write(secret_value)
            with open(good_cfg, "w", encoding="utf-8") as f:
                json.dump({"api_key_env": "MLX_NONEXISTENT_KEY_TEST", "api_key_file": secret_file}, f)

            fake_app = mock.MagicMock()
            fake_app.server_address = ("127.0.0.1", 11234)
            out, err = io.StringIO(), io.StringIO()
            with mock.patch("mlx_router.cli.create_server", return_value=fake_app) as m_create:
                with redirect_stdout(out), redirect_stderr(err):
                    rc = main(["-c", good_cfg])
            self.assertEqual(rc, 0)
            m_create.assert_called_once()
            self.assertEqual(m_create.call_args.kwargs["api_key"], secret_value)
            self.assertNotIn(secret_value, out.getvalue())
            self.assertNotIn(secret_value, err.getvalue())


class TestServerWiring(unittest.TestCase):
    def _make_fake_modules(self):
        created = {}

        class FakeBackend:
            def __init__(self, name, url, box="", mem_total_gb=None):
                self.name = name
                self.url = url
                self.box = box
                self.mem_total_gb = mem_total_gb

        class FakeRequestLog:
            def __init__(self, path, max_mb):
                self.path = path
                self.max_mb = max_mb

        class FakeRequestFeed:
            def __init__(self, size=1000):
                self.size = size
                self.seeded_path = None

            def seed(self, path):
                self.seeded_path = path

        class FakeDirectCache:
            def __init__(self, backends, api_key=None, ttl_s=2.0):
                self.backends = backends
                self.api_key = api_key
                self.ttl_s = ttl_s

        class FakeRouter:
            def __init__(self, backends, **kwargs):
                self.backends = backends
                self.kwargs = kwargs

        class FakeStickyStore:
            def __init__(self, router, path):
                self.router = router
                self.path = path
                self.loaded = False
                self.started = False
                self.stopped = False

            def load(self):
                self.loaded = True

            def start(self):
                self.started = True

            def stop(self):
                self.stopped = True

        class FakeSampler:
            def __init__(self, backends, **kwargs):
                self.backends = backends
                self.kwargs = kwargs
                self.started = False
                self.stopped = False

            def start(self):
                self.started = True

            def stop(self):
                self.stopped = True

        class FakeDisplayService:
            def __init__(self, cfg, sampler):
                self.cfg = cfg
                self.sampler = sampler
                self.started = False
                self.stopped = False

            def start(self):
                self.started = True

            def stop(self):
                self.stopped = True

        class FakeHandler:
            pass

        class FakeRouterServer:
            def __init__(self, addr, handler_cls):
                self.server_address = (addr[0], 45678 if addr[1] == 0 else addr[1])
                self.handler_cls = handler_cls
                self.closed = False
                self.shutdown_called = False
                created["httpd"] = self

            def serve_forever(self):
                pass

            def shutdown(self):
                self.shutdown_called = True

            def server_close(self):
                self.closed = True

        mod_router = types.ModuleType("mlx_router.router")
        mod_router.Backend = FakeBackend
        mod_router.Router = FakeRouter

        mod_sticky = types.ModuleType("mlx_router.sticky")
        mod_sticky.StickyStore = FakeStickyStore

        mod_feed = types.ModuleType("mlx_router.feed")
        mod_feed.RequestLog = FakeRequestLog
        mod_feed.RequestFeed = FakeRequestFeed

        mod_direct = types.ModuleType("mlx_router.direct")
        mod_direct.DirectCache = FakeDirectCache

        mod_sampler = types.ModuleType("mlx_router.sampler")
        mod_sampler.BackendSampler = FakeSampler

        mod_display_pkg = types.ModuleType("mlx_router.display")
        mod_display_svc = types.ModuleType("mlx_router.display.service")
        mod_display_svc.DisplayService = FakeDisplayService

        mod_proxy = types.ModuleType("mlx_router.proxy")
        mod_proxy.Handler = FakeHandler
        mod_proxy.RouterServer = FakeRouterServer

        return {
            "mlx_router.router": mod_router,
            "mlx_router.sticky": mod_sticky,
            "mlx_router.feed": mod_feed,
            "mlx_router.direct": mod_direct,
            "mlx_router.sampler": mod_sampler,
            "mlx_router.display": mod_display_pkg,
            "mlx_router.display.service": mod_display_svc,
            "mlx_router.proxy": mod_proxy,
        }

    def test_create_server_wiring_and_lifecycle(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = validate_config(
                {
                    "listen": "127.0.0.1:0",
                    "title": "Test Router",
                    "read_timeout_s": 120,
                    "probe_ttl_s": 5,
                    "backends": [{"name": "S1", "url": "http://127.0.0.1:11311", "box": "studio1", "mem_total_gb": 128}],
                    "sticky": {"table_size": 1024, "file": os.path.join(tmp, "sticky.json")},
                    "request_log": {"path": os.path.join(tmp, "req.jsonl"), "max_mb": 64},
                    "feed": {"size": 250, "prompt_tail_chars": 300},
                    "sampler": {"interval_s": 2, "history": 60},
                    "display": {"enabled": True, "nodes": ["studio1"]},
                }
            )
            fakes = self._make_fake_modules()
            with mock.patch.dict(sys.modules, fakes):
                app = create_server(cfg, api_key="secret-1")
                self.assertEqual(app.httpd.router, app.router)
                self.assertEqual(app.httpd.sampler, app.sampler)
                self.assertEqual(app.httpd.display, app.display)
                self.assertEqual(app.httpd.read_s, 120)
                self.assertEqual(app.httpd.prompt_tail_chars, 300)
                self.assertTrue(app.sticky_store.loaded)
                self.assertEqual(app.router.kwargs["feed"].seeded_path, os.path.join(tmp, "req.jsonl"))
                self.assertEqual(app.sampler.kwargs["interval_s"], 2)
                self.assertEqual(app.sampler.kwargs["history"], 60)

                app.start()
                self.assertTrue(app.sticky_store.started)
                self.assertTrue(app.sampler.started)
                self.assertTrue(app.display.started)

                app.stop()
                self.assertTrue(app.sticky_store.stopped)
                self.assertTrue(app.sampler.stopped)
                self.assertTrue(app.display.stopped)
                self.assertTrue(app.httpd.closed)

    def test_real_server_startup_when_merged(self):
        try:
            import mlx_router.proxy  # noqa: F401
            import mlx_router.router  # noqa: F401
            import mlx_router.sampler  # noqa: F401
            import mlx_router.feed  # noqa: F401
            import mlx_router.direct  # noqa: F401
        except ImportError:
            self.skipTest("U2-U4 modules not yet merged in workspace")

        with StubBackend() as b:
            cfg = validate_config(
                {
                    "listen": "127.0.0.1:0",
                    "backends": [{"name": "S1", "url": b.url, "box": "studio1", "mem_total_gb": 256}],
                    "display": {"enabled": False},
                }
            )
            with create_server(cfg) as app:
                host, port = app.server_address[:2]
                st, _, raw = _http_request(host, port, "GET", "/health")
                self.assertEqual(st, 200)
                self.assertEqual(json.loads(raw)["status"], "ok")


if __name__ == "__main__":
    unittest.main()
