"""Tests for proxy.ROUTES, RouterServer, HTTP surface, auth, dashboard, display, and forwarding."""
import http.client
import json
import os
import socket
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from mlx_router import proxy, router as rmod


class FakeSampler:
    def __init__(self, payload):
        self.payload = payload
        self.calls = 0

    def snapshot(self):
        self.calls += 1
        return self.payload


class FakeDisplay:
    def __init__(self, ingest_key="ingest-secret"):
        self._ingest_key = ingest_key
        self.selected = []
        self.mirrored = []
        self.ingested = []
        self.last_private = []

    def ingest_key(self):
        return self._ingest_key

    def state(self, private=False):
        self.last_private.append(private)
        out = {"layouts": ["rows", "cols"], "layout": "auto", "mirror": {"enabled": False}}
        if private:
            out["mirror"]["url"] = "http://relay.local/frame"
        return out

    def frame_png(self, layout=None):
        if layout == "bad":
            raise ValueError("unknown layout")
        return b"\x89PNG\r\n\x1a\nfake"

    def frame_rgb(self, layout=None):
        if layout == "bad":
            raise ValueError("unknown layout")
        return b"\x01\x02\x03" * (128 * 64)

    def select(self, layout):
        if layout not in ("auto", "rows", "cols"):
            raise ValueError("bad layout")
        self.selected.append(layout)
        return {"layout": layout}

    def set_mirror(self, enabled):
        self.mirrored.append(enabled)
        return {"enabled": enabled}

    def ingest(self, payload):
        if "node" not in payload:
            raise ValueError("missing node")
        self.ingested.append(payload)


def start_backend(tag):
    class BackendHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            pass

        def do_GET(self):
            if self.path == "/health":
                body = b'{"status":"ok"}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            srv.seen.append(("GET", self.path, dict(self.headers)))
            body = json.dumps({"group": tag, "path": self.path}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length)
            srv.seen.append(("POST", self.path, dict(self.headers), raw))
            req = json.loads(raw or b"{}")
            if req.get("mode") == "cut":
                self.close_connection = True
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", "100")
                self.end_headers()
                self.wfile.write(b"partial")
                self.wfile.flush()
                return
            body = json.dumps({
                "group": tag,
                "usage": {"prompt_tokens": 5, "completion_tokens": 3, "prompt_tokens_details": {"cached_tokens": 2}},
            }).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    srv = ThreadingHTTPServer(("127.0.0.1", 0), BackendHandler)
    srv.daemon_threads = True
    srv.seen = []
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


def http_req(port, method, path, body=None, headers=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        hdrs = dict(headers or {})
        data = None
        if isinstance(body, (dict, list)):
            data = json.dumps(body).encode()
            hdrs.setdefault("Content-Type", "application/json")
        elif isinstance(body, (bytes, bytearray)):
            data = bytes(body)
        conn.request(method, path, body=data, headers=hdrs)
        resp = conn.getresponse()
        return resp.status, {k.lower(): v for k, v in resp.getheaders()}, resp.read()
    finally:
        conn.close()


class ProxyRouteTests(unittest.TestCase):
    def test_routes_contract(self):
        expected = {
            "/": ("GET",),
            "/health": ("GET",),
            "/stats.json": ("GET",),
            "/stats/history.json": ("GET",),
            "/requests.json": ("GET",),
            "/backends.json": ("GET",),
            "/metrics.json": ("GET",),
            "/dashboard": ("GET",),
            "/display/state.json": ("GET",),
            "/display/frame.png": ("GET",),
            "/display/frame.rgb": ("GET",),
            "/display/select": ("POST",),
            "/display/mirror": ("POST",),
            "/layout": ("POST",),
            "/ingest": ("POST",),
            "/cluster/mode": ("POST",),
            "/cluster/lease": ("POST",),
            "/requests/cancel": ("POST",),
        }
        self.assertEqual(proxy.ROUTES, expected)

    def test_routes_display_off_dashboard_and_forwarding(self):
        ba_srv = start_backend("A")
        bb_srv = start_backend("B")
        ba = rmod.Backend("A", f"http://127.0.0.1:{ba_srv.server_port}", box="studio1")
        bb = rmod.Backend("B", f"http://127.0.0.1:{bb_srv.server_port}", box="studio2")
        router = rmod.Router([ba, bb], api_key="router-secret")

        client_ip = ["127.0.0.1"]

        class SpoofServer(proxy.RouterServer):
            def finish_request(self, req, addr):
                self.RequestHandlerClass(req, (client_ip[0], addr[1]), self)

        with tempfile.TemporaryDirectory() as dash_dir:
            with open(os.path.join(dash_dir, "index.html"), "w", encoding="utf-8") as f:
                f.write("<html>dashboard</html>")
            with open(os.path.join(dash_dir, "app.js"), "w", encoding="utf-8") as f:
                f.write("console.log('ok');")
            with open(os.path.join(dash_dir, "style.css"), "w", encoding="utf-8") as f:
                f.write("body { color: #000; }")

            class TestHandler(proxy.Handler):
                dashboard_dir = dash_dir

            srv = SpoofServer(("127.0.0.1", 0), TestHandler, router=router, sampler=None, display=None)
            threading.Thread(target=srv.serve_forever, daemon=True).start()
            port = srv.server_port
            try:
                # GET / -> 302 /dashboard
                st, hdrs, _ = http_req(port, "GET", "/")
                self.assertEqual(st, 302)
                self.assertEqual(hdrs.get("location"), "/dashboard")

                # GET /health -> 200
                st, _, raw = http_req(port, "GET", "/health")
                self.assertEqual((st, json.loads(raw)), (200, {"status": "ok"}))

                # GET /backends.json when sampler is None -> 503
                st, _, _ = http_req(port, "GET", "/backends.json")
                self.assertEqual(st, 503)

                # Dashboard static files + traversal checks
                st, hdrs, raw = http_req(port, "GET", "/dashboard")
                self.assertEqual(st, 200)
                self.assertIn("text/html", hdrs.get("content-type", ""))
                self.assertEqual(raw, b"<html>dashboard</html>")

                st, hdrs, _ = http_req(port, "GET", "/dashboard/app.js")
                self.assertEqual(st, 200)
                self.assertIn("javascript", hdrs.get("content-type", ""))

                st, hdrs, _ = http_req(port, "GET", "/dashboard/style.css")
                self.assertEqual(st, 200)
                self.assertIn("text/css", hdrs.get("content-type", ""))

                for bad_path in (
                    "/dashboard/../proxy.py",
                    "/dashboard/%2e%2e/proxy.py",
                    "/dashboard/missing.js",
                    "/dashboard/sub\\file",
                ):
                    st, _, _ = http_req(port, "GET", bad_path)
                    self.assertEqual(st, 404, bad_path)

                # /v1/cache* and /v1/internal* -> 404, never forwarded
                for method, path in (
                    ("GET", "/v1/cache/status"),
                    ("POST", "/v1/cache/import"),
                    ("GET", "/v1/internal/mode"),
                    ("POST", "/v1/internal/mode"),
                ):
                    st, _, _ = http_req(port, method, path, body={"x": 1} if method == "POST" else None)
                    self.assertEqual(st, 404)

                # Display routes when display is None -> ALWAYS 404, never forwarded
                for method, path in (
                    ("GET", "/display/state.json"),
                    ("GET", "/display/frame.png"),
                    ("GET", "/display/frame.rgb"),
                    ("POST", "/display/select"),
                    ("POST", "/display/mirror"),
                    ("POST", "/layout"),
                    ("POST", "/ingest"),
                ):
                    st, _, _ = http_req(
                        port,
                        method,
                        path,
                        body={"layout": "rows"} if method == "POST" else None,
                        headers={"X-Api-Key": "ingest-secret"},
                    )
                    self.assertEqual(st, 404, (method, path))

                # /stats/history.json: 405 on POST, 401 for unauth remote GET, 503 on loopback
                st, hdrs, _ = http_req(port, "POST", "/stats/history.json", body={})
                self.assertEqual(st, 405)
                self.assertEqual(hdrs.get("allow"), "GET")
                client_ip[0] = "10.0.0.5"
                st, _, _ = http_req(port, "GET", "/stats/history.json")
                self.assertEqual(st, 401)
                client_ip[0] = "127.0.0.1"
                st, _, _ = http_req(port, "GET", "/stats/history.json")
                self.assertEqual(st, 503)

                # /cluster/mode: 405 on GET, 401 for unauth remote POST, 404 on loopback without keep-alive desync
                st, hdrs, _ = http_req(port, "GET", "/cluster/mode")
                self.assertEqual(st, 405)
                self.assertEqual(hdrs.get("allow"), "POST")

                client_ip[0] = "10.0.0.5"
                st, _, _ = http_req(port, "POST", "/cluster/mode", body={"mode": "tp1"})
                self.assertEqual(st, 401)
                client_ip[0] = "127.0.0.1"

                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
                try:
                    payload = b'{"mode":"tp1"}'
                    conn.request(
                        "POST",
                        "/cluster/mode",
                        body=payload,
                        headers={"Content-Type": "application/json", "Content-Length": str(len(payload))},
                    )
                    r1 = conn.getresponse()
                    r1.read()
                    self.assertEqual(r1.status, 404)
                    conn.request("GET", "/stats.json")
                    r2 = conn.getresponse()
                    r2.read()
                    self.assertEqual(r2.status, 200)
                finally:
                    conn.close()

                self.assertEqual(ba_srv.seen, [])
                self.assertEqual(bb_srv.seen, [])

                # /requests.json auth
                client_ip[0] = "10.0.0.5"
                st, _, _ = http_req(port, "GET", "/requests.json")
                self.assertEqual(st, 401)
                st, _, _ = http_req(port, "GET", "/requests.json", headers={"Authorization": "Bearer router-secret"})
                self.assertEqual(st, 200)
                client_ip[0] = "127.0.0.1"
                st, _, raw = http_req(port, "GET", "/requests.json?limit=5")
                self.assertEqual(st, 200)
                rep = json.loads(raw)
                self.assertIn("inflight", rep)
                self.assertIn("recent", rep)
                self.assertIn("direct", rep)

                # Pin group: known and unknown
                st, hdrs, _ = http_req(
                    port,
                    "POST",
                    "/v1/chat/completions",
                    {"messages": [{"role": "user", "content": "pin-test"}]},
                    headers={"X-DS41-Pin-Group": "B"},
                )
                self.assertEqual(st, 200)
                self.assertEqual(hdrs.get("x-ds41-group"), "B")
                # Check X-DS41-Request-Id stamped on forwarded request
                last_post = [x for x in bb_srv.seen if x[0] == "POST"][-1]
                rid = last_post[2].get("X-DS41-Request-Id")
                self.assertTrue(rid and len(rid) == 16)

                st, _, _ = http_req(
                    port,
                    "POST",
                    "/v1/chat/completions",
                    {"messages": [{"role": "user", "content": "bad-pin"}]},
                    headers={"X-DS41-Pin-Group": "UNKNOWN"},
                )
                self.assertEqual(st, 400)

                # Cut stream -> IncompleteRead on client, cut counter incremented
                with self.assertRaises((http.client.IncompleteRead, http.client.HTTPException, OSError)):
                    http_req(
                        port,
                        "POST",
                        "/v1/chat/completions",
                        {"messages": [{"role": "user", "content": "cut-test"}], "mode": "cut"},
                        headers={"X-DS41-Pin-Group": "A"},
                    )
                self.assertEqual(router.stats()["groups"]["A"]["cut"], 1)
            finally:
                srv.shutdown()
                srv.server_close()
                ba_srv.shutdown()
                ba_srv.server_close()
                bb_srv.shutdown()
                bb_srv.server_close()

    def test_display_and_sampler_routes(self):
        ba_srv = start_backend("A")
        ba = rmod.Backend("A", f"http://127.0.0.1:{ba_srv.server_port}", box="studio1")
        router = rmod.Router([ba], api_key="router-secret")
        sampler = FakeSampler({"now": 1.0, "interval_s": 1, "backends": {}})
        display = FakeDisplay(ingest_key="ingest-secret")

        client_ip = ["10.0.0.5"]

        class SpoofServer(proxy.RouterServer):
            def finish_request(self, req, addr):
                self.RequestHandlerClass(req, (client_ip[0], addr[1]), self)

        srv = SpoofServer(("127.0.0.1", 0), proxy.Handler, router=router, sampler=sampler, display=display)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        port = srv.server_port
        try:
            # /backends.json
            st, _, raw = http_req(port, "GET", "/backends.json")
            self.assertEqual(st, 200)
            self.assertEqual(json.loads(raw)["interval_s"], 1)

            # /display/state.json (remote without key -> private=False, remote with key -> private=True)
            st, _, raw = http_req(port, "GET", "/display/state.json")
            self.assertEqual(st, 200)
            self.assertNotIn("url", json.loads(raw)["mirror"])
            st, _, raw = http_req(port, "GET", "/display/state.json", headers={"Authorization": "Bearer router-secret"})
            self.assertEqual(st, 200)
            self.assertIn("url", json.loads(raw)["mirror"])

            # /display/frame.png and /display/frame.rgb
            st, hdrs, raw = http_req(port, "GET", "/display/frame.png?layout=rows")
            self.assertEqual(st, 200)
            self.assertEqual(hdrs.get("content-type"), "image/png")
            self.assertTrue(raw.startswith(b"\x89PNG"))
            st, _, _ = http_req(port, "GET", "/display/frame.png?layout=bad")
            self.assertEqual(st, 400)

            st, hdrs, raw = http_req(port, "GET", "/display/frame.rgb")
            self.assertEqual(st, 200)
            self.assertEqual(hdrs.get("content-type"), "application/octet-stream")
            self.assertEqual(len(raw), 128 * 64 * 3)
            st, _, _ = http_req(port, "GET", "/display/frame.rgb?layout=bad")
            self.assertEqual(st, 400)

            # POST /display/select: accepts feed auth OR ingest key
            st, _, _ = http_req(port, "POST", "/display/select", {"layout": "rows"})
            self.assertEqual(st, 401)
            st, _, _ = http_req(port, "POST", "/display/select", {"layout": "rows"}, headers={"X-Api-Key": "ingest-secret"})
            self.assertEqual(st, 200)
            st, _, _ = http_req(port, "POST", "/display/select", {"layout": "cols"}, headers={"Authorization": "Bearer router-secret"})
            self.assertEqual(st, 200)
            st, _, _ = http_req(port, "POST", "/display/select", {"layout": "bad"}, headers={"X-Api-Key": "ingest-secret"})
            self.assertEqual(st, 400)

            # POST /display/mirror: feed auth ONLY (ingest key alone must be 401)
            st, _, _ = http_req(port, "POST", "/display/mirror", {"enabled": True}, headers={"X-Api-Key": "ingest-secret"})
            self.assertEqual(st, 401)
            st, _, _ = http_req(port, "POST", "/display/mirror", {"enabled": True}, headers={"Authorization": "Bearer router-secret"})
            self.assertEqual(st, 200)
            st, _, _ = http_req(port, "POST", "/display/mirror", {"enabled": 1}, headers={"Authorization": "Bearer router-secret"})
            self.assertEqual(st, 400)

            # POST /layout: ingest key ONLY (even loopback without ingest key is 401!)
            client_ip[0] = "127.0.0.1"
            st, _, _ = http_req(port, "POST", "/layout", {"layout": "rows"})
            self.assertEqual(st, 401)
            st, _, _ = http_req(port, "POST", "/layout", {"layout": "rows"}, headers={"X-Api-Key": "ingest-secret"})
            self.assertEqual(st, 200)

            # POST /ingest: ingest key ONLY, refused when ingest_key is None
            st, _, _ = http_req(port, "POST", "/ingest", {"node": "studio1"})
            self.assertEqual(st, 401)
            st, _, _ = http_req(port, "POST", "/ingest", {"node": "studio1"}, headers={"X-Api-Key": "ingest-secret"})
            self.assertEqual(st, 200)
            st, _, _ = http_req(port, "POST", "/ingest", {"bad": 1}, headers={"X-Api-Key": "ingest-secret"})
            self.assertEqual(st, 400)

            display._ingest_key = None
            st, _, _ = http_req(port, "POST", "/ingest", {"node": "studio1"}, headers={"X-Api-Key": "ingest-secret"})
            self.assertEqual(st, 401)
            st, _, _ = http_req(port, "POST", "/layout", {"layout": "rows"}, headers={"X-Api-Key": "ingest-secret"})
            self.assertEqual(st, 401)

            # POST /requests/cancel: rejected locally with 501 (never forwarded upstream).
            before_reqs = len(ba_srv.seen)
            st, _, _ = http_req(port, "POST", "/requests/cancel", {"all": True}, headers={"Authorization": "Bearer router-secret"})
            self.assertEqual(st, 501)
            self.assertEqual(len(ba_srv.seen), before_reqs)
            client_ip[0] = "10.0.0.9"
            st, _, _ = http_req(port, "POST", "/requests/cancel", {"all": True})
            self.assertEqual(st, 401)
            self.assertEqual(len(ba_srv.seen), before_reqs)
        finally:
            srv.shutdown()
            srv.server_close()
            ba_srv.shutdown()
            ba_srv.server_close()


if __name__ == "__main__":
    unittest.main()
