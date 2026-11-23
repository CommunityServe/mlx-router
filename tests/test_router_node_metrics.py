"""Tests for GET /metrics.json?node=BOX and bare /metrics.json forwarding."""
import http.client
import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from mlx_router import proxy, router as rmod

KEY = "test-key"


def start_stub(tag):
    class StubHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            pass

        def send_json(self, code, payload):
            data = json.dumps(payload).encode()
            self.close_connection = True
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.path == "/health":
                return self.send_json(200, {"status": "ok"})
            if self.path == "/metrics.json":
                if self.headers.get("Authorization") != f"Bearer {KEY}":
                    return self.send_json(401, {"error": "key"})
                return self.send_json(
                    200,
                    {
                        "group": tag,
                        "gauges": {"requests_running": 1},
                        "recent_requests": [{"prompt_tail": "secret-tail", "id": 1}],
                    },
                )
            self.send_json(404, {"error": "not found"})

    srv = ThreadingHTTPServer(("127.0.0.1", 0), StubHandler)
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


def get(port, path, headers=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request("GET", path, headers=headers or {})
        resp = conn.getresponse()
        return resp.status, resp.read()
    finally:
        conn.close()


class NodeMetricsTests(unittest.TestCase):
    def test_node_metrics_and_auth_stripping(self):
        stub_a = start_stub("A")
        stub_b = start_stub("B")
        client_ip = ["127.0.0.1"]

        class SpoofableServer(proxy.RouterServer):
            def finish_request(self, req, addr):
                self.RequestHandlerClass(req, (client_ip[0], addr[1]), self)

        ba = rmod.Backend("A", f"http://127.0.0.1:{stub_a.server_port}", box="studio1")
        bb = rmod.Backend("B", f"http://127.0.0.1:{stub_b.server_port}", box="studio3")
        router = rmod.Router([ba, bb], api_key=KEY)
        srv = SpoofableServer(("127.0.0.1", 0), proxy.Handler, router=router)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        rport = srv.server_port
        try:
            for node, grp in (("studio1", "A"), ("studio3", "B")):
                st, raw = get(rport, f"/metrics.json?node={node}")
                self.assertEqual(st, 200)
                obj = json.loads(raw)
                self.assertEqual(obj["group"], grp)
                # Loopback caller receives recent_requests.
                self.assertIn("recent_requests", obj)

            st, _ = get(rport, "/metrics.json?node=studio9")
            self.assertEqual(st, 404)

            # Remote caller without key: recent_requests stripped!
            client_ip[0] = "10.254.12.5"
            st, raw = get(rport, "/metrics.json?node=studio1")
            self.assertEqual(st, 200)
            obj = json.loads(raw)
            self.assertEqual(obj["group"], "A")
            self.assertNotIn("recent_requests", obj)
            self.assertNotIn(b"secret-tail", raw)

            # Remote caller with valid key: recent_requests preserved.
            st, raw = get(rport, "/metrics.json?node=studio1", headers={"Authorization": f"Bearer {KEY}"})
            self.assertEqual(st, 200)
            self.assertIn("recent_requests", json.loads(raw))

            # Bare /metrics.json (no ?node=) forwards to backend.
            client_ip[0] = "127.0.0.1"
            st, raw = get(rport, "/metrics.json")
            self.assertEqual(st, 200)
            self.assertIn(json.loads(raw)["group"], ("A", "B"))

            # Down backend returns 503.
            stub_b.shutdown()
            stub_b.server_close()
            st, _ = get(rport, "/metrics.json?node=studio3")
            self.assertEqual(st, 503)
        finally:
            srv.shutdown()
            srv.server_close()
            stub_a.shutdown()
            stub_a.server_close()


if __name__ == "__main__":
    unittest.main()
