"""Tests for per-backend s2xx/s4xx/s5xx/502/504 counters."""
import http.client
import json
import socket
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from mlx_router import proxy, router as rmod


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
            self.send_json(200, {"group": tag})

        def do_POST(self):
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            req = json.loads(body or b"{}")
            mode = req.get("mode", "200")
            if mode == "drop":
                self.close_connection = True
                self.connection.shutdown(socket.SHUT_RDWR)
                return
            if mode == "timeout":
                self.close_connection = True
                time.sleep(0.9)
                return
            code = int(mode)
            self.send_json(code, {"group": tag, "code": code})

    srv = ThreadingHTTPServer(("127.0.0.1", 0), StubHandler)
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


def request(port, method, path, body=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        headers = {"Content-Type": "application/json"} if body is not None else {}
        data = json.dumps(body).encode() if body is not None else None
        conn.request(method, path, body=data, headers=headers)
        resp = conn.getresponse()
        return resp.status, {k.lower(): v for k, v in resp.getheaders()}, resp.read()
    finally:
        conn.close()


def post_conv(port, conv_id, mode):
    return request(
        port,
        "POST",
        "/v1/chat/completions",
        {"messages": [{"role": "user", "content": conv_id}], "mode": str(mode)},
    )


class RouterStatusTests(unittest.TestCase):
    def test_status_counters_502_504(self):
        stub_a = start_stub("A")
        stub_b = start_stub("B")
        ba = rmod.Backend("A", f"http://127.0.0.1:{stub_a.server_port}")
        bb = rmod.Backend("B", f"http://127.0.0.1:{stub_b.server_port}")
        r = rmod.Router([ba, bb], probe=lambda _: True)
        srv = proxy.RouterServer(("127.0.0.1", 0), proxy.Handler, router=r, read_s=0.35)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        rport = srv.server_port
        try:
            _, _, raw = request(rport, "GET", "/stats.json")
            groups = json.loads(raw)["groups"]
            for name in ("A", "B"):
                self.assertEqual((groups[name]["s2xx"], groups[name]["s4xx"], groups[name]["s5xx"]), (0, 0, 0))

            keys = {}
            for i in range(20):
                key = f"seed-{i}"
                code, hdrs, _ = post_conv(rport, key, 200)
                self.assertEqual(code, 200)
                grp = hdrs.get("x-ds41-group")
                keys.setdefault(grp, key)
                if len(keys) == 2:
                    break
            self.assertEqual(len(keys), 2)

            _, _, raw = request(rport, "GET", "/stats.json")
            base = json.loads(raw)["groups"]
            exp = {g: {k: base[g][k] for k in ("s2xx", "s4xx", "s5xx", "routed")} for g in ("A", "B")}

            for grp, code, bucket in (
                ("A", 200, "s2xx"),
                ("B", 200, "s2xx"),
                ("A", 404, "s4xx"),
                ("B", 404, "s4xx"),
                ("B", 400, "s4xx"),
                ("A", 500, "s5xx"),
                ("B", 500, "s5xx"),
                ("A", 503, "s5xx"),
            ):
                st, hdrs, body = post_conv(rport, keys[grp], code)
                self.assertEqual(st, code)
                self.assertEqual(hdrs.get("x-ds41-group"), grp)
                self.assertEqual(json.loads(body), {"group": grp, "code": code})
                exp[grp][bucket] += 1
                exp[grp]["routed"] += 1

            st, _, _ = post_conv(rport, keys["A"], "drop")
            self.assertEqual(st, 502)
            exp["A"]["s5xx"] += 1

            st, _, _ = post_conv(rport, keys["B"], "timeout")
            self.assertEqual(st, 504)
            exp["B"]["s5xx"] += 1

            _, _, raw = request(rport, "GET", "/stats.json")
            got = json.loads(raw)["groups"]
            for grp in ("A", "B"):
                for k, v in exp[grp].items():
                    self.assertEqual(got[grp][k], v)
                self.assertEqual(got[grp]["cut"], 0)
                self.assertEqual(got[grp]["failed"], 0)
        finally:
            srv.shutdown()
            srv.server_close()
            stub_a.shutdown()
            stub_a.server_close()
            stub_b.shutdown()
            stub_b.server_close()


if __name__ == "__main__":
    unittest.main()
