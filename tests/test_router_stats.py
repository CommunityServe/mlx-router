"""Unit and integration tests for Router stats, windows, percentiles, and disconnect handling."""
import http.client
import json
import socket
import struct
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from mlx_router import proxy, router as rmod


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start_stub(tag, sync=None, stream_gate=None):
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
            srv.forwarded_gets.append(self.path)
            self.send_json(200, {"group": tag, "path": self.path})

        def do_POST(self):
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            req = json.loads(body or b"{}")
            mode = str(req.get("mode", "200"))
            if mode == "stream":
                self.close_connection = True
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.flush()
                if stream_gate is None:
                    time.sleep(0.18)
                self.wfile.write(b"data: chunk1\n\n")
                self.wfile.flush()
                if stream_gate is not None:
                    assert stream_gate["relayed"].wait(timeout=5)
                else:
                    time.sleep(0.18)
                self.wfile.write(b"data: chunk2\n\n")
                self.wfile.flush()
                return
            if mode in ("sync_drop", "sync_200") and sync is not None:
                sync["entered"].set()
                sync["proceed"].wait(timeout=5)
                if mode == "sync_drop":
                    self.close_connection = True
                    self.connection.shutdown(socket.SHUT_RDWR)
                    return
                return self.send_json(200, {"group": tag, "code": 200})
            if mode == "drop":
                self.close_connection = True
                self.connection.shutdown(socket.SHUT_RDWR)
                return
            if mode == "timeout":
                self.close_connection = True
                time.sleep(0.35)
                return
            code = int(mode)
            self.send_json(code, {"group": tag, "code": code})

    srv = ThreadingHTTPServer(("127.0.0.1", 0), StubHandler)
    srv.forwarded_gets = []
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


def request(port, method, path, body=None, extra_headers=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        headers = {}
        if body is not None:
            headers["Content-Type"] = "application/json"
        if extra_headers:
            headers.update(extra_headers)
        data = json.dumps(body).encode() if body is not None else None
        conn.request(method, path, body=data, headers=headers)
        resp = conn.getresponse()
        raw = resp.read()
        return resp.status, {k.lower(): v for k, v in resp.getheaders()}, raw
    finally:
        conn.close()


def post_conv(port, conv_id, mode, auth=None):
    extra = {"Authorization": f"Bearer {auth}"} if auth else None
    return request(
        port,
        "POST",
        "/v1/chat/completions",
        {"messages": [{"role": "user", "content": conv_id}], "mode": str(mode)},
        extra_headers=extra,
    )


def find_keys_for_both_groups(port, auth=None, prefix="stats-seed"):
    keys = {}
    for i in range(30):
        key = f"{prefix}-{i}"
        code, headers, _ = post_conv(port, key, 200, auth=auth)
        assert code == 200
        grp = headers.get("x-ds41-group")
        assert grp in ("A", "B")
        keys.setdefault(grp, key)
        if len(keys) == 2:
            return keys
    raise AssertionError("failed to route to both A and B")


def abort_post_after_enter(port, conv_id, mode, sync):
    sync["entered"].clear()
    sync["proceed"].clear()
    payload = json.dumps({"messages": [{"role": "user", "content": conv_id}], "mode": mode}).encode()
    raw_req = (
        f"POST /v1/chat/completions HTTP/1.1\r\n"
        f"Host: 127.0.0.1:{port}\r\n"
        f"Content-Type: application/json\r\n"
        f"Content-Length: {len(payload)}\r\n\r\n"
    ).encode() + payload
    sock = socket.create_connection(("127.0.0.1", port), timeout=5)
    try:
        sock.sendall(raw_req)
        assert sync["entered"].wait(timeout=5), f"stub did not receive {mode}"
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    finally:
        sock.close()
    time.sleep(0.05)
    sync["proceed"].set()


def wait_inflight_zero(port, expected_requests):
    st = None
    for _ in range(80):
        code, _, raw = request(port, "GET", "/stats.json")
        assert code == 200
        st = json.loads(raw)
        if st["total"]["inflight"] == 0 and st["total"]["windows"]["1m"]["requests"] >= expected_requests:
            return st
        time.sleep(0.025)
    raise AssertionError(f"router did not settle: {st and st['total']}")


class RouterStatsTests(unittest.TestCase):
    def test_percentiles(self):
        self.assertEqual(rmod.percentiles([]), {"p50": None, "p90": None, "p99": None})
        self.assertEqual(rmod.percentiles([42.5]), {"p50": 42.5, "p90": 42.5, "p99": 42.5})
        shuffled_101 = [float((i * 37) % 101) for i in range(101)]
        self.assertEqual(rmod.percentiles(shuffled_101), {"p50": 50.0, "p90": 90.0, "p99": 99.0})
        seq_100 = [float(i) for i in range(1, 101)]
        self.assertEqual(rmod.percentiles(seq_100), {"p50": 50.5, "p90": 90.1, "p99": 99.01})

    def test_windows_and_ring_buffer(self):
        now = [1000.0]
        ba = rmod.Backend("A", "http://127.0.0.1:11301", box="studio1")
        bb = rmod.Backend("B", "http://127.0.0.1:11302", box="studio2")
        router = rmod.Router(
            [ba, bb],
            title="Test Cluster",
            history_size=20,
            clock=lambda: now[0],
            probe=lambda _: True,
        )

        now[0] = 1100.0
        b, _ = router.pick("sess-expired")
        router.done(b)
        router.record(ba, False, 15.0, 80.0, 100, 200)
        router.record(ba, True, None, 50.0, 100, 50)

        now[0] = 3200.0
        router.record(ba, False, 100.0, 500.0, 300, 600)
        router.record(ba, True, 200.0, 700.0, 300, 100)

        now[0] = 4500.0
        b, _ = router.pick("sess-active-1")
        router.done(b)

        now[0] = 4880.0
        router.record(bb, False, 40.0, 200.0, 150, 400)
        router.record(bb, False, 60.0, 300.0, 150, 500)

        now[0] = 4980.0
        b, _ = router.pick("sess-active-1")
        router.done(b)
        b, _ = router.pick("sess-active-2")
        router.done(b)
        router.record(ba, False, 10.0, 100.0, 50, 120)
        router.record(bb, True, 30.0, 400.0, 60, 80)

        now[0] = 5000.0
        st = router.stats()
        self.assertEqual(st["title"], "Test Cluster")
        self.assertEqual(st["uptime_s"], 4000.0)
        self.assertEqual(st["keys"], 3)
        self.assertEqual(st["sessions"], 2)
        self.assertEqual(st["groups"]["A"]["box"], "studio1")
        self.assertEqual(st["groups"]["B"]["box"], "studio2")

        wa = st["groups"]["A"]["windows"]
        self.assertEqual((wa["1m"]["requests"], wa["1m"]["errors"]), (1, 0))
        self.assertEqual((wa["5m"]["requests"], wa["5m"]["errors"]), (1, 0))
        self.assertEqual((wa["1h"]["requests"], wa["1h"]["errors"]), (3, 1))
        self.assertEqual(wa["1h"]["ttfb_ms"]["p50"], 100.0)
        self.assertEqual(st["groups"]["A"]["bytes_in"], 850)
        self.assertEqual(st["groups"]["A"]["bytes_out"], 1070)

        wb = st["groups"]["B"]["windows"]
        self.assertEqual((wb["1m"]["requests"], wb["1m"]["errors"]), (1, 1))
        self.assertEqual((wb["5m"]["requests"], wb["5m"]["errors"]), (3, 1))
        self.assertEqual(wb["5m"]["ttfb_ms"]["p50"], 40.0)
        self.assertEqual((wb["1h"]["requests"], wb["1h"]["errors"]), (3, 1))

        wt = st["total"]["windows"]
        self.assertEqual((wt["1m"]["requests"], wt["1m"]["errors"]), (2, 1))
        self.assertEqual((wt["5m"]["requests"], wt["5m"]["errors"]), (4, 1))
        self.assertEqual((wt["1h"]["requests"], wt["1h"]["errors"]), (6, 2))

        s1h = st["total"]["series_1h"]
        self.assertEqual((len(s1h["requests"]), len(s1h["errors"])), (60, 60))
        self.assertEqual(len(s1h["ttfb_p90_ms"]), 60)
        self.assertEqual((sum(s1h["requests"]), sum(s1h["errors"])), (6, 2))
        self.assertEqual((s1h["requests"][59], s1h["errors"][59]), (2, 1))
        self.assertEqual((s1h["requests"][57], s1h["errors"][57]), (2, 0))
        self.assertEqual((s1h["requests"][29], s1h["errors"][29]), (2, 1))
        self.assertEqual(s1h["ttfb_p90_ms"][59], 28.0)
        self.assertEqual(s1h["ttfb_p90_ms"][57], 58.0)
        self.assertEqual(s1h["ttfb_p90_ms"][29], 190.0)
        self.assertIsNone(s1h["ttfb_p90_ms"][0])

        now[0] = 5001.0
        for _ in range(30):
            router.record(ba, False, 12.0, 25.0, 10, 20)
        st2 = router.stats()
        self.assertEqual(len(router.records), 20)
        self.assertEqual(st2["total"]["windows"]["1h"]["requests"], 20)

    def test_health_probe_cache(self):
        now = [100.0]
        calls = {"A": 0, "B": 0}
        up = {"A": False, "B": True}

        def fake_probe(b):
            calls[b.name] += 1
            return up[b.name]

        ba = rmod.Backend("A", "http://127.0.0.1:11301")
        bb = rmod.Backend("B", "http://127.0.0.1:11302")
        router = rmod.Router([ba, bb], clock=lambda: now[0], probe=fake_probe)

        st = router.stats()
        self.assertEqual(calls, {"A": 1, "B": 1})
        self.assertTrue(st["groups"]["A"]["down"])
        self.assertEqual(st["groups"]["A"]["state"], "down")
        self.assertEqual(st["groups"]["A"]["failed"], 0)
        self.assertFalse(st["groups"]["B"]["down"])
        self.assertEqual(st["groups"]["B"]["state"], "serving")

        up["A"] = True
        now[0] = 101.5
        st_cached = router.stats()
        self.assertEqual(calls, {"A": 1, "B": 1})
        self.assertTrue(st_cached["groups"]["A"]["down"])

        now[0] = 100.0 + rmod.PROBE_TTL_S + 0.1
        st_recovered = router.stats()
        self.assertEqual(calls, {"A": 2, "B": 2})
        self.assertFalse(st_recovered["groups"]["A"]["down"])
        self.assertEqual(st_recovered["groups"]["A"]["state"], "serving")

        now[0] += 0.5
        router.failed(ba)
        st_failed = router.stats()
        self.assertTrue(st_failed["groups"]["A"]["down"])
        self.assertEqual(st_failed["groups"]["A"]["state"], "down")
        self.assertEqual(st_failed["groups"]["A"]["failed"], 1)

        errs = []
        stop = threading.Event()

        def flip_failed():
            while not stop.is_set():
                router.failed(ba)
                now[0] += rmod.DOWN_S + rmod.PROBE_TTL_S + 1.0

        worker = threading.Thread(target=flip_failed)
        worker.start()
        try:
            for _ in range(200):
                try:
                    router.stats()
                except Exception as exc:
                    errs.append(exc)
                    break
        finally:
            stop.set()
            worker.join(timeout=2)
        self.assertEqual(errs, [])

    def test_client_disconnect_recording(self):
        class FailingWFile:
            def __init__(self, inner, exc, fail_at, on_write=None):
                self._inner = inner
                self._exc = exc
                self._fail_at = fail_at
                self._on_write = on_write
                self.writes = 0

            def write(self, data):
                self.writes += 1
                if self.writes >= self._fail_at:
                    raise self._exc
                result = self._inner.write(data)
                if self._on_write is not None:
                    self._on_write(data)
                return result

            def flush(self):
                return self._inner.flush()

            def close(self):
                return self._inner.close()

            @property
            def closed(self):
                return self._inner.closed

        def send_aborted(port, method, path, fail_spec, body_obj=None):
            payload = json.dumps(body_obj).encode() if body_obj is not None else b""
            hdrs = [f"{method} {path} HTTP/1.1", f"Host: 127.0.0.1:{port}", f"X-Fail-Write: {fail_spec}"]
            if body_obj is not None:
                hdrs.append("Content-Type: application/json")
                hdrs.append(f"Content-Length: {len(payload)}")
            raw_req = ("\r\n".join(hdrs) + "\r\n\r\n").encode() + payload
            with socket.create_connection(("127.0.0.1", port), timeout=5) as sock:
                sock.sendall(raw_req)
                while sock.recv(4096):
                    pass

        stream_gate = {"relayed": threading.Event()}

        def make_server(router_inst, read_s, errs_out):
            class BrokenHandler(proxy.Handler):
                router = router_inst

                def _wrap_wfile(self):
                    spec = self.headers.get("X-Fail-Write")
                    if not spec:
                        return
                    at_s, kind = spec.split(":", 1)
                    exc = ConnectionResetError("client reset") if kind == "reset" else BrokenPipeError("broken pipe")

                    def record_relayed_chunk(data):
                        if b"chunk1" in data:
                            stream_gate["relayed"].set()

                    self.wfile = FailingWFile(self.wfile, exc, int(at_s), record_relayed_chunk)

                def do_GET(self):
                    self._wrap_wfile()
                    super().do_GET()

                def do_POST(self):
                    self._wrap_wfile()
                    super().do_POST()

            BrokenHandler.read_s = read_s

            class QuietServer(proxy.RouterServer):
                def handle_error(self, req, addr):
                    errs_out.append(AssertionError("unexpected handle_error"))

            srv = QuietServer(("127.0.0.1", 0), BrokenHandler)
            threading.Thread(target=srv.serve_forever, daemon=True).start()
            return srv

        stub_a = start_stub("A", stream_gate=stream_gate)
        srv1 = None
        srv2 = None
        try:
            errs1 = []
            ba = rmod.Backend("A", f"http://127.0.0.1:{stub_a.server_port}")
            router1 = rmod.Router([ba], probe=lambda _: True)
            srv1 = make_server(router1, 2.0, errs1)
            p1 = srv1.server_port

            send_aborted(p1, "POST", "/v1/chat/completions", "1:reset", {"messages": [{"role": "user", "content": "c1"}], "mode": "drop"})
            send_aborted(p1, "POST", "/v1/chat/completions", "2:pipe", {"messages": [{"role": "user", "content": "c2"}], "mode": "drop"})
            srv1.RequestHandlerClass.read_s = 0.12
            try:
                send_aborted(p1, "POST", "/v1/chat/completions", "1:pipe", {"messages": [{"role": "user", "content": "c3"}], "mode": "timeout"})
            finally:
                srv1.RequestHandlerClass.read_s = 2.0

            st = router1.stats()
            ga = st["groups"]["A"]
            self.assertEqual((ga["s5xx"], ga["routed"], ga["inflight"]), (3, 0, 0))
            self.assertEqual((ga["windows"]["1m"]["requests"], ga["windows"]["1m"]["errors"]), (3, 3))
            self.assertEqual(ga["bytes_out"], 0)

            send_aborted(p1, "POST", "/v1/chat/completions", "1:reset", {"messages": [{"role": "user", "content": "c4"}], "mode": "200"})
            ga = router1.stats()["groups"]["A"]
            self.assertEqual((ga["routed"], ga["s2xx"], ga["cut"], ga["inflight"]), (1, 1, 0, 0))
            self.assertEqual((ga["windows"]["1m"]["requests"], ga["windows"]["1m"]["errors"]), (4, 3))
            self.assertIsNone(ga["windows"]["1m"]["ttfb_ms"]["p50"])
            self.assertEqual(ga["bytes_out"], 0)

            stream_gate["relayed"].clear()
            send_aborted(p1, "POST", "/v1/chat/completions", "3:pipe", {"messages": [{"role": "user", "content": "c5"}], "mode": "stream"})
            self.assertTrue(stream_gate["relayed"].is_set())
            ga = router1.stats()["groups"]["A"]
            self.assertEqual((ga["routed"], ga["s2xx"], ga["cut"], ga["inflight"]), (2, 2, 0, 0))
            self.assertEqual((ga["windows"]["1m"]["requests"], ga["windows"]["1m"]["errors"]), (5, 3))
            self.assertIsNotNone(ga["windows"]["1m"]["ttfb_ms"]["p50"])
            self.assertEqual(ga["bytes_out"], len(b"data: chunk1\n\n"))

            bytes_before_delayed = ga["bytes_out"]
            base_handler = srv1.RequestHandlerClass

            class DelayedReadHandler(base_handler):
                def relay(self, b, resp, t0):
                    time.sleep(0.18)
                    read1 = resp.read1
                    first_read = True

                    def delayed_read1(size):
                        nonlocal first_read
                        if first_read:
                            first_read = False
                            time.sleep(0.25)
                        return read1(size)

                    resp.read1 = delayed_read1
                    return super().relay(b, resp, t0)

            srv1.RequestHandlerClass = DelayedReadHandler
            stream_gate["relayed"].clear()
            send_aborted(p1, "POST", "/v1/chat/completions", "3:pipe", {"messages": [{"role": "user", "content": "c5-delayed"}], "mode": "stream"})
            self.assertTrue(stream_gate["relayed"].is_set())
            srv1.RequestHandlerClass = base_handler
            ga = router1.stats()["groups"]["A"]
            self.assertEqual(ga["bytes_out"] - bytes_before_delayed, len(b"data: chunk1\n\n"))

            send_aborted(p1, "POST", "/v1/chat/completions", "1:reset", {"messages": [{"role": "user", "content": "c6"}], "mode": "500"})
            ga = router1.stats()["groups"]["A"]
            self.assertEqual((ga["routed"], ga["s5xx"], ga["cut"], ga["inflight"]), (4, 4, 0, 0))
            self.assertEqual((ga["windows"]["1m"]["requests"], ga["windows"]["1m"]["errors"]), (7, 4))

            send_aborted(p1, "GET", "/favicon.ico", "1:pipe")
            send_aborted(p1, "GET", "/stats.json", "2:pipe")
            send_aborted(p1, "GET", "/health", "2:pipe")
            self.assertEqual(router1.stats()["total"]["windows"]["1m"]["requests"], 7)
            self.assertEqual(errs1, [])

            errs2 = []
            dead_port = free_port()
            bd = rmod.Backend("A", f"http://127.0.0.1:{dead_port}")
            router2 = rmod.Router([bd], probe=lambda _: False)
            srv2 = make_server(router2, 0.12, errs2)
            p2 = srv2.server_port
            send_aborted(p2, "POST", "/v1/chat/completions", "1:reset", {"messages": [{"role": "user", "content": "d1"}]})
            send_aborted(p2, "POST", "/v1/chat/completions", "2:pipe", {"messages": [{"role": "user", "content": "d2"}]})
            st2 = router2.stats()
            self.assertEqual(st2["total"]["windows"]["1m"]["requests"], 2)
            self.assertEqual(st2["total"]["windows"]["1m"]["errors"], 2)
            self.assertEqual(st2["total"]["bytes_out"], 0)
            self.assertEqual(st2["groups"]["A"]["inflight"], 0)
            self.assertEqual(errs2, [])
        finally:
            if srv1 is not None:
                srv1.shutdown()
                srv1.server_close()
            if srv2 is not None:
                srv2.shutdown()
                srv2.server_close()
            stub_a.shutdown()
            stub_a.server_close()

    def test_http_endpoints(self):
        secret_key = "sk-live-secret-token-999"
        sync_a = {"entered": threading.Event(), "proceed": threading.Event()}
        sync_b = {"entered": threading.Event(), "proceed": threading.Event()}
        stub_a = start_stub("A", sync=sync_a)
        stub_b = start_stub("B", sync=sync_b)
        ba = rmod.Backend("A", f"http://127.0.0.1:{stub_a.server_port}", box="studio1")
        bb = rmod.Backend("B", f"http://127.0.0.1:{stub_b.server_port}", box="studio2")
        router = rmod.Router([ba, bb], title="My Router", api_key=secret_key, probe_ttl=0.2)
        srv = proxy.RouterServer(("127.0.0.1", 0), proxy.Handler, router=router, read_s=2.0)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        rport = srv.server_port
        try:
            for asset_path in (
                "/favicon.ico",
                "/favicon.ico?v=1",
                "/favicon.svg",
                "/apple-touch-icon.png",
                "/apple-touch-icon-precomposed.png",
                "/.well-known/appspecific/com.chrome.devtools.json",
                "/robots.txt",
            ):
                acode, ahdrs, araw = request(rport, "GET", asset_path)
                self.assertEqual(acode, 204, asset_path)
                self.assertEqual(araw, b"")
                self.assertNotIn("content-length", ahdrs)
            self.assertEqual(stub_a.forwarded_gets, [])
            self.assertEqual(stub_b.forwarded_gets, [])

            _, _, idle_raw = request(rport, "GET", "/stats.json")
            self.assertNotIn(secret_key.encode(), idle_raw)
            idle_stats = json.loads(idle_raw)
            self.assertEqual(idle_stats["title"], "My Router")
            self.assertEqual(idle_stats["total"]["routed"], 0)
            self.assertEqual(idle_stats["total"]["windows"]["1m"]["requests"], 0)

            st, shdrs, sbody = post_conv(rport, "stream-conv-1", "stream", auth=secret_key)
            self.assertEqual(st, 200)
            self.assertEqual(sbody, b"data: chunk1\n\ndata: chunk2\n\n")
            sgrp = shdrs.get("x-ds41-group")
            self.assertIn(sgrp, ("A", "B"))

            stats = wait_inflight_zero(rport, 1)
            code, _, stats_raw = request(rport, "GET", "/stats.json")
            self.assertEqual(code, 200)
            self.assertNotIn(secret_key.encode(), stats_raw)
            stats = json.loads(stats_raw)
            sw = stats["groups"][sgrp]["windows"]["1m"]
            self.assertEqual((sw["requests"], sw["errors"]), (1, 0))
            ttfb = sw["ttfb_ms"]["p50"]
            dur = sw["duration_ms"]["p50"]
            self.assertIsNotNone(ttfb)
            self.assertGreaterEqual(ttfb, 140.0)
            self.assertGreaterEqual(dur, 320.0)
            self.assertGreaterEqual(dur - ttfb, 130.0)
            self.assertEqual(stats["groups"][sgrp]["bytes_out"], len(b"data: chunk1\n\ndata: chunk2\n\n"))
            self.assertGreater(stats["groups"][sgrp]["bytes_in"], 0)

            keys = find_keys_for_both_groups(rport, auth=secret_key)
            st_a, _, _ = post_conv(rport, keys["A"], 500, auth=secret_key)
            st_b, _, _ = post_conv(rport, keys["B"], 404, auth=secret_key)
            self.assertEqual((st_a, st_b), (500, 404))

            mcode, mhdrs, _ = request(rport, "GET", "/v1/models")
            self.assertEqual(mcode, 200)
            self.assertIn(mhdrs.get("x-ds41-group"), ("A", "B"))
            self.assertEqual(len(stub_a.forwarded_gets) + len(stub_b.forwarded_gets), 1)

            pre_ab = wait_inflight_zero(rport, 6)
            abort_post_after_enter(rport, keys["A"], "sync_drop", sync_a)
            post_ab_a = wait_inflight_zero(rport, pre_ab["total"]["windows"]["1m"]["requests"] + 1)
            self.assertEqual(post_ab_a["groups"]["A"]["s5xx"], pre_ab["groups"]["A"]["s5xx"] + 1)
            self.assertEqual(post_ab_a["groups"]["A"]["bytes_out"], pre_ab["groups"]["A"]["bytes_out"])

            abort_post_after_enter(rport, keys["B"], "sync_200", sync_b)
            post_ab_b = wait_inflight_zero(rport, pre_ab["total"]["windows"]["1m"]["requests"] + 2)
            self.assertEqual(post_ab_b["groups"]["B"]["routed"], pre_ab["groups"]["B"]["routed"] + 1)
            self.assertEqual(post_ab_b["groups"]["B"]["s2xx"], pre_ab["groups"]["B"]["s2xx"] + 1)
            self.assertEqual(post_ab_b["groups"]["B"]["cut"], 0)
            self.assertEqual(post_ab_b["groups"]["B"]["bytes_out"], pre_ab["groups"]["B"]["bytes_out"])

            stub_a.shutdown()
            stub_a.server_close()
            stub_a = None
            time.sleep(0.3)

            _, _, stats_raw = request(rport, "GET", "/stats.json")
            stats = json.loads(stats_raw)
            self.assertTrue(stats["groups"]["A"]["down"])
            self.assertEqual(stats["groups"]["A"]["state"], "down")
            self.assertFalse(stats["groups"]["B"]["down"])
            self.assertEqual(stats["groups"]["B"]["state"], "serving")

            st_failover, fhdrs, _ = post_conv(rport, keys["A"], 200)
            self.assertEqual(st_failover, 200)
            self.assertEqual(fhdrs.get("x-ds41-group"), "B")

            _, _, stats_raw = request(rport, "GET", "/stats.json")
            stats = json.loads(stats_raw)
            self.assertGreaterEqual(stats["groups"]["A"]["failed"], 1)

            stub_b.shutdown()
            stub_b.server_close()
            stub_b = None
            st_none, _, _ = post_conv(rport, keys["B"], 200)
            self.assertEqual(st_none, 503)
        finally:
            srv.shutdown()
            srv.server_close()
            if stub_a is not None:
                stub_a.shutdown()
                stub_a.server_close()
            if stub_b is not None:
                stub_b.shutdown()
                stub_b.server_close()


if __name__ == "__main__":
    unittest.main()
