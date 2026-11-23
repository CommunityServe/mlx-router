"""Tests for memory refusal retry/re-home and loopback key injection."""
import http.client
import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from mlx_router import proxy, router as rmod

ROUTER_KEY = "sk-router-step0-key"

GUARD_REFUSAL_TPL = (
    "Prompt ({tokens} tokens) requires ~{need}MB GPU memory but only ~{avail}MB is available "
    "and the hot prefix cache holds ~1024MB more, all of which can be reclaimed "
    "(~1024MB \u2014 the shortfall is elsewhere), which is not enough. "
    "Reduce prompt size, lower --ctx-size, or use a smaller model."
)
PREFILL_REFUSAL_TPL = (
    "This prompt ({tokens} tokens) does not fit in GPU memory even after freeing the prefix cache: "
    "it requires ~{need}MB GPU memory but only ~{avail}MB is available. "
    "It was refused before any work started. "
    "Reduce the prompt length, lower --ctx-size, or free memory on the machine."
)


def start_stub(tag, require_key=None):
    state = {"mode": "ok", "seen": [], "hold_entered": threading.Event(), "hold_release": threading.Event()}

    class StubHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            pass

        def send_json(self, code, payload):
            data = json.dumps(payload).encode("utf-8")
            self.close_connection = True
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(data)

        def send_sse(self, frames):
            raw = b"".join(frames)
            self.close_connection = True
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Connection", "close")
            self.end_headers()
            for frame in frames:
                self.wfile.write(frame)
                self.wfile.flush()

        def check_auth(self):
            if require_key is None:
                return True
            if self.headers.get("Authorization") == f"Bearer {require_key}":
                return True
            self.send_json(401, {"error": {"message": "unauthorized", "type": "authentication_error"}})
            return False

        def do_GET(self):
            if self.path == "/health":
                return self.send_json(200, {"status": "ok"})
            state["seen"].append(("GET", self.path, dict(self.headers)))
            if not self.check_auth():
                return
            self.send_json(200, {"group": tag, "path": self.path})

        def do_POST(self):
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            state["seen"].append(("POST", self.path, dict(self.headers)))
            if not self.check_auth():
                return
            req = json.loads(body or b"{}")
            if req.get("hold"):
                state["hold_entered"].set()
                state["hold_release"].wait(timeout=10)
                return self.send_json(200, {"group": tag, "held": True})
            mode = state["mode"]
            if mode == "guard_refuse":
                msg = GUARD_REFUSAL_TPL.format(tokens=524288, need=7800, avail=4100 + ord(tag[-1]))
                return self.send_json(400, {"error": {"message": msg, "type": "invalid_request_error"}})
            if mode == "prefill_refuse":
                msg = PREFILL_REFUSAL_TPL.format(tokens=524288, need=7900, avail=3900 + ord(tag[-1]))
                return self.send_json(400, {"error": {"message": msg, "type": "invalid_request_error"}})
            if mode == "reason_refuse":
                return self.send_json(
                    400,
                    {"error": {"message": "admission declined", "type": "invalid_request_error", "reason": "memory_refused"}},
                )
            if mode == "oom_503":
                return self.send_json(
                    503,
                    {"error": {"message": "GenerationOutOfMemory: out of GPU memory", "type": "server_error"}},
                )
            if mode == "oom_400":
                return self.send_json(
                    400,
                    {"error": {"message": "Server ran out of GPU memory during this request.", "type": "server_error"}},
                )
            if mode == "ctx_400":
                msg = "Prompt exceeds maximum context length: 1200000 tokens requested, 1048576 available"
                return self.send_json(400, {"error": {"message": msg, "type": "invalid_request_error"}})
            if mode == "empty_400":
                return self.send_json(400, {"error": {"message": "the prompt encodes to no tokens", "type": "invalid_request_error"}})
            if mode == "sse_reason_refuse":
                role = b'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n'
                err = b'event: error\ndata: {"error":{"message":"prefill declined","type":"invalid_request_error","reason":"memory_refused"}}\n\n'
                return self.send_sse([role, err])
            if mode == "sse_text_refuse":
                role = b'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n'
                msg = PREFILL_REFUSAL_TPL.format(tokens=524288, need=7900, avail=3900 + ord(tag[-1]))
                err = ("data: " + json.dumps({"error": {"message": msg, "type": "invalid_request_error"}}) + "\n\n").encode()
                return self.send_sse([role, err])
            if mode == "sse_chat_mentions_gpu":
                role = b'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n'
                content = b'data: {"choices":[{"delta":{"content":"GPU memory and \\"reason\\":\\"memory_refused\\" discussed normally"}}]}\n\n'
                done = b"data: [DONE]\n\n"
                return self.send_sse([role, content, done])
            if mode == "sse_oom_midstream":
                role = b'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n'
                tok = b'data: {"choices":[{"delta":{"content":"partial"}}]}\n\n'
                err = b'event: error\ndata: {"error":{"message":"Server ran out of GPU memory during this request.","type":"server_error"}}\n\n'
                return self.send_sse([role, tok, err])
            self.send_json(200, {"group": tag, "choices": [{"message": {"content": "ok"}}]})

    srv = ThreadingHTTPServer(("127.0.0.1", 0), StubHandler)
    srv.daemon_threads = True
    srv.state = state
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


def request(port, method, path, body=None, headers=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        hdrs = {}
        if body is not None:
            hdrs["Content-Type"] = "application/json"
            data = json.dumps(body).encode("utf-8")
        else:
            data = None
        if headers:
            hdrs.update(headers)
        conn.request(method, path, body=data, headers=hdrs)
        resp = conn.getresponse()
        raw = resp.read()
        return resp.status, {k.lower(): v for k, v in resp.getheaders()}, raw
    finally:
        conn.close()


def post_chat(port, conv_key, extra=None, headers=None):
    payload = {"messages": [{"role": "user", "content": conv_key}]}
    if extra:
        payload.update(extra)
    return request(port, "POST", "/v1/chat/completions", payload, headers=headers)


def stats_groups(port):
    st, _, raw = request(port, "GET", "/stats.json")
    assert st == 200
    return json.loads(raw)["groups"]


class RouterRefusalTests(unittest.TestCase):
    def test_is_memory_refusal_helper(self):
        self.assertTrue(rmod.is_memory_refusal(b'{"error":{"message":"short","reason":"memory_refused"}}'))
        self.assertTrue(rmod.is_memory_refusal(b'{"error":{"message":"requires ~8000MB GPU memory but only ~4000MB is available"}}'))
        self.assertTrue(rmod.is_memory_refusal(b'{"error":{"message":"This prompt (100 tokens) does not fit in GPU memory"}}'))
        self.assertFalse(rmod.is_memory_refusal(b'{"error":{"message":"Server ran out of GPU memory during this request."}}'))
        self.assertFalse(rmod.is_memory_refusal(b'{"error":"Server ran out of GPU memory during this request."}'))
        self.assertFalse(rmod.is_memory_refusal(b'Server ran out of GPU memory during this request.'))
        self.assertFalse(rmod.is_memory_refusal(b'{"error":{"message":"requires GPU memory","reason":"other"}}'))
        self.assertTrue(rmod.is_memory_refusal(b'data: {"error":{"message":"x","reason":"memory_refused"}}\n\n', is_stream=True))
        self.assertFalse(rmod.is_memory_refusal(b'data: {"choices":[{"delta":{"content":"GPU memory"}}]}\n\n', is_stream=True))

    def test_refusal_retry_and_exhaustion(self):
        stubs = {name: start_stub(name) for name in ("S1", "S2", "S3", "S4")}
        backends = [rmod.Backend(n, f"http://127.0.0.1:{s.server_port}") for n, s in stubs.items()]
        router = rmod.Router(backends, probe=lambda _: True)
        srv = proxy.RouterServer(("127.0.0.1", 0), proxy.Handler, router=router)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        rport = srv.server_port
        holders = []
        try:
            st, hdrs, _ = post_chat(rport, "conv-alpha")
            self.assertEqual((st, hdrs.get("x-ds41-group")), (200, "S1"))

            for idx, busy_name in enumerate(("S2", "S3")):
                t = threading.Thread(
                    target=post_chat,
                    args=(rport, f"hold-{idx}"),
                    kwargs={"extra": {"hold": True}},
                    daemon=True,
                )
                t.start()
                holders.append(t)
                self.assertTrue(stubs[busy_name].state["hold_entered"].wait(timeout=5))

            stubs["S1"].state["mode"] = "guard_refuse"
            st, hdrs, _ = post_chat(rport, "conv-alpha")
            self.assertEqual((st, hdrs.get("x-ds41-group")), (200, "S4"))
            rj = stats_groups(rport)
            self.assertFalse(rj["S1"]["down"])
            self.assertEqual((rj["S1"]["failed"], rj["S1"]["refused"], rj["S4"]["refused"]), (0, 1, 0))

            stubs["S1"].state["mode"] = "ok"
            stubs["S1"].state["seen"].clear()
            st, hdrs, _ = post_chat(rport, "conv-alpha")
            self.assertEqual((st, hdrs.get("x-ds41-group")), (200, "S4"))
            self.assertEqual(stubs["S1"].state["seen"], [])

            stubs["S2"].state["hold_release"].set()
            holders[0].join(timeout=5)

            stubs["S4"].state["mode"] = "prefill_refuse"
            st, hdrs, _ = post_chat(rport, "conv-alpha")
            self.assertEqual((st, hdrs.get("x-ds41-group")), (200, "S1"))
            self.assertEqual(stats_groups(rport)["S4"]["refused"], 1)
            stubs["S4"].state["mode"] = "ok"

            stubs["S3"].state["hold_release"].set()
            holders[1].join(timeout=5)

            stubs["S1"].state["mode"] = "reason_refuse"
            st, hdrs, _ = post_chat(rport, "conv-alpha")
            self.assertEqual((st, hdrs.get("x-ds41-group")), (200, "S4"))
            self.assertEqual(stats_groups(rport)["S1"]["refused"], 2)
            stubs["S1"].state["mode"] = "ok"

            for mode, exp_code, sub in (
                ("ctx_400", 400, "exceeds maximum context length"),
                ("empty_400", 400, "encodes to no tokens"),
                ("oom_503", 503, "GenerationOutOfMemory"),
                ("oom_400", 400, "ran out of GPU memory during this request"),
            ):
                for s in stubs.values():
                    s.state["seen"].clear()
                stubs["S4"].state["mode"] = mode
                st, _, raw = post_chat(rport, "conv-alpha")
                stubs["S4"].state["mode"] = "ok"
                self.assertEqual(st, exp_code)
                self.assertIn(sub, raw.decode("utf-8"))
                touched = [n for n, s in stubs.items() if s.state["seen"]]
                self.assertEqual(touched, ["S4"])

            stubs["S1"].state["mode"] = "guard_refuse"
            stubs["S2"].state["mode"] = "prefill_refuse"
            stubs["S3"].state["mode"] = "reason_refuse"
            stubs["S4"].state["mode"] = "prefill_refuse"
            before_ref = {n: stats_groups(rport)[n]["refused"] for n in stubs}
            st, hdrs, _ = post_chat(rport, "conv-alpha")
            self.assertEqual(st, 400)
            self.assertIn(hdrs.get("x-ds41-group"), stubs)
            after_rj = stats_groups(rport)
            for n in stubs:
                self.assertFalse(after_rj[n]["down"])
                self.assertEqual(after_rj[n]["refused"], before_ref[n] + 1)
            for s in stubs.values():
                s.state["mode"] = "ok"
            st, hdrs, _ = post_chat(rport, "conv-alpha")
            self.assertEqual((st, hdrs.get("x-ds41-group")), (200, "S4"))
        finally:
            for s in stubs.values():
                s.state["hold_release"].set()
            srv.shutdown()
            srv.server_close()
            for s in stubs.values():
                s.shutdown()
                s.server_close()

    def test_stream_refusal_rehome(self):
        stubs = {name: start_stub(name) for name in ("S1", "S2", "S3", "S4")}
        backends = [rmod.Backend(n, f"http://127.0.0.1:{s.server_port}") for n, s in stubs.items()]
        router = rmod.Router(backends, probe=lambda _: True)
        srv = proxy.RouterServer(("127.0.0.1", 0), proxy.Handler, router=router)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        rport = srv.server_port
        try:
            st, hdrs, _ = post_chat(rport, "stream-conv")
            self.assertEqual((st, hdrs.get("x-ds41-group")), (200, "S1"))

            stubs["S1"].state["mode"] = "sse_chat_mentions_gpu"
            st, hdrs, raw = post_chat(rport, "stream-conv", extra={"stream": True})
            self.assertEqual((st, hdrs.get("x-ds41-group")), (200, "S1"))
            self.assertIn(b"discussed normally", raw)
            self.assertEqual(stats_groups(rport)["S1"]["refused"], 0)
            stubs["S1"].state["mode"] = "ok"

            stubs["S1"].state["mode"] = "sse_oom_midstream"
            st, hdrs, raw = post_chat(rport, "stream-conv", extra={"stream": True})
            self.assertEqual((st, hdrs.get("x-ds41-group")), (200, "S1"))
            self.assertIn(b"ran out of GPU memory during this request", raw)
            self.assertEqual(stats_groups(rport)["S1"]["refused"], 0)
            stubs["S1"].state["mode"] = "ok"
            _, hdrs, _ = post_chat(rport, "stream-conv")
            self.assertEqual(hdrs.get("x-ds41-group"), "S1")

            stubs["S1"].state["mode"] = "sse_reason_refuse"
            st, hdrs, raw = post_chat(rport, "stream-conv", extra={"stream": True})
            exp_sse = (
                b'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n'
                b'event: error\ndata: {"error":{"message":"prefill declined","type":"invalid_request_error","reason":"memory_refused"}}\n\n'
            )
            self.assertEqual((st, hdrs.get("x-ds41-group")), (200, "S1"))
            self.assertEqual(raw, exp_sse)
            self.assertEqual(stats_groups(rport)["S1"]["refused"], 1)
            self.assertFalse(stats_groups(rport)["S1"]["down"])

            visited = ["S1"]
            for _ in range(3):
                for n in ("S2", "S3", "S4"):
                    stubs[n].state["mode"] = "sse_text_refuse"
                st, hdrs, raw = post_chat(rport, "stream-conv", extra={"stream": True})
                g = hdrs.get("x-ds41-group")
                self.assertEqual(st, 200)
                self.assertNotIn(g, visited)
                self.assertIn(b"GPU memory", raw)
                visited.append(g)
            self.assertEqual(set(visited), {"S1", "S2", "S3", "S4"})
            last_g = visited[-1]

            st, hdrs, _ = post_chat(rport, "stream-conv", extra={"stream": True})
            self.assertEqual((st, hdrs.get("x-ds41-group")), (200, last_g))

            for s in stubs.values():
                s.state["mode"] = "ok"
            st, hdrs, _ = post_chat(rport, "stream-conv")
            self.assertEqual((st, hdrs.get("x-ds41-group")), (200, last_g))
            stubs[last_g].state["mode"] = "sse_reason_refuse"
            post_chat(rport, "stream-conv", extra={"stream": True})
            stubs[last_g].state["mode"] = "ok"
            st, hdrs, _ = post_chat(rport, "stream-conv")
            self.assertEqual(st, 200)
            self.assertNotEqual(hdrs.get("x-ds41-group"), last_g)
        finally:
            srv.shutdown()
            srv.server_close()
            for s in stubs.values():
                s.shutdown()
                s.server_close()

    def test_loopback_key_fallback(self):
        stub_remote_rank = start_stub("S2", require_key=ROUTER_KEY)
        client_ip = ["127.0.0.1"]

        class SpoofableServer(proxy.RouterServer):
            def finish_request(self, req, addr):
                self.RequestHandlerClass(req, (client_ip[0], addr[1]), self)

        b = rmod.Backend("S2", f"http://127.0.0.1:{stub_remote_rank.server_port}")
        router = rmod.Router([b], api_key=ROUTER_KEY, probe=lambda _: True)
        srv = SpoofableServer(("127.0.0.1", 0), proxy.Handler, router=router)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            for lo in ("127.0.0.1", "::1"):
                client_ip[0] = lo
                st, _, _ = post_chat(srv.server_port, f"loopback-{lo}")
                self.assertEqual(st, 200)
            st_m, _, _ = request(srv.server_port, "GET", "/v1/models")
            self.assertEqual(st_m, 200)

            st_bad, _, _ = post_chat(srv.server_port, "loopback-badkey", headers={"Authorization": "Bearer wrong"})
            self.assertEqual(st_bad, 401)

            client_ip[0] = "10.254.12.2"
            st_rem, _, _ = post_chat(srv.server_port, "remote-keyless")
            self.assertEqual(st_rem, 401)

            st_rem_ok, _, _ = post_chat(
                srv.server_port, "remote-keyed", headers={"Authorization": f"Bearer {ROUTER_KEY}"}
            )
            self.assertEqual(st_rem_ok, 200)
        finally:
            srv.shutdown()
            srv.server_close()
            stub_remote_rank.shutdown()
            stub_remote_rank.server_close()


if __name__ == "__main__":
    unittest.main()
