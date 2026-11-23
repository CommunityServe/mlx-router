"""Tests for HTTP FrameSink: POST /frame?fmt=888, X-Api-Key, change-only, no redirects."""
from __future__ import annotations

import http.server
import os
import tempfile
import threading
import unittest


class _StubRelayHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length) if length > 0 else b""
        rec = {
            "path": self.path,
            "headers": {k.lower(): v for k, v in self.headers.items()},
            "body": body,
        }
        self.server.records.append(rec)
        if self.server.redirect_to:
            self.send_response(self.server.redirect_code)
            self.send_header("Location", self.server.redirect_to)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        code = self.server.status_code
        resp = b"ok" if code < 400 else b"err"
        self.send_response(code)
        self.send_header("Content-Length", str(len(resp)))
        self.end_headers()
        self.wfile.write(resp)


class _StubRelay:
    def __init__(self, status_code=200, redirect_to=None, redirect_code=302):
        self.srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _StubRelayHandler)
        self.srv.records = []
        self.srv.status_code = status_code
        self.srv.redirect_to = redirect_to
        self.srv.redirect_code = redirect_code
        self.thread = threading.Thread(target=self.srv.serve_forever, daemon=True)

    @property
    def url(self):
        host, port = self.srv.server_address
        return f"http://{host}:{port}"

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *args):
        self.srv.shutdown()
        self.srv.server_close()
        self.thread.join(timeout=2)


class TestFrameSink(unittest.TestCase):
    def test_posts_only_on_change_with_api_key(self):
        from mlx_router.display.sink import FrameSink

        with tempfile.TemporaryDirectory() as td:
            key_path = os.path.join(td, "relay.key")
            with open(key_path, "w") as f:
                f.write("  super-secret-relay-key-12345  \n")

            with _StubRelay() as relay:
                sink = FrameSink(relay.url + "/", key_file=key_path)
                frame1 = b"\x01" * (128 * 64 * 3)
                frame2 = b"\x02" * (128 * 64 * 3)

                self.assertTrue(sink.push(frame1))
                self.assertEqual(sink.sent, 1)
                self.assertTrue(sink.last_ok)

                # Identical frame is NOT posted again
                self.assertFalse(sink.push(frame1))
                self.assertEqual(sink.sent, 1)

                # Changed frame IS posted
                self.assertTrue(sink.push(frame2))
                self.assertEqual(sink.sent, 2)

                self.assertEqual(len(relay.srv.records), 2)
                self.assertEqual(relay.srv.records[0]["path"], "/frame?fmt=888")
                self.assertEqual(relay.srv.records[0]["headers"].get("x-api-key"), "super-secret-relay-key-12345")
                self.assertEqual(relay.srv.records[0]["headers"].get("content-type"), "application/octet-stream")
                self.assertEqual(relay.srv.records[0]["body"], frame1)
                self.assertEqual(relay.srv.records[1]["body"], frame2)

    def test_no_key_file_omits_header(self):
        from mlx_router.display.sink import FrameSink

        with _StubRelay() as relay:
            sink = FrameSink(relay.url, key_file=None)
            frame = b"\x05" * (128 * 64 * 3)
            self.assertTrue(sink.push(frame))
            self.assertNotIn("x-api-key", relay.srv.records[0]["headers"])

    def test_never_follows_redirects(self):
        from mlx_router.display.sink import FrameSink

        with _StubRelay() as target, _StubRelay(redirect_to=target.url + "/frame?fmt=888", redirect_code=307) as redir:
            sink = FrameSink(redir.url, key_file=None)
            frame = b"\x09" * (128 * 64 * 3)
            self.assertFalse(sink.push(frame))
            self.assertFalse(sink.last_ok)
            self.assertEqual(sink.sent, 0)
            self.assertEqual(len(target.srv.records), 0)
            self.assertIsNotNone(sink.last_error)
            self.assertIn("307", sink.last_error)

    def test_missing_key_file_does_not_leak_secret_or_crash(self):
        from mlx_router.display.sink import FrameSink

        with _StubRelay() as relay:
            sink = FrameSink(relay.url, key_file="/nonexistent/path/secret.key")
            frame = b"\x07" * (128 * 64 * 3)
            self.assertFalse(sink.push(frame))
            self.assertFalse(sink.last_ok)
            self.assertIsNotNone(sink.last_error)
            self.assertEqual(len(relay.srv.records), 0)


if __name__ == "__main__":
    unittest.main()
