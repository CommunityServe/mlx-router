import http.client
import json
import threading
import time
import unittest
from unittest import mock

from mlx_router.direct import (
    DIRECT_DEADLINE_S,
    DIRECT_TIMEOUT_S,
    DirectCache,
    _default_fetch_metrics,
    direct_rows,
)


class _FakeBackend:
    def __init__(self, name, host, port, scheme="http"):
        self.name = name
        self.host = host
        self.port = port
        self.scheme = scheme


class TestDirectRowsAndCache(unittest.TestCase):
    def test_constants(self):
        self.assertEqual(DIRECT_TIMEOUT_S, 1.0)
        self.assertEqual(DIRECT_DEADLINE_S, 2.0)

    def test_case_04_direct_rows_split_and_missing_ring(self):
        # Case 4: server's ring rows without router_id are direct; server without ring says so
        now = 1000.0
        seen_calls = []
        payloads = {
            "A": (
                200,
                json.dumps({
                    "counters": {},
                    "recent_requests": [
                        {
                            "id": 7,
                            "ts_start": now - 2,
                            "ts_end": now - 1,
                            "path": "/v1/chat/completions",
                            "outcome": "success",
                            "prompt_tokens": 100,
                            "cached_tokens": 0,
                            "generation_tokens": 5,
                            "ttft_ms": 120.0,
                            "dur_ms": 900.0,
                            "stream": True,
                            "client": "other",
                            "peer": "10.0.0.9",
                            "router_id": None,
                            "prompt_tail": "<user>direct q",
                        },
                        {
                            "id": 8,
                            "ts_start": now - 1,
                            "ts_end": now,
                            "path": "/v1/chat/completions",
                            "outcome": "success",
                            "prompt_tokens": 23,
                            "cached_tokens": 11,
                            "generation_tokens": 9,
                            "ttft_ms": 10.0,
                            "dur_ms": 20.0,
                            "stream": False,
                            "client": "omp",
                            "peer": "127.0.0.1",
                            "router_id": "routed-id-123",
                        },
                    ],
                }).encode(),
                "application/json",
            ),
            "B": (200, json.dumps({"counters": {}}).encode(), "application/json"),
        }

        def fetcher(backend, api_key, timeout):
            seen_calls.append((backend.name, api_key, timeout))
            return payloads[backend.name]

        ba = _FakeBackend("A", "127.0.0.1", 11311)
        bb = _FakeBackend("B", "127.0.0.1", 11312)

        rep_a = direct_rows(ba, "secret-key", fetcher=fetcher)
        self.assertTrue(rep_a["available"])
        self.assertEqual(rep_a["at"], "127.0.0.1:11311")
        self.assertEqual(rep_a["via_router"], 1)
        self.assertEqual(rep_a["total"], 2)
        self.assertEqual([r["id"] for r in rep_a["rows"]], [7])
        self.assertEqual(rep_a["rows"][0]["peer"], "10.0.0.9")
        self.assertEqual(rep_a["rows"][0]["prompt_tail"], "<user>direct q")
        self.assertEqual(seen_calls[-1], ("A", "secret-key", DIRECT_TIMEOUT_S))

        rep_b = direct_rows(bb, None, fetcher=fetcher)
        self.assertFalse(rep_b["available"])
        self.assertEqual(rep_b["rows"], [])
        self.assertIn("recent_requests", rep_b["note"])

    def test_direct_rows_error_statuses_and_deep_json(self):
        b = _FakeBackend("A", "127.0.0.1", 11311)

        rep_403 = direct_rows(b, None, fetcher=lambda *_: (403, b"", "application/json"))
        self.assertFalse(rep_403["available"])
        self.assertEqual(rep_403["note"], "/metrics.json answered 403")

        rep_502 = direct_rows(b, None, fetcher=lambda *_: (502, b"", "application/json"))
        self.assertFalse(rep_502["available"])
        self.assertEqual(rep_502["note"], "server unreachable")

        def raising_fetcher(*_):
            raise OSError("connection refused")

        rep_exc = direct_rows(b, None, fetcher=raising_fetcher)
        self.assertFalse(rep_exc["available"])
        self.assertEqual(rep_exc["note"], "server unreachable")

        deep_body = b'{"recent_requests":' + b"[" * 900 + b"]" * 900 + b"}"
        rep_deep = direct_rows(b, None, fetcher=lambda *_: (200, deep_body, "application/json"))
        self.assertTrue(rep_deep["available"])
        self.assertEqual(rep_deep["rows"], [])

        rep_bad = direct_rows(b, None, fetcher=lambda *_: (200, b"{bad", "application/json"))
        self.assertFalse(rep_bad["available"])
        self.assertIn("recent_requests", rep_bad["note"])

    def test_case_09_direct_cache_ttl_and_dripping_deadline(self):
        # Case 9: dripping server times out at deadline and does not stall later polls
        b = _FakeBackend("A", "127.0.0.1", 11311)
        now = [100.0]
        release = threading.Event()
        started = threading.Event()
        fetch_count = [0]
        body_after = [b'{"recent_requests": [{"id": 1, "router_id": null}]}']

        def slow_then_fast_fetcher(backend, api_key, timeout):
            fetch_count[0] += 1
            started.set()
            if fetch_count[0] == 1:
                release.wait(5.0)
            return 200, body_after[0], "application/json"

        try:
            cache = DirectCache(
                [b],
                ttl_s=2.0,
                timeout=0.5,
                deadline_s=0.15,
                fetcher=slow_then_fast_fetcher,
                clock=lambda: now[0],
            )

            t0 = time.monotonic()
            snap1 = cache.snapshot()
            took = time.monotonic() - t0
            self.assertTrue(started.is_set())
            self.assertLess(took, 0.5)
            self.assertFalse(snap1["A"]["available"])
            self.assertIn("did not answer", snap1["A"]["note"])

            # Cached call within TTL returns immediately without starting another fetch
            t1 = time.monotonic()
            snap2 = cache.snapshot()
            self.assertLess(time.monotonic() - t1, 0.05)
            self.assertEqual(snap2, snap1)
            self.assertEqual(fetch_count[0], 1)

            # Even if TTL expires while the first fetch is still stuck, no duplicate fetch starts
            now[0] = 102.5
            snap_still_stuck = cache.snapshot()
            self.assertFalse(snap_still_stuck["A"]["available"])
            self.assertEqual(fetch_count[0], 1)

            # Once the stuck fetch finishes and TTL expires, next poll starts a fresh fetch and recovers
            release.set()
            time.sleep(0.05)
            now[0] = 105.0
            snap3 = cache.snapshot()
            self.assertTrue(snap3["A"]["available"])
            self.assertEqual([r["id"] for r in snap3["A"]["rows"]], [1])
            self.assertEqual(fetch_count[0], 2)
        finally:
            release.set()

    def test_direct_cache_parallel_poll(self):
        # Two backends each sleeping 0.15s should complete in ~0.15s (not 0.30s) under parallel polling
        def slow_fetcher(backend, api_key, timeout):
            time.sleep(0.15)
            return 200, json.dumps({"recent_requests": [{"id": backend.name, "router_id": None}]}).encode(), "application/json"

        b1 = _FakeBackend("A", "127.0.0.1", 1111)
        b2 = _FakeBackend("B", "127.0.0.1", 1112)
        cache = DirectCache([b1, b2], ttl_s=2.0, deadline_s=1.0, fetcher=slow_fetcher)
        t0 = time.monotonic()
        snap = cache.snapshot()
        elapsed = time.monotonic() - t0
        self.assertLess(elapsed, 0.28)
        self.assertTrue(snap["A"]["available"])
        self.assertTrue(snap["B"]["available"])

    def test_default_fetch_metrics_http_and_error(self):
        fake_resp = mock.Mock()
        fake_resp.status = 200
        fake_resp.read.return_value = b'{"recent_requests":[]}'
        fake_resp.getheader.return_value = "application/json"
        fake_conn = mock.Mock()
        fake_conn.getresponse.return_value = fake_resp

        b_http = _FakeBackend("A", "127.0.0.1", 11311, scheme="http")
        with mock.patch("http.client.HTTPConnection", return_value=fake_conn) as mk_http:
            status, data, ctype = _default_fetch_metrics(b_http, "my-key", timeout=0.75)
        mk_http.assert_called_once_with("127.0.0.1", 11311, timeout=0.75)
        fake_conn.request.assert_called_once_with(
            "GET",
            "/metrics.json",
            headers={"Connection": "close", "Authorization": "Bearer my-key"},
        )
        fake_conn.close.assert_called_once()
        self.assertEqual((status, data, ctype), (200, b'{"recent_requests":[]}', "application/json"))

        # OSError returns 502 and still closes connection
        err_conn = mock.Mock()
        err_conn.request.side_effect = OSError("network down")
        with mock.patch("http.client.HTTPSConnection", return_value=err_conn) as mk_https:
            b_https = _FakeBackend("S", "10.0.0.2", 443, scheme="https")
            res = _default_fetch_metrics(b_https, None, timeout=1.0)
        mk_https.assert_called_once_with("10.0.0.2", 443, timeout=1.0)
        err_conn.close.assert_called_once()
        self.assertEqual(res, (502, b"", "application/json"))


if __name__ == "__main__":
    unittest.main()
