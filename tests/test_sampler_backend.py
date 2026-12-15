import json
import threading
import time
import unittest
from types import SimpleNamespace
from unittest import mock

try:
    from mlx_router.sampler import BackendSampler, fetch_metrics
    SAMPLER_IMPORT_ERROR = None
except ImportError as exc:
    BackendSampler = None
    fetch_metrics = None
    SAMPLER_IMPORT_ERROR = exc


def _backend(name="S1", host="127.0.0.1", port=11311, box="studio1", mem_total_gb=256):
    return SimpleNamespace(name=name, host=host, port=port, box=box, mem_total_gb=mem_total_gb)


def _payload(
    *,
    start=1000.0,
    gen_live=0,
    pre_live=0,
    running=0,
    waiting=0,
    prefilling=0,
    memory_mb=65536.0,
    gpu_pct=42.5,
    gen_total=0,
    pre_total=0,
    dec_s=0.0,
    pre_s=0.0,
    cache_hits=0,
    cache_queries=0,
    requests_total=0,
    ttft_buckets=None,
    ttft_key="time_to_first_token_ms",
    sessions=None,
    recent_requests=None,
):
    hist = {
        "decode_time_seconds": {"sum": dec_s},
        "prefill_time_seconds": {"sum": pre_s},
    }
    if ttft_buckets is not None:
        hist[ttft_key] = ttft_buckets
    doc = {
        "gauges": {
            "process_start_time_seconds": start,
            "generation_tokens_live": gen_live,
            "prefill_tokens_live": pre_live,
            "requests_running": running,
            "requests_waiting": waiting,
            "requests_prefilling": prefilling,
            "memory_mb": memory_mb,
            "gpu_utilization_pct": gpu_pct,
        },
        "counters": {
            "generation_tokens_total": gen_total,
            "prefill_tokens_total": pre_total,
            "prefix_cache_hits_total": cache_hits,
            "prefix_cache_queries_total": cache_queries,
            "requests_total": requests_total,
        },
        "histograms": hist,
        "sessions": sessions if sessions is not None else [],
    }
    if recent_requests is not None:
        doc["recent_requests"] = recent_requests
    return doc


class TestBackendSamplerSnapshot(unittest.TestCase):
    def setUp(self):
        if SAMPLER_IMPORT_ERROR is not None:
            raise SAMPLER_IMPORT_ERROR

    def test_snapshot_shape_and_excludes_recent_requests(self):
        now = [100.0]
        b1 = _backend("S1", "127.0.0.1", 11311, "studio1", 256)

        def fetcher(b):
            return _payload(
                running=1,
                waiting=2,
                prefilling=0,
                gen_live=100,
                memory_mb=131072.0,
                gpu_pct=77.5,
                sessions=[
                    {
                        "phase": "decode",
                        "context_tokens": 1024,
                        "cached_tokens": 512,
                        "generated_tokens": 64,
                        "client": "10.0.0.5",
                    }
                ],
                recent_requests=[{"prompt_tail": "SECRET PROMPT", "id": "r1"}],
            )

        sampler = BackendSampler([b1], interval_s=1.0, history=10, fetcher=fetcher, clock=lambda: now[0])

        # Initial snapshot before sampling matches §5.1 schema
        init_snap = sampler.snapshot()
        self.assertEqual(set(init_snap.keys()), {"now", "interval_s", "backends"})
        self.assertEqual(init_snap["now"], 100.0)
        self.assertEqual(init_snap["interval_s"], 1.0)
        s1 = init_snap["backends"]["S1"]
        self.assertEqual(
            set(s1.keys()),
            {"at", "box", "ok", "note", "fetched_at", "mem_total_gb", "latest", "series", "window_5m", "sessions"},
        )
        self.assertEqual(s1["at"], "127.0.0.1:11311")
        self.assertEqual(s1["box"], "studio1")
        self.assertFalse(s1["ok"])
        self.assertIsNone(s1["fetched_at"])
        self.assertEqual(
            set(s1["latest"].keys()),
            {
                "decode_tps",
                "prefill_tps",
                "running",
                "waiting",
                "prefilling",
                "memory_gb",
                "gpu_pct",
                "ttft_p50_ms",
                "ttft_p90_ms",
                "cache_hit_rate",
            },
        )
        self.assertEqual(
            set(s1["series"].keys()),
            {"t", "decode_tps", "prefill_tps", "running", "waiting", "memory_gb", "gpu_pct"},
        )
        self.assertEqual(
            set(s1["window_5m"].keys()),
            {"ttft_p50_ms", "ttft_p90_ms", "cache_hit_rate", "requests"},
        )

        # Sample once
        now[0] = 101.0
        sampler.sample_once()
        snap = sampler.snapshot()
        raw = json.dumps(snap, allow_nan=False)
        self.assertNotIn("recent_requests", raw)
        self.assertNotIn("SECRET PROMPT", raw)

        s1 = snap["backends"]["S1"]
        self.assertTrue(s1["ok"])
        self.assertEqual(s1["note"], "")
        self.assertEqual(s1["fetched_at"], 101.0)
        self.assertEqual(s1["latest"]["running"], 1)
        self.assertEqual(s1["latest"]["waiting"], 2)
        self.assertEqual(s1["latest"]["memory_gb"], 128.0)
        self.assertEqual(s1["latest"]["gpu_pct"], 77.5)
        self.assertEqual(s1["sessions"][0]["phase"], "decode")
        self.assertEqual(s1["sessions"][0]["context_tokens"], 1024)
        self.assertEqual(len(s1["series"]["t"]), 1)

    def test_window_5m_ttft_cache_hit_and_restart_resets(self):
        now = [1000.0]
        state = {"payload": None}
        b1 = _backend("S1", "127.0.0.1", 11311, "studio1", 256)

        sampler = BackendSampler([b1], interval_s=1.0, history=10, fetcher=lambda b: state["payload"], clock=lambda: now[0])

        # t=1000 baseline
        state["payload"] = _payload(
            start=500.0,
            requests_total=100,
            cache_hits=50,
            cache_queries=100,
            ttft_buckets={"buckets": {"10": 10, "50": 20, "100": 30, "+Inf": 30}, "count": 30},
        )
        sampler.sample_once()
        w = sampler.snapshot()["backends"]["S1"]["window_5m"]
        self.assertEqual(w["requests"], 0)
        self.assertIsNone(w["ttft_p50_ms"])
        self.assertIsNone(w["cache_hit_rate"])

        # t=1010: +20 requests, +15 hits / +20 queries, TTFT buckets: +5 in <=10, +10 in <=50, +5 in <=100
        now[0] = 1010.0
        state["payload"] = _payload(
            start=500.0,
            requests_total=120,
            cache_hits=65,
            cache_queries=120,
            ttft_buckets={"buckets": {"10": 15, "50": 35, "100": 50, "+Inf": 50}, "count": 50},
        )
        sampler.sample_once()
        snap = sampler.snapshot()["backends"]["S1"]
        w = snap["window_5m"]
        self.assertEqual(w["requests"], 20)
        self.assertAlmostEqual(w["cache_hit_rate"], 0.75, places=4)
        self.assertAlmostEqual(w["ttft_p50_ms"], 30.0, places=2)
        self.assertAlmostEqual(w["ttft_p90_ms"], 80.0, places=2)
        self.assertEqual(snap["latest"]["ttft_p50_ms"], w["ttft_p50_ms"])
        self.assertEqual(snap["latest"]["ttft_p90_ms"], w["ttft_p90_ms"])
        self.assertEqual(snap["latest"]["cache_hit_rate"], w["cache_hit_rate"])

        # Restart 1: process_start_time_seconds changes -> resets 5m window
        now[0] = 1020.0
        state["payload"] = _payload(
            start=600.0,
            requests_total=0,
            cache_hits=0,
            cache_queries=0,
            ttft_key="time_to_first_token_seconds",
            ttft_buckets={
                "buckets": [
                    {"le": 0.01, "count": 0},
                    {"le": 0.05, "count": 0},
                    {"le": "+Inf", "count": 0},
                ],
                "count": 0,
            },
        )
        sampler.sample_once()
        w = sampler.snapshot()["backends"]["S1"]["window_5m"]
        self.assertEqual(w["requests"], 0)
        self.assertIsNone(w["ttft_p50_ms"])
        self.assertIsNone(w["cache_hit_rate"])

        # Add requests after restart 1 (list-of-dicts bucket format in seconds)
        now[0] = 1030.0
        state["payload"] = _payload(
            start=600.0,
            requests_total=10,
            cache_hits=5,
            cache_queries=10,
            ttft_key="time_to_first_token_seconds",
            ttft_buckets={
                "buckets": [
                    {"le": 0.01, "count": 5},
                    {"le": 0.05, "count": 10},
                    {"le": "+Inf", "count": 10},
                ],
                "count": 10,
            },
        )
        sampler.sample_once()

        # t=1040: another 10 requests in <=0.05s
        now[0] = 1040.0
        state["payload"] = _payload(
            start=600.0,
            requests_total=20,
            cache_hits=10,
            cache_queries=20,
            ttft_key="time_to_first_token_seconds",
            ttft_buckets={
                "buckets": [
                    {"le": 0.01, "count": 5},
                    {"le": 0.05, "count": 20},
                    {"le": "+Inf", "count": 20},
                ],
                "count": 20,
            },
        )
        sampler.sample_once()
        w = sampler.snapshot()["backends"]["S1"]["window_5m"]
        self.assertEqual(w["requests"], 20)
        self.assertAlmostEqual(w["cache_hit_rate"], 0.5, places=4)
        self.assertAlmostEqual(w["ttft_p50_ms"], 23.33, places=2)
        self.assertAlmostEqual(w["ttft_p90_ms"], 44.67, places=2)

        # Restart 2: cumulative counter drops WITHOUT start time changing -> resets 5m window
        now[0] = 1050.0
        state["payload"] = _payload(
            start=600.0,
            requests_total=2,
            cache_hits=1,
            cache_queries=2,
            ttft_key="time_to_first_token_seconds",
            ttft_buckets={
                "buckets": [
                    {"le": 0.01, "count": 1},
                    {"le": 0.05, "count": 2},
                    {"le": "+Inf", "count": 2},
                ],
                "count": 2,
            },
        )
        sampler.sample_once()
        w = sampler.snapshot()["backends"]["S1"]["window_5m"]
        self.assertEqual(w["requests"], 0)
        self.assertIsNone(w["ttft_p50_ms"])
        self.assertIsNone(w["cache_hit_rate"])

    def test_window_5m_prunes_samples_older_than_300s(self):
        now = [0.0]
        state = {"payload": _payload(requests_total=10, cache_hits=5, cache_queries=10)}
        b1 = _backend("S1")
        sampler = BackendSampler([b1], history=5, fetcher=lambda b: state["payload"], clock=lambda: now[0])

        sampler.sample_once()
        now[0] = 10.0
        state["payload"] = _payload(requests_total=20, cache_hits=15, cache_queries=20)
        sampler.sample_once()
        self.assertEqual(sampler.snapshot()["backends"]["S1"]["window_5m"]["requests"], 10)

        # Advance past 300s from t=0, keeping t=10 inside 300s (305 - 10 = 295 <= 300)
        now[0] = 305.0
        state["payload"] = _payload(requests_total=25, cache_hits=20, cache_queries=25)
        sampler.sample_once()
        self.assertEqual(sampler.snapshot()["backends"]["S1"]["window_5m"]["requests"], 5)

        # Series is bounded by history=5
        for i in range(6):
            now[0] += 1.0
            sampler.sample_once()
        series = sampler.snapshot()["backends"]["S1"]["series"]
        for key in series:
            self.assertEqual(len(series[key]), 5)

    def test_node_metrics_contract_and_aging_on_failure(self):
        now = [500.0]
        state = {
            "payload": _payload(
                running=1,
                prefilling=0,
                gen_live=100,
                memory_mb=65536.0,
                gpu_pct=55.0,
            )
        }
        b1 = _backend("S1", "127.0.0.1", 11311, "studio1", 256)
        sampler = BackendSampler([b1], fetcher=lambda b: state["payload"], clock=lambda: now[0])

        self.assertIsNone(sampler.node_metrics("unknown-box"))
        self.assertIsNone(sampler.node_metrics(""))

        # Before first sample
        nm0 = sampler.node_metrics("studio1")
        self.assertEqual(
            set(nm0.keys()),
            {
                "fetched_at",
                "ok",
                "gpu_pct",
                "mem_gb",
                "mem_total_gb",
                "decode_tps",
                "prefill_tps",
                "decode_last",
                "prefill_last",
                "decode_last_age",
                "prefill_last_age",
                "busy",
            },
        )
        self.assertFalse(nm0["ok"])
        self.assertIsNone(nm0["fetched_at"])
        self.assertEqual(nm0["mem_total_gb"], 256)
        self.assertFalse(nm0["busy"])

        # Successful sample
        now[0] = 501.0
        sampler.sample_once()
        nm1 = sampler.node_metrics("studio1")
        self.assertTrue(nm1["ok"])
        self.assertEqual(nm1["fetched_at"], 501.0)
        self.assertAlmostEqual(nm1["mem_gb"], 64.0)
        self.assertEqual(nm1["mem_total_gb"], 256)
        self.assertEqual(nm1["gpu_pct"], 55.0)
        self.assertTrue(nm1["busy"])

        # Failed sample keeps fetched_at at 501.0 so DisplayService ages it STALE
        now[0] = 520.0
        state["payload"] = None
        sampler.sample_once()
        nm2 = sampler.node_metrics("studio1")
        self.assertFalse(nm2["ok"])
        self.assertEqual(nm2["fetched_at"], 501.0)
        self.assertIsNone(nm2["gpu_pct"])
        self.assertIsNone(nm2["mem_gb"])
        self.assertFalse(nm2["busy"])

    def test_slow_backend_does_not_block_snapshot_or_fast_backend(self):
        release_slow = threading.Event()
        slow_entered = threading.Event()
        b_fast = _backend("fast", "127.0.0.1", 11311, "studio1", 256)
        b_slow = _backend("slow", "127.0.0.1", 11312, "studio2", 256)

        def fetcher(b):
            if b.name == "slow":
                slow_entered.set()
                release_slow.wait(timeout=2.0)
                return _payload(running=0)
            return _payload(running=1, memory_mb=32768.0, gpu_pct=20.0)

        sampler = BackendSampler([b_fast, b_slow], interval_s=0.1, fetcher=fetcher)
        try:
            t0 = time.monotonic()
            sampler.sample_once()
            elapsed = time.monotonic() - t0
            self.assertLess(elapsed, 0.5)

            # snapshot() must also return immediately even while slow backend is stuck
            t1 = time.monotonic()
            snap = sampler.snapshot()
            self.assertLess(time.monotonic() - t1, 0.05)

            self.assertTrue(snap["backends"]["fast"]["ok"])
            self.assertEqual(snap["backends"]["fast"]["latest"]["memory_gb"], 32.0)
            self.assertFalse(snap["backends"]["slow"]["ok"])
        finally:
            release_slow.set()

    def test_background_polling_and_http_fetch_metrics(self):
        # 1. Verify fetch_metrics sends Bearer auth, parses status/body, and handles OSError
        b = _backend("S1", "127.0.0.1", 11311, "studio1", 128)
        body_200 = json.dumps(
            _payload(running=1, gen_live=10, memory_mb=16384.0, gpu_pct=33.0)
        ).encode()

        mock_resp = mock.MagicMock()
        mock_resp.status = 200
        mock_resp.read.return_value = body_200
        mock_resp.getheader.return_value = "application/json"

        mock_conn = mock.MagicMock()
        mock_conn.getresponse.return_value = mock_resp

        with mock.patch("http.client.HTTPConnection", return_value=mock_conn) as conn_cls:
            status, data, ctype = fetch_metrics(b, api_key="secret-token", timeout=0.5)
            self.assertEqual(status, 200)
            self.assertEqual(data, body_200)
            self.assertEqual(ctype, "application/json")
            conn_cls.assert_called_once_with("127.0.0.1", 11311, timeout=0.5)
            mock_conn.request.assert_called_once_with(
                "GET",
                "/metrics.json",
                headers={"Connection": "close", "Authorization": "Bearer secret-token"},
            )
            mock_conn.close.assert_called_once()

        # OSError returns 502 tuple cleanly
        mock_conn_err = mock.MagicMock()
        mock_conn_err.request.side_effect = OSError("connection refused")
        with mock.patch("http.client.HTTPConnection", return_value=mock_conn_err):
            status, data, _ = fetch_metrics(b, timeout=0.5)
            self.assertEqual(status, 502)
            self.assertEqual(data, b"")
            mock_conn_err.close.assert_called_once()

        # 2. Verify background daemon thread lifecycle & error recovery with 3-arg fetcher
        status_code = [200]
        live = [0]

        def fake_http_fetcher(backend, api_key, timeout):
            live[0] += 10
            if status_code[0] != 200:
                return status_code[0], b"", "application/json"
            payload = _payload(running=1, gen_live=live[0], memory_mb=16384.0, gpu_pct=33.0)
            return 200, json.dumps(payload).encode(), "application/json"

        sampler = BackendSampler(
            [b], api_key="secret-token", interval_s=0.05, history=20, fetcher=fake_http_fetcher
        )
        sampler.start()
        try:
            self.assertTrue(sampler._thread.daemon)
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                snap = sampler.snapshot()
                if snap["backends"]["S1"]["ok"] and len(snap["backends"]["S1"]["series"]["t"]) >= 2:
                    break
                time.sleep(0.02)
            snap = sampler.snapshot()
            self.assertTrue(snap["backends"]["S1"]["ok"])
            self.assertEqual(snap["backends"]["S1"]["latest"]["memory_gb"], 16.0)

            status_code[0] = 500
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                snap = sampler.snapshot()
                if not snap["backends"]["S1"]["ok"]:
                    break
                time.sleep(0.02)
            self.assertFalse(snap["backends"]["S1"]["ok"])
            self.assertIn("500", snap["backends"]["S1"]["note"])
        finally:
            sampler.stop()
        self.assertIsNone(sampler._thread)

    def test_ttft_ms_alias_and_memory_gb_gauge(self):
        now = [10.0]
        b1 = _backend("S1", "127.0.0.1", 11311, "studio1", 128)
        b2 = _backend("S2", "127.0.0.1", 11312, "studio2", 256)
        payloads = {
            "S1": {
                "gauges": {
                    "requests_running": 0,
                    "requests_prefilling": 0,
                    "memory_gb": 32.5,
                    "gpu_utilization_pct": 12.0,
                },
                "counters": {},
                "histograms": {
                    "ttft_ms": {
                        "buckets": [{"le": 20, "count": 5}, {"le": 100, "count": 10}],
                        "count": 10,
                    }
                },
            },
            "S2": None,
        }
        sampler = BackendSampler([b1, b2], fetcher=lambda b: payloads[b.name], clock=lambda: now[0])
        sampler.sample_once()

        now[0] = 20.0
        payloads["S1"]["histograms"]["ttft_ms"] = {
            "buckets": [{"le": 20, "count": 15}, {"le": 100, "count": 20}],
            "count": 20,
        }
        sampler.sample_once()

        snap = sampler.snapshot()
        self.assertTrue(snap["backends"]["S1"]["ok"])
        self.assertEqual(snap["backends"]["S1"]["latest"]["memory_gb"], 32.5)
        self.assertEqual(snap["backends"]["S1"]["window_5m"]["requests"], 10)
        self.assertAlmostEqual(snap["backends"]["S1"]["window_5m"]["ttft_p50_ms"], 10.0, places=2)
        self.assertFalse(snap["backends"]["S2"]["ok"])
        self.assertAlmostEqual(sampler.node_metrics("studio1")["mem_gb"], 32.5)
        self.assertIsNone(sampler.node_metrics("studio2")["mem_gb"])

    def test_session_and_backend_model_tracking(self):
        now = [100.0]
        b1 = _backend("S1", "127.0.0.1", 11311, "studio1", 256)
        payloads = [
            _payload(
                start=500.0,
                running=1,
                sessions=[
                    {
                        "model": "DeepSeek-V4.1-Flash-1017-Sushi-STQ-2.7bpw",
                        "phase": "decode",
                        "context_tokens": 4096,
                        "cached_tokens": 3000,
                        "generated_tokens": 128,
                    }
                ],
            ),
            _payload(start=500.0, running=0, sessions=[]),
            _payload(start=600.0, running=0, sessions=[]),
        ]
        idx = [0]
        sampler = BackendSampler([b1], fetcher=lambda _b: payloads[idx[0]], clock=lambda: now[0])

        sampler.sample_once()
        s1 = sampler.snapshot()["backends"]["S1"]
        self.assertEqual(s1["model"], "DeepSeek-V4.1-Flash-1017-Sushi-STQ-2.7bpw")
        self.assertEqual(s1["sessions"][0]["model"], "DeepSeek-V4.1-Flash-1017-Sushi-STQ-2.7bpw")

        # Idle poll preserves last known model on same process_start_time_seconds.
        idx[0] = 1
        now[0] = 101.0
        sampler.sample_once()
        s1 = sampler.snapshot()["backends"]["S1"]
        self.assertEqual(s1["model"], "DeepSeek-V4.1-Flash-1017-Sushi-STQ-2.7bpw")

        # Process restart clears cached model until observed again.
        idx[0] = 2
        now[0] = 102.0
        sampler.sample_once()
        s1 = sampler.snapshot()["backends"]["S1"]
        self.assertNotIn("model", s1)

    def test_session_optional_telemetry_pass_through(self):
        b1 = _backend("S1", "127.0.0.1", 11311, "studio1", 256)
        payload = _payload(
            start=500.0,
            running=1,
            sessions=[
                {
                    "id": 1675,
                    "router_id": "req-xyz",
                    "model": "DeepSeek-V4.1-Flash",
                    "phase": "decode",
                    "context_tokens": 215513,
                    "cached_tokens": 212167,
                    "generated_tokens": 2853,
                    "max_tokens": 256000,
                    "elapsed_s": 110.0,
                    "speed_tps": 32.54,
                    "memory_mib": 484.3,
                    "client": "claude-cli",
                },
                {
                    "phase": "prefill",
                    "context_tokens": 4000,
                    "cached_tokens": 0,
                    "generated_tokens": 0,
                },
            ],
        )
        payload["max_context"] = 1000000
        sampler = BackendSampler([b1], fetcher=lambda _b: payload, clock=lambda: 200.0)
        sampler.sample_once()
        s1 = sampler.snapshot()["backends"]["S1"]
        self.assertEqual(s1["max_context"], 1000000)
        sess0 = s1["sessions"][0]
        self.assertEqual(sess0["id"], "1675")
        self.assertEqual(sess0["router_id"], "req-xyz")
        self.assertEqual(sess0["max_tokens"], 256000)
        self.assertEqual(sess0["speed_tps"], 32.5)
        self.assertEqual(sess0["memory_bytes"], int(round(484.3 * 1024 * 1024)))
        sess1 = s1["sessions"][1]
        self.assertNotIn("memory_bytes", sess1)
        self.assertNotIn("speed_tps", sess1)


if __name__ == "__main__":
    unittest.main()
