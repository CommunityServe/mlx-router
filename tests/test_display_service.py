"""Tests for DisplayService (§6 contract)."""
from __future__ import annotations

import http.server
import json
import os
import tempfile
import threading
import time
import unittest


class FakeClock:
    def __init__(self, now=1_700_000_000.0):
        self.now = float(now)

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


class FakeSampler:
    def __init__(self):
        self.data = {}

    def node_metrics(self, box):
        return self.data.get(box)


class _RelayHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def do_POST(self):
        n = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(n) if n > 0 else b""
        self.server.frames.append({
            "path": self.path,
            "headers": {k.lower(): v for k, v in self.headers.items()},
            "body": body,
        })
        self.send_response(200)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"ok")


class _StubRelay:
    def __init__(self):
        self.srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _RelayHandler)
        self.srv.frames = []
        self.thread = threading.Thread(target=self.srv.serve_forever, daemon=True)

    @property
    def url(self):
        h, p = self.srv.server_address
        return f"http://{h}:{p}"

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *args):
        self.srv.shutdown()
        self.srv.server_close()
        self.thread.join(timeout=2)


def _cfg(**overrides):
    base = {
        "enabled": True,
        "nodes": ["studio1", "studio2"],
        "layout": "auto",
        "rotate_s": 15,
        "ttl_s": 10,
        "ingest_key_file": None,
        "state_file": None,
        "dim": None,
        "tz": "UTC",
        "mirror": {"enabled": False, "url": None, "key_file": None},
    }
    base.update(overrides)
    return base


class TestDisplayService(unittest.TestCase):
    def test_layouts_and_frame_cache_and_errors(self):
        from mlx_router.display.service import DisplayService

        clk = FakeClock(1000.0)
        svc = DisplayService(_cfg(), sampler=None, clock=clk)
        self.assertEqual(svc.layouts(), ["rows", "cols", "quad", "spark", "focus"])

        rgb1 = svc.frame_rgb()
        rgb2 = svc.frame_rgb("rows")
        self.assertEqual(len(rgb1), 24576)
        self.assertEqual(rgb1, rgb2)
        self.assertIs(rgb1, rgb2)  # cached within the same tick

        png1 = svc.frame_png()
        png2 = svc.frame_png("rows")
        self.assertTrue(png1.startswith(b"\x89PNG\r\n\x1a\n"))
        self.assertIs(png1, png2)

        with self.assertRaises(ValueError):
            svc.frame_rgb("unknown")
        with self.assertRaises(ValueError):
            svc.frame_png("unknown")

        svc.tick()
        rgb3 = svc.frame_rgb("rows")
        self.assertEqual(len(rgb3), 24576)

    def test_select_and_set_mirror_validation_and_persistence(self):
        from mlx_router.display.service import DisplayService

        with tempfile.TemporaryDirectory() as td:
            state_path = os.path.join(td, "state.json")
            clk = FakeClock(1000.0)
            svc = DisplayService(_cfg(state_file=state_path), sampler=None, clock=clk)

            with self.assertRaises(ValueError):
                svc.select("invalid")
            with self.assertRaises(ValueError):
                svc.set_mirror("yes")  # must be bool

            res = svc.select("quad")
            self.assertEqual(res["layout"], "quad")
            svc.set_mirror(True)

            # Drive >= 60 ticks of live data to learn a peak and verify it persists on stop()
            for i in range(65):
                svc.ingest({"node": "studio1", "gpu": 80, "dec": 140.0, "pre": 1200.0, "running": 1})
                svc.tick()
                clk.advance(1.0)
            svc.stop()

            with open(state_path) as f:
                saved = json.load(f)
            self.assertEqual(saved["layout"], "quad")
            self.assertTrue(saved["mirror_enabled"])
            self.assertIn("studio1/1|dec", saved["peaks"])

            # Reload into a brand-new DisplayService
            svc2 = DisplayService(_cfg(state_file=state_path), sampler=None, clock=clk)
            st2 = svc2.state(private=False)
            self.assertEqual(st2["layout"], "quad")
            self.assertEqual(st2["current"], "quad")
            self.assertTrue(st2["mirror"]["enabled"])

    def test_state_privacy_and_ingest_key(self):
        from mlx_router.display.service import DisplayService

        with tempfile.TemporaryDirectory() as td:
            ikey = os.path.join(td, "ingest.key")
            with open(ikey, "w") as f:
                f.write("  ingest-secret-token  \n")
            svc = DisplayService(
                _cfg(
                    ingest_key_file=ikey,
                    mirror={"enabled": False, "url": "http://10.0.0.99:18100", "key_file": None},
                ),
                sampler=None,
            )
            self.assertEqual(svc.ingest_key(), "ingest-secret-token")

            pub = svc.state(private=False)
            self.assertNotIn("url", pub["mirror"])
            self.assertNotIn("last_error", pub["mirror"])
            self.assertEqual(
                set(pub.keys()),
                {"layouts", "layout", "current", "rotate_s", "tick_s", "dim_factor", "nodes", "mirror"},
            )

            priv = svc.state(private=True)
            self.assertEqual(priv["mirror"]["url"], "http://10.0.0.99:18100")
            self.assertIn("last_error", priv["mirror"])

            svc_none = DisplayService(_cfg(ingest_key_file=None), sampler=None)
            self.assertIsNone(svc_none.ingest_key())

    def test_agent_vs_sampler_precedence_and_ttl_aging(self):
        from mlx_router.display.service import DisplayService

        clk = FakeClock(1000.0)
        sampler = FakeSampler()
        sampler.data["studio1"] = {
            "fetched_at": 1000.0,
            "ok": True,
            "gpu_pct": 55.0,
            "mem_gb": 128.0,
            "mem_total_gb": 256.0,
            "decode_tps": 30.0,
            "prefill_tps": 500.0,
            "decode_last": 28.0,
            "prefill_last": 450.0,
            "decode_last_age": 1.0,
            "prefill_last_age": 1.0,
            "busy": True,
        }
        # studio2 is agent-only (sampler returns None)
        svc = DisplayService(_cfg(), sampler=sampler, clock=clk)
        svc.tick()
        st = svc.state(private=False)
        n1, n2 = st["nodes"]
        self.assertEqual(n1["source"], "sampler")
        self.assertEqual(n1["state"], "live")
        self.assertEqual(n1["seen_at"], 1000.0)
        self.assertEqual(n1["rates_seen_at"], 1000.0)
        self.assertEqual(n1["gpu"], 55.0)
        self.assertEqual(n1["mem"], 50.0)
        self.assertEqual(n1["dec"], 30.0)
        self.assertIsNone(n1["temp"])
        self.assertEqual(n2["source"], "none")
        self.assertEqual(n2["state"], "absent")
        self.assertIsNone(n2["seen_at"])
        self.assertIsNone(n2["rates_seen_at"])

        # Fresh agent report wins WHOLE over sampler for studio1
        svc.ingest({
            "node": "studio1", "gpu": 92.0, "mem_gb": 192.0, "mem_total_gb": 256.0,
            "dec": 88.0, "pre": 0.0, "running": 1, "temp": 72.0, "watts": 300.0, "cpu": 40.0,
        })
        svc.ingest({"node": "studio2", "gpu": 40.0, "worker": True, "follows": "studio1"})
        svc.tick()
        st = svc.state(private=False)
        n1, n2 = st["nodes"]
        self.assertEqual(n1["source"], "agent")
        self.assertEqual(n1["seen_at"], 1000.0)
        self.assertEqual(n1["rates_seen_at"], 1000.0)
        self.assertEqual(n1["gpu"], 92.0)
        self.assertEqual(n1["temp"], 72.0)
        self.assertEqual(n1["dec"], 88.0)
        self.assertEqual(n2["source"], "agent")
        self.assertEqual(n2["seen_at"], 1000.0)
        self.assertEqual(n2["rates_seen_at"], 1000.0)
        self.assertEqual(n2["tp"], "studio1")
        self.assertEqual(n2["dec"], 88.0)

        # Leader updates at 1002 while follower stays at 1000 -> follower's own seen_at stays 1000,
        # while mirrored rates_seen_at advances to the leader's 1002 timestamp.
        clk.advance(2.0)
        svc.ingest({
            "node": "studio1", "gpu": 95.0, "mem_gb": 192.0, "mem_total_gb": 256.0,
            "dec": 99.0, "pre": 0.0, "running": 1, "temp": 73.0, "watts": 310.0, "cpu": 42.0,
        })
        svc.tick()
        st = svc.state(private=False)
        n1, n2 = st["nodes"]
        self.assertEqual(n1["seen_at"], 1002.0)
        self.assertEqual(n1["rates_seen_at"], 1002.0)
        self.assertEqual(n2["dec"], 99.0)
        self.assertEqual(n2["seen_at"], 1000.0)
        self.assertEqual(n2["rates_seen_at"], 1002.0)

        # Follower updates at 1004 while leader stays at 1002 -> follower's own seen_at advances to 1004,
        # while mirrored rates_seen_at stays at the leader's 1002 timestamp.
        clk.advance(2.0)
        svc.ingest({"node": "studio2", "gpu": 52.0, "worker": True, "follows": "studio1"})
        svc.tick()
        st = svc.state(private=False)
        n1, n2 = st["nodes"]
        self.assertEqual(n2["gpu"], 52.0)
        self.assertEqual(n2["dec"], 99.0)
        self.assertEqual(n2["seen_at"], 1004.0)
        self.assertEqual(n2["rates_seen_at"], 1002.0)

        # Agent goes silent, sampler keeps succeeding -> after ttl_s=10, studio1 falls back to fresh sampler!
        clk.advance(11.0)
        sampler.data["studio1"]["fetched_at"] = clk()
        svc.tick()
        st = svc.state(private=False)
        n1, n2 = st["nodes"]
        self.assertEqual(n1["source"], "sampler")
        self.assertEqual(n1["seen_at"], 1015.0)
        self.assertEqual(n1["rates_seen_at"], 1015.0)
        self.assertEqual(n1["gpu"], 55.0)
        self.assertIsNone(n1["temp"])
        self.assertEqual(n2["state"], "stale")

        # Sampler starts failing -> ages like a silent agent until ttl_s, then STALE
        sampler.data["studio1"]["ok"] = False
        clk.advance(5.0)
        svc.tick()
        n1 = svc.state(private=False)["nodes"][0]
        self.assertEqual(n1["source"], "sampler")
        self.assertEqual(n1["state"], "live")
        self.assertEqual(n1["age"], 5)

        clk.advance(6.0)
        svc.tick()
        n1 = svc.state(private=False)["nodes"][0]
        self.assertEqual(n1["state"], "stale")
        self.assertEqual(n1["age"], 11)

    def test_dim_only_on_mirrored_frames_and_only_on_change(self):
        from mlx_router.display.service import DisplayService

        # Always inside dim window: 00:00-23:59@0.25
        clk = FakeClock(1000.0)
        with _StubRelay() as relay:
            svc = DisplayService(
                _cfg(
                    layout="rows",
                    dim="00:00-23:59@0.25:40",
                    tz="UTC",
                    mirror={"enabled": True, "url": relay.url, "key_file": None},
                ),
                sampler=None,
                clock=clk,
            )
            svc.ingest({"node": "studio1", "gpu": 80, "dec": 50.0, "pre": 100.0, "running": 1})
            svc.tick()

            undimmed = svc.frame_rgb("rows")
            self.assertEqual(len(relay.srv.frames), 1)
            mirrored = relay.srv.frames[0]["body"]
            self.assertEqual(len(mirrored), 24576)
            self.assertNotEqual(mirrored, undimmed)
            self.assertEqual(svc.state(private=False)["dim_factor"], 0.25)

            # Next tick with identical data -> frame unchanged -> NOT posted again
            clk.advance(1.0)
            svc.tick()
            self.assertEqual(len(relay.srv.frames), 1)

    def test_ingest_validation_and_background_thread(self):
        from mlx_router.display.service import DisplayService

        svc = DisplayService(_cfg(), sampler=None)
        for bad in (
            None,
            [],
            {},
            {"node": 123},
            {"node": "unknown-box"},
            {"node": "studio1", "gpu": "bad"},
            {"node": "studio1", "gpu": True},
            {"node": "studio1", "dec": "fast"},
            {"node": "studio1", "worker": "yes"},
            {"node": "studio1", "follows": 42},
        ):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    svc.ingest(bad)

        svc.start()
        time.sleep(0.05)
        svc.stop()


if __name__ == "__main__":
    unittest.main()
