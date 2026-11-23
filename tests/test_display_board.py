"""Tests for Board state machine, Peaks learning/decay, Dimmer, and dim_image."""
from __future__ import annotations

import datetime
import unittest

from mlx_router.display import layouts


class FakeClock:
    def __init__(self, now=1_700_000_000.0):
        self.now = float(now)

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


class TestBoardStateMachine(unittest.TestCase):
    def test_ttl_absent_live_idle_stale_and_last_age(self):
        from mlx_router.display.board import Board, LAST_S, TTL_S

        clk = FakeClock(1000.0)
        board = Board(["studio1", "studio2"], clock=clk)
        views = board.nodes()
        self.assertEqual([v.state for v in views], [layouts.ABSENT, layouts.ABSENT])

        err = board.ingest({
            "node": "studio1", "gpu": 75, "mem_gb": 128, "mem_total_gb": 256,
            "dec": 40.0, "pre": 0.0, "running": 1,
            "dec_last": 35.0, "pre_last": 800.0, "dec_last_age": 2.0, "pre_last_age": 5.0,
            "temp": 60, "watts": 200, "cpu": 25,
        })
        self.assertIsNone(err)
        err2 = board.ingest({
            "node": "studio2", "gpu": 5, "mem_gb": 64, "mem_total_gb": 256,
            "dec": 0.0, "pre": 0.0, "running": 0,
            "dec_last": 50.0, "pre_last": 1000.0, "dec_last_age": 10.0, "pre_last_age": 28.0,
        })
        self.assertIsNone(err2)

        v1, v2 = board.nodes()
        self.assertEqual(v1.state, layouts.LIVE)
        self.assertEqual(v1.mem, 50.0)
        self.assertEqual(v2.state, layouts.IDLE)
        self.assertEqual(v2.dec_last, 50.0)
        self.assertEqual(v2.pre_last, 1000.0)

        # Advance 5s -> pre_last_age (28 + 5 = 33 > LAST_S=30) expires, dec_last (10 + 5 = 15) stays
        clk.advance(5.0)
        v1, v2 = board.nodes()
        self.assertEqual(v2.state, layouts.IDLE)
        self.assertEqual(v2.dec_last, 50.0)
        self.assertIsNone(v2.pre_last)

        # Advance past TTL_S (5 + 6 = 11 > 10) -> both become STALE
        clk.advance(6.0)
        v1, v2 = board.nodes()
        self.assertEqual(v1.state, layouts.STALE)
        self.assertEqual(v1.age, TTL_S + 1)
        self.assertEqual(v2.state, layouts.STALE)

    def test_rotation_and_pin(self):
        from mlx_router.display.board import Board, ROTATE_S

        clk = FakeClock(0.0)
        board = Board(["studio1"], clock=clk)
        self.assertEqual(board.layout(), "rows")
        clk.advance(ROTATE_S)
        self.assertEqual(board.layout(), "cols")
        clk.advance(ROTATE_S)
        self.assertEqual(board.layout(), "quad")
        clk.advance(ROTATE_S)
        self.assertEqual(board.layout(), "spark")
        clk.advance(ROTATE_S)
        self.assertEqual(board.layout(), "focus")
        clk.advance(ROTATE_S)
        self.assertEqual(board.layout(), "rows")

        self.assertFalse(board.pin("bogus"))
        self.assertTrue(board.pin("spark"))
        self.assertEqual(board.layout(), "spark")
        clk.advance(ROTATE_S * 3)
        self.assertEqual(board.layout(), "spark")
        self.assertTrue(board.pin("auto"))

    def test_tp_worker_mirroring(self):
        from mlx_router.display.board import Board

        clk = FakeClock(1000.0)
        board = Board(["studio1", "studio2", "studio3"], clock=clk)
        board.ingest({"node": "studio1", "gpu": 80, "dec": 52.0, "pre": 400.0, "running": 1})
        board.ingest({"node": "studio2", "gpu": 78, "worker": True, "follows": "studio1"})
        board.ingest({"node": "studio3", "gpu": 79, "worker": True})  # follows busiest server

        v1, v2, v3 = board.nodes()
        self.assertIsNone(v1.tp)
        self.assertEqual(v2.tp, "studio1")
        self.assertEqual(v2.dec, 52.0)
        self.assertEqual(v2.state, layouts.LIVE)
        self.assertEqual(v3.tp, "studio1")
        self.assertEqual(v3.dec, 52.0)


class TestPeaks(unittest.TestCase):
    def test_hold_learn_n_decay_and_serialization(self):
        from mlx_router.display.board import HALF_LIFE_S, HOLD, LEARN_N, Peaks

        clk = FakeClock(1000.0)
        p = Peaks(clock=clk)

        # A single spike held < HOLD ticks does not set a peak
        p.observe("studio1/1", "dec", 500.0, tick=1)
        p.observe("studio1/1", "dec", 500.0, tick=2)
        self.assertIsNone(p.get("studio1/1", "dec", None))

        # Interrupted run at tick 4 resets the run
        p.observe("studio1/1", "dec", 100.0, tick=4)
        self.assertIsNone(p.get("studio1/1", "dec", None))

        # Feed HOLD + LEARN_N - 1 consecutive ticks so LEARN_N samples are recorded
        tick = 10
        for _ in range(HOLD + LEARN_N - 1):
            p.observe("studio1/1", "dec", 120.0, tick=tick)
            tick += 1
        val = p.get("studio1/1", "dec", None)
        self.assertAlmostEqual(val, 120.0, places=3)

        # Decay after 1 half-life
        clk.advance(HALF_LIFE_S)
        self.assertAlmostEqual(p.get("studio1/1", "dec", None), 60.0, places=2)

        # Round-trip dump/load
        dumped = p.dump_peaks()
        p2 = Peaks(clock=clk)
        p2.load_peaks(dumped)
        self.assertAlmostEqual(p2.get("studio1/1", "dec", None), 60.0, places=2)

        # Malformed entries ignored safely
        p3 = Peaks(clock=clk)
        p3.load_peaks({"bad": [1, 2, 3], "a|b": "not-a-list", "c|d": [-5, 1000, 60]})
        self.assertEqual(p3.peak, {})


class TestDimmer(unittest.TestCase):
    def test_dimmer_validation_and_midnight_window(self):
        from mlx_router.display.board import Dimmer

        with self.assertRaises(ValueError):
            Dimmer("bad-spec", "UTC")
        with self.assertRaises(ValueError):
            Dimmer("25:00-07:00@0.5", "UTC")
        with self.assertRaises(ValueError):
            Dimmer("20:00-20:00@0.5", "UTC")
        with self.assertRaises(ValueError):
            Dimmer("20:00-07:00@0.0", "UTC")
        with self.assertRaises(ValueError):
            Dimmer("20:00-07:00@1.5", "UTC")
        with self.assertRaises(ValueError):
            Dimmer("20:00-07:00@0.5:300", "UTC")
        with self.assertRaises(ValueError):
            Dimmer("20:00-07:00@0.5", "Mars/Olympus")

        d = Dimmer("20:00-07:30@0.25:40", "UTC")
        t_22 = datetime.datetime(2026, 1, 1, 22, 0, tzinfo=datetime.timezone.utc).timestamp()
        t_03 = datetime.datetime(2026, 1, 2, 3, 15, tzinfo=datetime.timezone.utc).timestamp()
        t_0730 = datetime.datetime(2026, 1, 2, 7, 30, tzinfo=datetime.timezone.utc).timestamp()
        t_12 = datetime.datetime(2026, 1, 2, 12, 0, tzinfo=datetime.timezone.utc).timestamp()

        self.assertEqual(d.factor(t_22), 0.25)
        self.assertEqual(d.factor(t_03), 0.25)
        self.assertEqual(d.factor(t_0730), 1.0)
        self.assertEqual(d.factor(t_12), 1.0)

    def test_dim_image_raw_rgb(self):
        from mlx_router.display.board import CONTENT_MIN, NIGHT_FLOOR, dim_image

        # Construct 4-pixel-pattern repeated or simple 128x64 RGB buffer
        px_black = bytes((0, 0, 0))
        px_rule = bytes((30, 30, 30))       # < CONTENT_MIN (50)
        px_dim_fg = bytes((95, 95, 95))     # >= CONTENT_MIN
        px_bright = bytes((235, 235, 235))  # >= CONTENT_MIN
        buf = bytearray(128 * 64 * 3)
        buf[0:3] = px_black
        buf[3:6] = px_rule
        buf[6:9] = px_dim_fg
        buf[9:12] = px_bright

        self.assertEqual(dim_image(bytes(buf), 1.0), bytes(buf))

        out = dim_image(bytes(buf), 0.25, NIGHT_FLOOR)
        self.assertEqual(len(out), len(buf))
        self.assertEqual(tuple(out[0:3]), (0, 0, 0))
        # Structure pixel (30,30,30) fades freely below floor -> round(30*0.25) = 8
        self.assertEqual(tuple(out[3:6]), (8, 8, 8))
        # Content pixels >= CONTENT_MIN stay >= NIGHT_FLOOR and brighter remains brighter
        self.assertGreaterEqual(out[6], NIGHT_FLOOR)
        self.assertGreater(out[9], out[6])
        self.assertLessEqual(out[9], 235)


if __name__ == "__main__":
    unittest.main()
