import importlib.util
import os
import unittest

try:
    from mlx_router.sampler import WINDOW_S, Rates
    SAMPLER_IMPORT_ERROR = None
except ImportError as exc:
    WINDOW_S = None
    Rates = None
    SAMPLER_IMPORT_ERROR = exc


def _load_ref_agent():
    ref_path = "/tmp/mlx-router-refs/pixoticker/board/agent.py"
    if not os.path.exists(ref_path):
        return None
    spec = importlib.util.spec_from_file_location("_ref_pixoticker_agent", ref_path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _metrics(
    *,
    start=1000.0,
    gen_live=0,
    pre_live=0,
    running=0,
    prefilling=0,
    gen_total=0,
    pre_total=0,
    dec_s=0.0,
    pre_s=0.0,
):
    return {
        "gauges": {
            "process_start_time_seconds": start,
            "generation_tokens_live": gen_live,
            "prefill_tokens_live": pre_live,
            "requests_running": running,
            "requests_prefilling": prefilling,
        },
        "counters": {
            "generation_tokens_total": gen_total,
            "prefill_tokens_total": pre_total,
        },
        "histograms": {
            "decode_time_seconds": {"sum": dec_s},
            "prefill_time_seconds": {"sum": pre_s},
        },
    }


class TestRates(unittest.TestCase):
    def setUp(self):
        if SAMPLER_IMPORT_ERROR is not None:
            raise SAMPLER_IMPORT_ERROR

    def test_window_constant(self):
        self.assertEqual(WINDOW_S, 8.0)

    def test_nonzero_mid_stream_live_rates(self):
        r = Rates()
        # t=0: prefill begins, *_total counters are still 0
        out0 = r.update(_metrics(running=0, prefilling=1, pre_live=0, gen_live=0), 0.0)
        self.assertTrue(out0["serving"])
        self.assertEqual(out0["dec"], 0.0)
        self.assertEqual(out0["pre"], 0.0)

        # t=1: prefill live jumps by 1000 tokens while counters stay 0
        out1 = r.update(_metrics(running=0, prefilling=1, pre_live=1000, gen_live=0), 1.0)
        self.assertEqual(out1["pre"], 1000.0)
        self.assertEqual(out1["dec"], 0.0)

        # t=2: prefill finishes (prefilling=0) and decode begins; totals still 0
        out2 = r.update(_metrics(running=1, prefilling=0, pre_live=0, gen_live=30), 2.0)
        self.assertEqual(out2["pre"], 0.0)
        self.assertEqual(out2["dec"], 15.0)  # 30 tokens over 2.0s window

        # t=3: lumpy decode progresses, totals still 0
        out3 = r.update(_metrics(running=1, prefilling=0, pre_live=0, gen_live=90), 3.0)
        self.assertEqual(out3["dec"], 30.0)  # 90 tokens over 3.0s window
        self.assertIsNone(out3["dec_last"])

        # t=4: request completes, running=0, totals & histograms update
        out4 = r.update(
            _metrics(
                running=0,
                prefilling=0,
                pre_live=0,
                gen_live=90,
                gen_total=90,
                pre_total=1000,
                dec_s=2.0,
                pre_s=1.0,
            ),
            4.0,
        )
        self.assertEqual(out4["dec"], 0.0)
        self.assertEqual(out4["pre"], 0.0)
        self.assertEqual(out4["dec_last"], 45.0)
        self.assertEqual(out4["pre_last"], 1000.0)
        self.assertEqual(out4["dec_last_age"], 0.0)
        self.assertEqual(out4["pre_last_age"], 0.0)

    def test_restart_resets_window(self):
        r = Rates()
        r.update(_metrics(start=100.0, running=1, gen_live=50), 10.0)
        out = r.update(_metrics(start=100.0, running=1, gen_live=100), 11.0)
        self.assertEqual(out["dec"], 50.0)

        # Server restarts with new process_start_time_seconds and reset gen_live
        out_restart = r.update(_metrics(start=200.0, running=1, gen_live=10), 12.0)
        self.assertEqual(out_restart["dec"], 0.0)

        out_after = r.update(_metrics(start=200.0, running=1, gen_live=40), 13.0)
        self.assertEqual(out_after["dec"], 30.0)

    def test_exact_parity_with_reference_agent(self):
        sequence = [
            (0.0, _metrics(start=10.0, running=0, prefilling=0)),
            (1.0, _metrics(start=10.0, running=0, prefilling=1, pre_live=500)),
            (2.0, _metrics(start=10.0, running=0, prefilling=1, pre_live=1500)),
            # Second request starts prefilling so pre_live drops from 1500 to 300
            (3.0, _metrics(start=10.0, running=1, prefilling=1, pre_live=300, gen_live=20)),
            (4.0, _metrics(start=10.0, running=1, prefilling=0, pre_live=0, gen_live=60)),
            (10.5, _metrics(start=10.0, running=1, prefilling=0, pre_live=0, gen_live=260)),
            (12.0, _metrics(start=10.0, running=0, prefilling=0, gen_live=260, gen_total=260, pre_total=1800, dec_s=6.5, pre_s=2.0)),
            (14.0, None),
            (15.0, _metrics(start=11.0, running=1, prefilling=1, pre_live=200, gen_live=15)),
            (16.0, _metrics(start=11.0, running=1, prefilling=0, pre_live=0, gen_live=55)),
        ]

        dut_rates = Rates()
        outputs = [dut_rates.update(payload, t) for t, payload in sequence]

        # Always assert recorded golden outputs (matches pixoticker board/agent.py Rates verbatim)
        # t=1: pl=500 starts window; t=2: pl=1500 -> delta 1000 over 1.0s = 1000.0 tok/s
        self.assertEqual(outputs[0]["dec"], 0.0)
        self.assertEqual(outputs[2]["pre"], 1000.0)
        self.assertEqual(outputs[3]["pre"], 500.0)
        self.assertEqual(outputs[3]["dec"], 10.0)
        self.assertEqual(outputs[4]["pre"], 0.0)
        self.assertEqual(outputs[6]["dec_last"], 40.0)
        self.assertEqual(outputs[6]["pre_last"], 900.0)
        self.assertFalse(outputs[7]["serving"])
        self.assertEqual(outputs[7]["dec_last_age"], 2.0)
        self.assertEqual(outputs[9]["dec"], 40.0)

        ref_mod = _load_ref_agent()
        if ref_mod is not None:
            ref_rates = ref_mod.Rates()
            ref_outputs = [ref_rates.update(payload, t) for t, payload in sequence]
            self.assertEqual(outputs, ref_outputs)


if __name__ == "__main__":
    unittest.main()
