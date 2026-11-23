import json
import os
import stat
import tempfile
import threading
import unittest

from mlx_router.feed import REQUEST_ID_HEADER, RequestLog, USAGE_BODY_MAX, USAGE_TAIL, UsageTail


class TestRequestLog(unittest.TestCase):
    def test_write_creates_file_with_0600_and_counts_lines(self):
        with tempfile.TemporaryDirectory() as root:
            log_path = os.path.join(root, "sub", "requests.jsonl")
            rlog = RequestLog(log_path, max_mb=1)
            entry = {
                "ts_start": 100.0,
                "ts_end": 100.5,
                "ttfb_ms": 12.3,
                "dur_ms": 500.0,
                "status": 200,
                "error": False,
                "cut": False,
                "client_gone": False,
                "bytes_in": 42,
                "bytes_out": 128,
                "path": "/v1/chat/completions",
                "key": "0123456789abcdef",
                "group": "S1",
                "moved_from": None,
                "inflight": {"S1": 0},
                "fetch": "none",
                "fetch_ms": None,
                "prompt_tokens": 23,
                "cached_tokens": 11,
                "completion_tokens": 9,
            }
            rlog.write(entry)
            self.assertEqual(rlog.stats(), {"path": log_path, "lines": 1, "errors": 0})
            mode = stat.S_IMODE(os.stat(log_path).st_mode)
            self.assertEqual(mode, 0o600)
            with open(log_path, "r", encoding="utf-8") as f:
                lines = [json.loads(line) for line in f if line.strip()]
            self.assertEqual(len(lines), 1)
            self.assertEqual(lines[0]["group"], "S1")
            self.assertEqual(lines[0]["prompt_tokens"], 23)

    def test_concurrent_writes_parse_independently(self):
        with tempfile.TemporaryDirectory() as root:
            log_path = os.path.join(root, "concurrent.jsonl")
            rlog = RequestLog(log_path, max_mb=10)

            def worker(idx):
                for j in range(10):
                    rlog.write({"idx": idx, "j": j, "pad": "x" * 100})

            threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

            self.assertEqual(rlog.stats()["lines"], 80)
            self.assertEqual(rlog.stats()["errors"], 0)
            with open(log_path, "r", encoding="utf-8") as f:
                parsed = [json.loads(line) for line in f]
            self.assertEqual(len(parsed), 80)

    def test_write_error_is_counted(self):
        with tempfile.TemporaryDirectory() as root:
            blocker = os.path.join(root, "is-a-file")
            with open(blocker, "w", encoding="utf-8") as f:
                f.write("block")
            bad_path = os.path.join(blocker, "requests.jsonl")
            rlog = RequestLog(bad_path, max_mb=1)
            rlog.write({"status": 200})
            self.assertEqual(rlog.stats(), {"path": bad_path, "lines": 0, "errors": 1})

    def test_size_cap_rotates_one_generation(self):
        with tempfile.TemporaryDirectory() as root:
            rotate_path = os.path.join(root, "rotate.jsonl")
            rlog = RequestLog(rotate_path, max_mb=0.001)  # ~1024 bytes
            for i in range(25):
                rlog.write({"i": i, "payload": "x" * 100})
            self.assertTrue(os.path.exists(rotate_path + ".1"))
            self.assertTrue(os.path.exists(rotate_path))
            self.assertGreater(os.path.getsize(rotate_path), 0)
            self.assertEqual(rlog.stats()["lines"], 25)
            self.assertEqual(rlog.stats()["errors"], 0)


class TestUsageTail(unittest.TestCase):
    def test_non_stream_usage(self):
        tail = UsageTail(is_stream=False)
        body = json.dumps({
            "group": "A",
            "usage": {"prompt_tokens": 23, "completion_tokens": 9, "prompt_tokens_details": {"cached_tokens": 11}},
        }).encode()
        tail.feed(body[:15])
        tail.feed(body[15:])
        self.assertEqual(
            tail.usage(),
            {"prompt_tokens": 23, "completion_tokens": 9, "prompt_tokens_details": {"cached_tokens": 11}},
        )
        self.assertFalse(tail.refused())

    def test_non_stream_absent_usage(self):
        tail = UsageTail(is_stream=False)
        tail.feed(b'{"group":"A","ok":true}')
        self.assertIsNone(tail.usage())
        self.assertFalse(tail.refused())

    def test_non_stream_exceeding_body_max_drops_buffer(self):
        tail = UsageTail(is_stream=False)
        tail.feed(b"x" * (USAGE_BODY_MAX + 1))
        self.assertIsNone(tail.usage())
        self.assertFalse(tail.refused())

    def test_sse_stream_tail_usage_and_keep_only_tail(self):
        tail = UsageTail(is_stream=True)
        # Feed > USAGE_TAIL bytes before final usage event
        filler = b'data: {"choices":[{"delta":{"content":"' + (b"a" * 200) + b'"}}]}\n\n'
        for _ in range((USAGE_TAIL // len(filler)) + 10):
            tail.feed(filler)
        last = b'data: {"choices":[],"usage":{"prompt_tokens":31,"completion_tokens":7,"prompt_tokens_details":{"cached_tokens":12}}}\n\n'
        tail.feed(last)
        tail.feed(b"data: [DONE]\n\n")
        self.assertLessEqual(len(tail.data), USAGE_TAIL)
        self.assertEqual(
            tail.usage(),
            {"prompt_tokens": 31, "completion_tokens": 7, "prompt_tokens_details": {"cached_tokens": 12}},
        )
        self.assertFalse(tail.refused())

    def test_memory_refusal_plain_and_stream(self):
        t1 = UsageTail(is_stream=False)
        t1.feed(json.dumps({"error": {"reason": "memory_refused", "message": "oom"}}).encode())
        self.assertTrue(t1.refused())

        t2 = UsageTail(is_stream=False)
        t2.feed(json.dumps({"error": "model does not fit in GPU memory"}).encode())
        self.assertTrue(t2.refused())

        t3 = UsageTail(is_stream=True)
        t3.feed(b'data: {"error":{"reason":"no_memory"}}\n\n')
        self.assertTrue(t3.refused())

        t4 = UsageTail(is_stream=False)
        t4.feed(json.dumps({"choices": [{"message": {"content": "does not fit in GPU memory"}}]}).encode())
        self.assertFalse(t4.refused())

    def test_request_id_header_name(self):
        self.assertEqual(REQUEST_ID_HEADER, "X-DS41-Request-Id")


if __name__ == "__main__":
    unittest.main()
