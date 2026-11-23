import json
import os
import tempfile
import threading
import time
import unittest

from mlx_router.feed import (
    FEED_DEFAULT_LIMIT,
    FEED_MAX,
    FEED_SEED_BYTES,
    PROMPT_TAIL_CHARS,
    REQUEST_ID_HEADER,
    RequestFeed,
    TailText,
    UsageTail,
    extract_usage,
    parse_request,
    prompt_tail,
)


class TestFeedConstants(unittest.TestCase):
    def test_constants(self):
        self.assertEqual(FEED_MAX, 1000)
        self.assertEqual(FEED_DEFAULT_LIMIT, 200)
        self.assertEqual(FEED_SEED_BYTES, 1 << 20)
        self.assertEqual(PROMPT_TAIL_CHARS, 500)
        self.assertEqual(REQUEST_ID_HEADER, "X-DS41-Request-Id")


class TestRequestFeedCases(unittest.TestCase):
    def test_case_01_post_row_with_usage_and_request_id(self):
        # Case 1: a routed POST is a row with its group, status, tokens, and request id
        now = 1000.0
        feed = RequestFeed(clock=lambda: now)
        body = json.dumps({"messages": [{"role": "user", "content": "feed-one"}]}).encode()
        key, messages, req = parse_request(body)
        self.assertIsNotNone(key)
        self.assertEqual(len(messages), 1)
        self.assertIsInstance(req, dict)

        rid = "0123456789abcdef"
        feed.begin(rid, {
            "id": rid,
            "ts_start": now,
            "method": "POST",
            "path": "/v1/chat/completions",
            "group": None,
            "key": key[:16],
            "client": "127.0.0.1",
            "ua": "omp/1.2 test",
        })
        feed.update(rid, group="A", prompt_tail=prompt_tail(req))

        tail = UsageTail(is_stream=False)
        tail.feed(json.dumps({
            "group": "A",
            "usage": {"prompt_tokens": 23, "completion_tokens": 9, "prompt_tokens_details": {"cached_tokens": 11}},
        }).encode())
        usage = tail.usage()
        self.assertIsNotNone(usage)

        feed.finish(rid, {
            "id": rid,
            "ts_start": now,
            "ts_end": now + 0.1,
            "method": "POST",
            "path": "/v1/chat/completions",
            "group": "A",
            "status": 200,
            "key": key[:16],
            "client": "127.0.0.1",
            "ua": "omp/1.2 test",
            "prompt_tokens": usage["prompt_tokens"],
            "cached_tokens": usage["prompt_tokens_details"]["cached_tokens"],
            "completion_tokens": usage["completion_tokens"],
            "prompt_tail": prompt_tail(req),
        })
        snap = feed.snapshot(FEED_DEFAULT_LIMIT)
        self.assertEqual(snap["inflight"], [])
        self.assertEqual(len(snap["recent"]), 1)
        row = snap["recent"][0]
        self.assertEqual(row["group"], "A")
        self.assertEqual(row["status"], 200)
        self.assertEqual(row["method"], "POST")
        self.assertEqual(row["prompt_tokens"], 23)
        self.assertEqual(row["cached_tokens"], 11)
        self.assertEqual(row["completion_tokens"], 9)
        self.assertTrue(row["ua"].startswith("omp/1.2"))
        self.assertEqual(row["client"], "127.0.0.1")
        self.assertEqual(len(row["id"]), 16)
        self.assertNotIn("content", json.dumps(row))

    def test_case_02_get_row_in_feed(self):
        # Case 2: a forwarded GET is a row in the feed too
        feed = RequestFeed(clock=lambda: 100.0)
        rid = "get0000000000001"
        feed.begin(rid, {"id": rid, "ts_start": 100.0, "method": "GET", "path": "/v1/models", "group": "B"})
        feed.finish(rid, {"id": rid, "ts_start": 100.0, "ts_end": 100.02, "method": "GET", "path": "/v1/models", "group": "B", "status": 200})
        snap = feed.snapshot(10)
        self.assertEqual(snap["recent"][0]["method"], "GET")
        self.assertEqual(snap["recent"][0]["status"], 200)
        self.assertEqual(snap["recent"][0]["path"], "/v1/models")

    def test_case_03_inflight_moves_to_recent_and_sorted_by_ts_start(self):
        # Case 3: a request in flight is listed with its group and age_s, then moves to recent
        now = [100.0]
        feed = RequestFeed(clock=lambda: now[0])
        feed.begin("r2", {"id": "r2", "ts_start": 98.0, "method": "POST", "path": "/v1/chat/completions", "group": "B"})
        feed.begin("r1", {"id": "r1", "ts_start": 95.0, "method": "POST", "path": "/v1/chat/completions", "group": None})
        feed.update("r1", group="A")

        live = feed.snapshot(10)["inflight"]
        self.assertEqual([r["id"] for r in live], ["r1", "r2"])
        self.assertEqual(live[0]["group"], "A")
        self.assertEqual(live[0]["age_s"], 5.0)
        self.assertEqual(live[1]["age_s"], 2.0)

        now[0] = 101.0
        feed.finish("r1", {"id": "r1", "ts_start": 95.0, "ts_end": 101.0, "status": 200, "group": "A"})
        snap = feed.snapshot(10)
        self.assertEqual([r["id"] for r in snap["inflight"]], ["r2"])
        self.assertEqual([r["id"] for r in snap["recent"]], ["r1"])

        # end() removes an inflight row without adding to recent
        feed.end("r2")
        self.assertEqual(feed.snapshot(10)["inflight"], [])
        self.assertEqual(len(feed.snapshot(10)["recent"]), 1)

    def test_case_05_feed_snapshot_structure(self):
        # Case 5: feed snapshot shape matches /requests.json contract
        feed = RequestFeed(clock=lambda: 50.0)
        snap = feed.snapshot(10)
        self.assertEqual(set(snap.keys()), {"inflight", "recent", "seeded"})
        self.assertEqual(snap["seeded"], 0)

    def test_case_06_limit_caps_finished_rows(self):
        # Case 6: ?limit caps the finished rows (newest first)
        feed = RequestFeed(size=10, clock=lambda: 100.0)
        for i in range(5):
            feed.finish(f"r{i}", {"id": f"r{i}", "ts_start": float(i)})
        self.assertEqual([r["id"] for r in feed.snapshot(1)["recent"]], ["r4"])
        self.assertEqual([r["id"] for r in feed.snapshot(3)["recent"]], ["r4", "r3", "r2"])
        self.assertEqual(feed.snapshot(0)["recent"], [])
        self.assertEqual(feed.snapshot(-5)["recent"], [])

    def test_case_07_seed_from_rotated_and_current_skips_broken_and_deep_lines(self):
        # Case 7: restarted router seeds from .1 and current log and skips broken/too-deep lines
        with tempfile.TemporaryDirectory() as root:
            seeded = os.path.join(root, "seed.jsonl")
            with open(seeded + ".1", "w", encoding="utf-8") as f:
                f.write(json.dumps({"ts_start": 99.0, "status": 200, "path": "/v1/chat/completions", "group": "A", "key": "rotated"}) + "\n")
            with open(seeded, "w", encoding="utf-8") as f:
                f.write("[" * 5000 + "]" * 5000 + "\n")
                for i in range(3):
                    f.write(json.dumps({
                        "ts_start": 100.0 + i,
                        "ts_end": 101.0 + i,
                        "status": 200,
                        "path": "/v1/chat/completions",
                        "group": "A",
                        "key": f"k{i}",
                    }) + "\n")
                f.write("{not json\n")
                f.write(json.dumps([1, 2, 3]) + "\n")  # non-dict JSON skipped

            feed = RequestFeed()
            feed.seed(seeded)
            snap = feed.snapshot(20)
            self.assertEqual(snap["seeded"], 4)
            self.assertEqual([r["key"] for r in snap["recent"]], ["k2", "k1", "k0", "rotated"])

    def test_seed_large_file_drops_partial_first_line(self):
        with tempfile.TemporaryDirectory() as root:
            path = os.path.join(root, "big.jsonl")
            with open(path, "w", encoding="utf-8") as f:
                # Write > FEED_SEED_BYTES so tail_lines drops the partial first line
                filler = json.dumps({"key": "old", "pad": "x" * 1000}) + "\n"
                for _ in range((FEED_SEED_BYTES // len(filler)) + 50):
                    f.write(filler)
                f.write(json.dumps({"key": "newest"}) + "\n")
            feed = RequestFeed(size=5)
            feed.seed(path)
            recent = feed.snapshot(5)["recent"]
            self.assertEqual(recent[0]["key"], "newest")
            self.assertEqual(len(recent), 5)

    def test_case_08_unknown_pinned_group_400_row(self):
        # Case 8: refused unknown pinned group is a finished 400 row
        feed = RequestFeed(clock=lambda: 100.0)
        rid = "pin0000000000001"
        feed.begin(rid, {"id": rid, "ts_start": 99.9, "method": "POST", "path": "/v1/chat/completions", "group": None})
        feed.finish(rid, {
            "id": rid,
            "ts_start": 99.9,
            "ts_end": 100.0,
            "status": 400,
            "error": True,
            "reason": "unknown pinned group",
        })
        snap = feed.snapshot(10)
        self.assertEqual(snap["inflight"], [])
        self.assertEqual(snap["recent"][0]["status"], 400)
        self.assertTrue(snap["recent"][0]["error"])
        self.assertEqual(snap["recent"][0]["reason"], "unknown pinned group")

    def test_case_11_prompt_tail_openai_and_anthropic(self):
        # Case 11: rows carry the last 500 chars of the prompt (system, tool calls, results)
        long_user = "".join("w%04d " % i for i in range(400))
        payload = {
            "messages": [
                {"role": "system", "content": "SYS-PROMPT"},
                {"role": "assistant", "content": None, "tool_calls": [
                    {"function": {"name": "read_file", "arguments": '{"path": "a.py"}'}}
                ]},
                {"role": "tool", "content": "tool says hi"},
                {"role": "user", "content": [{"type": "text", "text": long_user}]},
            ]
        }
        tail = prompt_tail(payload)
        self.assertEqual(len(tail), 500)
        self.assertEqual(tail, ("[user] " + long_user)[-500:])

        short = {
            "messages": [
                {"role": "system", "content": "SYS-PROMPT"},
                {"role": "assistant", "content": None, "tool_calls": [
                    {"function": {"name": "read_file", "arguments": '{"path": "a.py"}'}}
                ]},
                {"role": "tool", "content": "tool says hi"},
                {"role": "user", "content": "short q"},
            ]
        }
        self.assertEqual(
            prompt_tail(short),
            '[system] SYS-PROMPT\n[assistant] <tool_call read_file {"path": "a.py"}>\n[tool] tool says hi\n[user] short q',
        )

        anth = {
            "system": [{"type": "text", "text": "ANTH-SYS"}],
            "messages": [{
                "role": "user",
                "content": [
                    {"type": "tool_result", "content": [{"type": "text", "text": "RESULT-TEXT"}]},
                    {"type": "text", "text": "and then?"},
                ],
            }],
        }
        self.assertEqual(prompt_tail(anth), "[system] ANTH-SYS\n[user] RESULT-TEXTand then?")

    def test_case_12_too_deep_json_and_tail_depth_16(self):
        # Case 12: body too deep for json yields None, and accepted deep nesting stops at 16 levels
        deep = b"[" * 5000 + b"]" * 5000
        self.assertEqual(parse_request(deep), (None, None, None))
        self.assertEqual(parse_request(b"not-json"), (None, None, None))
        self.assertEqual(parse_request(b"[1, 2]"), (None, None, None))

        mid = {
            "messages": [
                {"role": "user", "content": json.loads("[" * 400 + '"deep"' + "]" * 400)},
                {"role": "user", "content": "mid-deep tail"},
            ]
        }
        self.assertEqual(prompt_tail(mid), "[user] \n[user] mid-deep tail")

    def test_case_13_responses_api_and_structured_tool_inputs(self):
        # Case 13: Responses instructions, roles, function calls/outputs, long tool_use, structured JSON
        resp_body = {
            "instructions": "USE-THIS",
            "input": [
                {"role": "user", "content": [{"type": "input_text", "text": "HELLO"}]},
                {"role": "assistant", "content": [{"type": "output_text", "text": "ANSWER"}]},
                {"type": "function_call", "name": "grep", "arguments": '{"q": "x"}'},
                {"type": "function_call_output", "output": "found it"},
            ],
        }
        self.assertEqual(
            prompt_tail(resp_body),
            '[system] USE-THIS\n[user] HELLO\n[assistant] ANSWER\n[assistant] <tool_call grep {"q": "x"}>\n[tool] found it',
        )

        anth_long = {
            "messages": [{
                "role": "assistant",
                "content": [{"type": "tool_use", "name": "bash", "input": {"command": "a" * 600 + "ENDMARKER"}}],
            }]
        }
        long_tail = prompt_tail(anth_long)
        self.assertEqual(len(long_tail), 500)
        self.assertTrue(long_tail.endswith('ENDMARKER"}>'))

        for i, inp in enumerate((
            {"paths": ["ab", "cd"]},
            {"paths": ["a", "bcd"]},
            {"a": {"b": "c"}},
            {"a": None, "b": "c"},
            {"q": 'say "hi"\n'},
        )):
            req = {"messages": [{"role": "assistant", "content": [{"type": "tool_use", "name": f"t{i}", "input": inp}]}]}
            want = "[assistant] <tool_call t%d %s>" % (i, json.dumps(inp, ensure_ascii=False))
            self.assertEqual(prompt_tail(req), want)

    def test_case_14_prompt_tail_is_bounded_and_20mb_fast(self):
        # Case 14: a 20 MB message touches only the parts its last 500 chars need
        import mlx_router.feed as feed_mod

        seen = []
        parts = [{"type": "text", "text": "p%04d" % i + "x" * 20000} for i in range(1000)]
        req = {"messages": [{"role": "user", "content": parts}]}
        orig = TailText.add
        TailText.add = lambda self, text: (seen.append(len(text)), orig(self, text))[1]
        try:
            tail = prompt_tail(req)
        finally:
            TailText.add = orig
        self.assertTrue(tail.endswith("x" * 20))
        self.assertEqual(len(tail), 500)
        self.assertLessEqual(len(seen), 3)
        self.assertEqual(prompt_tail({"messages": [{"role": "user", "content": "hi"}], "prompt": None}), "[user] hi")

        # Also test a single 20 MB string directly (proving O(limit) tail slice, not O(N) scan/copy)
        big_str = "A" * (20 * 1024 * 1024) + "TAIL_END_MARKER"
        big_req = {"messages": [{"role": "user", "content": big_str}]}
        t0 = time.monotonic()
        big_tail = prompt_tail(big_req)
        elapsed = time.monotonic() - t0
        self.assertEqual(len(big_tail), 500)
        self.assertTrue(big_tail.endswith("TAIL_END_MARKER"))
        self.assertLess(elapsed, 0.05)

        # Structured tool_use with huge value only serializes <= 500 chars
        dumped = []
        real_dumps = feed_mod.json.dumps
        feed_mod.json.dumps = lambda v, **kw: (dumped.append(len(v) if isinstance(v, str) else 0), real_dumps(v, **kw))[1]
        try:
            for room in range(480, 500):
                big = {"messages": [{"role": "assistant", "content": [
                    {"type": "tool_use", "name": "t", "input": {"a": "x" * 1000000, "z": "y" * room}}
                ]}]}
                self.assertEqual(len(prompt_tail(big)), 500)
        finally:
            feed_mod.json.dumps = real_dumps
        self.assertLessEqual(max(dumped), 500)

        # Custom limit parameter
        self.assertEqual(prompt_tail({"messages": [{"role": "user", "content": "abcdefghij"}]}, limit=5), "fghij")
        self.assertIsNone(prompt_tail("not-a-dict"))
        self.assertIsNone(prompt_tail({}))

    def test_extract_usage_auto_and_explicit(self):
        plain = json.dumps({"usage": {"prompt_tokens": 10, "completion_tokens": 5}}).encode()
        self.assertEqual(extract_usage(plain), {"prompt_tokens": 10, "completion_tokens": 5})
        sse = b'data: {"choices":[]}\n\ndata: {"usage":{"prompt_tokens":3,"completion_tokens":2}}\n\n'
        self.assertEqual(extract_usage(sse), {"prompt_tokens": 3, "completion_tokens": 2})
        self.assertIsNone(extract_usage(b""))
        self.assertIsNone(extract_usage(b"not json"))

    def test_parse_request_variants(self):
        # System + user -> deterministic key
        b1 = json.dumps({"messages": [{"role": "system", "content": "S"}, {"role": "user", "content": "U"}]}).encode()
        b2 = json.dumps({"messages": [{"role": "system", "content": "S"}, {"role": "user", "content": "U"}]}).encode()
        b3 = json.dumps({"messages": [{"role": "system", "content": "S"}, {"role": "user", "content": "U2"}]}).encode()
        k1, m1, _ = parse_request(b1)
        k2, _, _ = parse_request(b2)
        k3, _, _ = parse_request(b3)
        self.assertEqual(k1, k2)
        self.assertNotEqual(k1, k3)
        self.assertEqual(len(m1), 2)

        # Prompt completions request
        bp = json.dumps({"prompt": "complete this"}).encode()
        kp, mp, rp = parse_request(bp)
        self.assertIsNotNone(kp)
        self.assertIsNone(mp)
        self.assertEqual(rp["prompt"], "complete this")

        # Empty messages -> None key
        ke, me, _ = parse_request(json.dumps({"messages": []}).encode())
        self.assertIsNone(ke)
        self.assertEqual(me, [])


if __name__ == "__main__":
    unittest.main()
