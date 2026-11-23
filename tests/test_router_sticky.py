"""Tests for sticky key derivation, session chains, and StickyStore."""
import json
import os
import tempfile
import unittest

from mlx_router import router as rmod
from mlx_router.sticky import StickyStore


class StickyKeyAndStoreTests(unittest.TestCase):
    def test_conversation_key_and_variants(self):
        body1 = json.dumps({
            "model": "ds41",
            "messages": [
                {"role": "system", "content": "be concise"},
                {"role": "user", "content": "hello"},
            ],
        }).encode("utf-8")
        body2 = json.dumps({
            "model": "ds41",
            "messages": [
                {"role": "system", "content": "be concise"},
                {"role": "user", "content": "hello"},
                {"role": "assistant", "content": "hi"},
                {"role": "user", "content": "next"},
            ],
        }).encode("utf-8")
        k1 = rmod.conversation_key(body1)
        k2 = rmod.conversation_key(body2)
        self.assertIsNotNone(k1)
        self.assertEqual(k1, k2)

        empty_body = json.dumps({"messages": []}).encode("utf-8")
        self.assertIsNone(rmod.conversation_key(empty_body))
        self.assertIsNone(rmod.conversation_key(b"not-json"))

        prompt_body = json.dumps({"prompt": "complete me"}).encode("utf-8")
        self.assertIsNotNone(rmod.conversation_key(prompt_body))

        v = rmod.chat_cache_variant(body1)
        self.assertEqual(v, {"model": '"ds41"'})

    def test_message_chain_and_assign_session(self):
        ba = rmod.Backend("A", "http://127.0.0.1:11301")
        router = rmod.Router([ba])
        msgs_t1 = [{"role": "user", "content": "hi"}]
        msgs_t2 = [{"role": "user", "content": "hi"}, {"role": "assistant", "content": "hey"}, {"role": "user", "content": "q2"}]
        msgs_branch = [{"role": "user", "content": "hi"}, {"role": "assistant", "content": "hey"}, {"role": "user", "content": "alt"}]

        key = rmod.conversation_key_of({}, msgs_t1)
        sid1 = router.assign_session(key, msgs_t1, {"model": '"m"'})
        sid2 = router.assign_session(key, msgs_t2, {"model": '"m"'})
        self.assertEqual(sid1, sid2)

        sid_branch = router.assign_session(key, msgs_branch, {"model": '"m"'})
        self.assertNotEqual(sid_branch, sid1)
        self.assertTrue(sid_branch.startswith(key + "."))

    def test_sticky_store_roundtrip_and_atomic(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "sub", "sticky.json")
            ba = rmod.Backend("A", "http://127.0.0.1:11301")
            bb = rmod.Backend("B", "http://127.0.0.1:11302")
            r1 = rmod.Router([ba, bb], sticky_size=2)
            b1, _ = r1.pick("k1")
            r1.done(b1)
            b2, _ = r1.pick("k2")
            r1.done(b2)
            r1.record_key_usage("k1", b1.name, {"prompt_tokens": 10, "completion_tokens": 5})

            store1 = StickyStore(r1, path)
            store1.start()
            store1.stop()
            self.assertTrue(os.path.exists(path))
            self.assertGreaterEqual(store1.stats()["saves"], 1)

            # Inject a stale backend name and verify load filters it out.
            with open(path, "r", encoding="utf-8") as f:
                saved = json.load(f)
            saved["k_dead"] = "DEAD"
            with open(path, "w", encoding="utf-8") as f:
                json.dump(saved, f)

            r2 = rmod.Router([ba, bb], sticky_size=2)
            store2 = StickyStore(r2, path)
            store2.load()
            self.assertEqual(store2.stats()["loaded"], 2)
            self.assertNotIn("k_dead", r2.table)
            self.assertEqual(r2.table["k1"], b1.name)
            self.assertEqual(r2.table["k2"], b2.name)


if __name__ == "__main__":
    unittest.main()
