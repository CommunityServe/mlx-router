import json
import unittest

from mlx_router.auth import check_api_key, feed_allowed, metrics_for_caller


class TestAuth(unittest.TestCase):
    def test_check_api_key(self):
        self.assertTrue(check_api_key("secret", "secret"))
        self.assertFalse(check_api_key("secret", "wrong"))
        self.assertFalse(check_api_key("", "secret"))
        self.assertFalse(check_api_key("secret", ""))
        self.assertFalse(check_api_key(None, "secret"))
        self.assertFalse(check_api_key("secret", None))
        self.assertFalse(check_api_key(None, None))

    def test_case_10_feed_allowed(self):
        # Case 10: remote caller needs router key in header; with no key set only loopback is let in
        self.assertTrue(feed_allowed("127.0.0.1", {}, "k3y"))
        self.assertTrue(feed_allowed("127.0.1.5", {}, "k3y"))
        self.assertTrue(feed_allowed("::1", {}, "k3y"))
        self.assertTrue(feed_allowed("[::1]", {}, "k3y"))
        self.assertTrue(feed_allowed("::1%lo0", {}, "k3y"))
        self.assertTrue(feed_allowed("::ffff:127.0.0.1", {}, "k3y"))
        self.assertTrue(feed_allowed("::ffff:127.1.2.3", {}, "k3y"))
        self.assertTrue(feed_allowed("127.0.0.1", {}, ""))
        self.assertTrue(feed_allowed("127.0.0.1", {}, None))

        self.assertFalse(feed_allowed("10.0.0.5", {}, ""))
        self.assertFalse(feed_allowed("10.0.0.5", {}, None))
        self.assertFalse(feed_allowed("10.0.0.5", {"Authorization": "Bearer anything"}, ""))
        self.assertFalse(feed_allowed("10.0.0.5", {"x-api-key": "anything"}, None))
        self.assertFalse(feed_allowed("10.0.0.5", {}, "k3y"))
        self.assertFalse(feed_allowed("10.0.0.5", {"Authorization": "Bearer nope"}, "k3y"))
        self.assertFalse(feed_allowed("10.0.0.5", {"Authorization": "Basic k3y"}, "k3y"))
        self.assertFalse(feed_allowed("10.0.0.5", {"x-api-key": "nope"}, "k3y"))

        self.assertTrue(feed_allowed("10.0.0.5", {"Authorization": "Bearer k3y"}, "k3y"))
        self.assertTrue(feed_allowed("10.0.0.5", {"authorization": "bearer k3y"}, "k3y"))
        self.assertTrue(feed_allowed("10.0.0.5", {"x-api-key": "k3y"}, "k3y"))
        self.assertTrue(feed_allowed("10.0.0.5", {"X-Api-Key": "k3y"}, "k3y"))

    def test_case_15_metrics_for_caller(self):
        # Case 15: /metrics.json?node= relays recent_requests only to a caller /requests.json would admit
        ring = json.dumps({"counters": {"a": 1}, "recent_requests": [{"prompt_tail": "secret"}]}).encode()
        self.assertEqual(metrics_for_caller(ring, True), ring)
        stripped = metrics_for_caller(ring, False)
        self.assertEqual(json.loads(stripped), {"counters": {"a": 1}})
        self.assertNotIn(b"secret", stripped)
        self.assertEqual(metrics_for_caller(b"not json", False), b"not json")
        self.assertEqual(metrics_for_caller(b"[1,2,3]", False), b"[1,2,3]")
        no_ring = json.dumps({"counters": {"a": 1}}).encode()
        self.assertEqual(metrics_for_caller(no_ring, False), no_ring)


if __name__ == "__main__":
    unittest.main()
