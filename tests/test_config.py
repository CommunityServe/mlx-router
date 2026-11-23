import json
import os
import tempfile
import unittest

from mlx_router.config import (
    DEFAULTS,
    ConfigError,
    load_config,
    parse_listen,
    resolve_api_key,
    validate_config,
)
from mlx_router.util import (
    atomic_write_json,
    int_or_none,
    is_loopback_addr,
    json_bytes,
    read_secret_file,
)


REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EXAMPLE_CONFIG = os.path.join(REPO_ROOT, "examples", "router.json")


class TestUtil(unittest.TestCase):
    def test_is_loopback_addr(self):
        for addr in (
            "127.0.0.1",
            "127.0.0.2",
            "127.255.255.254",
            "::1",
            "[::1]",
            "::1%lo0",
            "[::1%lo0]",
            "::ffff:127.0.0.1",
            "::ffff:127.1.2.3",
            "[::ffff:127.0.0.1]",
        ):
            with self.subTest(addr=addr):
                self.assertTrue(is_loopback_addr(addr))

        for addr in (
            "",
            "0.0.0.0",
            "10.0.0.1",
            "192.168.1.1",
            "::",
            "fe80::1%en0",
            "::ffff:10.0.0.1",
            "localhost",
            "not-an-ip",
            None,
        ):
            with self.subTest(addr=addr):
                self.assertFalse(is_loopback_addr(addr))

    def test_int_or_none(self):
        self.assertEqual(int_or_none(42), 42)
        self.assertEqual(int_or_none("123"), 123)
        self.assertEqual(int_or_none(" -5 "), -5)
        self.assertIsNone(int_or_none(None))
        self.assertIsNone(int_or_none("abc"))
        self.assertIsNone(int_or_none(""))
        self.assertIsNone(int_or_none(True))
        self.assertIsNone(int_or_none(False))

    def test_read_secret_file(self):
        self.assertIsNone(read_secret_file(None))
        with tempfile.TemporaryDirectory() as tmp:
            p = os.path.join(tmp, "secret.txt")
            with open(p, "w", encoding="utf-8") as f:
                f.write("  my-secret-key \n")
            self.assertEqual(read_secret_file(p), "my-secret-key")
            with self.assertRaises(OSError):
                read_secret_file(os.path.join(tmp, "missing.txt"))

    def test_read_secret_file_expands_tilde(self):
        with tempfile.TemporaryDirectory() as tmp:
            old_home = os.environ.get("HOME")
            os.environ["HOME"] = tmp
            try:
                p = os.path.join(tmp, ".test_secret")
                with open(p, "w", encoding="utf-8") as f:
                    f.write("tilde-secret\n")
                self.assertEqual(read_secret_file("~/.test_secret"), "tilde-secret")
            finally:
                if old_home is None:
                    os.environ.pop("HOME", None)
                else:
                    os.environ["HOME"] = old_home

    def test_atomic_write_json_and_json_bytes(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = os.path.join(tmp, "nested", "dir", "state.json")
            payload = {"pin": "quad", "mirror": True, "count": 3}
            atomic_write_json(target, payload)
            with open(target, "r", encoding="utf-8") as f:
                self.assertEqual(json.load(f), payload)
            # Overwrite existing file cleanly without leaving temp files behind
            payload2 = {"pin": "auto", "mirror": False, "count": 4}
            atomic_write_json(target, payload2)
            with open(target, "r", encoding="utf-8") as f:
                self.assertEqual(json.load(f), payload2)
            self.assertEqual(os.listdir(os.path.dirname(target)), ["state.json"])

        raw = json_bytes({"a": 1, "b": "x"})
        self.assertIsInstance(raw, bytes)
        self.assertEqual(json.loads(raw.decode("utf-8")), {"a": 1, "b": "x"})


class TestConfig(unittest.TestCase):
    def test_defaults_match_plan_verbatim(self):
        expected_top = {
            "listen",
            "title",
            "api_key_env",
            "api_key_file",
            "read_timeout_s",
            "probe_ttl_s",
            "backends",
            "sticky",
            "request_log",
            "feed",
            "sampler",
            "display",
        }
        self.assertEqual(set(DEFAULTS.keys()), expected_top)
        self.assertEqual(DEFAULTS["listen"], "0.0.0.0:11234")
        self.assertEqual(DEFAULTS["title"], "mlx-router")
        self.assertEqual(DEFAULTS["api_key_env"], "MLX_ROUTER_API_KEY")
        self.assertIsNone(DEFAULTS["api_key_file"])
        self.assertEqual(DEFAULTS["read_timeout_s"], 3600)
        self.assertEqual(DEFAULTS["probe_ttl_s"], 3)
        self.assertEqual(
            DEFAULTS["backends"],
            [{"name": "S1", "url": "http://127.0.0.1:11311", "box": "studio1", "mem_total_gb": 256}],
        )
        self.assertEqual(DEFAULTS["sticky"], {"table_size": 4096, "file": None})
        self.assertEqual(DEFAULTS["request_log"], {"path": None, "max_mb": 256})
        self.assertEqual(DEFAULTS["feed"], {"size": 1000, "prompt_tail_chars": 500})
        self.assertEqual(DEFAULTS["sampler"], {"interval_s": 1, "history": 300})
        self.assertEqual(
            DEFAULTS["display"],
            {
                "enabled": False,
                "nodes": ["studio1", "studio2"],
                "layout": "auto",
                "rotate_s": 15,
                "ttl_s": 10,
                "ingest_key_file": None,
                "state_file": None,
                "dim": None,
                "tz": "UTC",
                "mirror": {"enabled": False, "url": None, "key_file": None},
            },
        )

    def test_parse_listen(self):
        self.assertEqual(parse_listen("0.0.0.0:11234"), ("0.0.0.0", 11234))
        self.assertEqual(parse_listen("127.0.0.1:8080"), ("127.0.0.1", 8080))
        self.assertEqual(parse_listen("localhost:9000"), ("localhost", 9000))
        self.assertEqual(parse_listen("[::1]:11234"), ("::1", 11234))
        self.assertEqual(parse_listen("[::]:0"), ("::", 0))

        for bad in ("", "127.0.0.1", ":11234", "127.0.0.1:abc", "127.0.0.1:70000", "127.0.0.1:-1", "[::1]", "::1:1234", 123):
            with self.subTest(bad=bad):
                with self.assertRaises(ConfigError):
                    parse_listen(bad)

    def test_validate_empty_merges_defaults_without_mutating_defaults(self):
        cfg = validate_config({})
        self.assertEqual(cfg, DEFAULTS)
        cfg["display"]["nodes"].append("extra")
        cfg["display"]["mirror"]["enabled"] = True
        self.assertEqual(DEFAULTS["display"]["nodes"], ["studio1", "studio2"])
        self.assertFalse(DEFAULTS["display"]["mirror"]["enabled"])

    def test_load_example_config(self):
        cfg = load_config(EXAMPLE_CONFIG)
        self.assertEqual(cfg["title"], "Studio cluster")
        self.assertEqual(len(cfg["backends"]), 2)
        self.assertTrue(cfg["display"]["enabled"])
        self.assertEqual(cfg["display"]["dim"], "20:00-07:30@0.25")
        self.assertEqual(cfg["display"]["tz"], "America/New_York")
        self.assertEqual(cfg["sticky"], {"table_size": 4096, "file": None})
        self.assertEqual(cfg["sampler"], {"interval_s": 1, "history": 300})

    def test_unknown_keys_rejected_with_dotted_path(self):
        cases = [
            ({"foo": 1}, "foo"),
            ({"sticky": {"extra": 1}}, "sticky.extra"),
            ({"request_log": {"extra": 1}}, "request_log.extra"),
            ({"feed": {"extra": 1}}, "feed.extra"),
            ({"sampler": {"extra": 1}}, "sampler.extra"),
            ({"display": {"extra": 1}}, "display.extra"),
            ({"display": {"mirror": {"foo": 1}}}, "display.mirror.foo"),
            ({"backends": [{"name": "S1", "url": "http://127.0.0.1:11311", "extra": 1}]}, "backends[0].extra"),
        ]
        for raw, expected_path in cases:
            with self.subTest(expected_path=expected_path):
                with self.assertRaises(ConfigError) as ctx:
                    validate_config(raw)
                self.assertIn(expected_path, str(ctx.exception))

    def test_backends_validation(self):
        # Empty backends
        with self.assertRaises(ConfigError):
            validate_config({"backends": []})
        # Duplicate names
        with self.assertRaises(ConfigError):
            validate_config({
                "backends": [
                    {"name": "S1", "url": "http://127.0.0.1:11311"},
                    {"name": "S1", "url": "http://127.0.0.1:11312"},
                ]
            })
        # Bad URL scheme / missing host / bad port
        for bad_url in ("ftp://127.0.0.1:1234", "127.0.0.1:1234", "http://", "http://host:notaport"):
            with self.subTest(bad_url=bad_url):
                with self.assertRaises(ConfigError):
                    validate_config({"backends": [{"name": "S1", "url": bad_url}]})
        # Optional box and mem_total_gb
        cfg = validate_config({"backends": [{"name": "S1", "url": "https://studio1.local:8443"}]})
        self.assertEqual(cfg["backends"][0]["box"], "")
        self.assertIsNone(cfg["backends"][0]["mem_total_gb"])
        # Invalid mem_total_gb
        with self.assertRaises(ConfigError):
            validate_config({"backends": [{"name": "S1", "url": "http://127.0.0.1:11311", "mem_total_gb": 0}]})

    def test_display_validation(self):
        for layout in ("auto", "rows", "cols", "quad", "spark", "focus"):
            cfg = validate_config({"display": {"layout": layout}})
            self.assertEqual(cfg["display"]["layout"], layout)

        with self.assertRaises(ConfigError):
            validate_config({"display": {"layout": "grid"}})

        with self.assertRaises(ConfigError):
            validate_config({"display": {"enabled": True, "nodes": []}})
        # Empty nodes is still allowed when display is disabled
        cfg_disabled = validate_config({"display": {"enabled": False, "nodes": []}})
        self.assertEqual(cfg_disabled["display"]["nodes"], [])

        for good_dim in (None, "20:00-07:30@0.25", "00:00-23:59@1.0:40", "9:00-17:00@0.5:0"):
            cfg = validate_config({"display": {"dim": good_dim}})
            self.assertEqual(cfg["display"]["dim"], good_dim)

        for bad_dim in (
            "bad",
            "24:00-07:30@0.25",
            "20:60-07:30@0.25",
            "07:30-07:30@0.25",
            "20:00-07:30@0",
            "20:00-07:30@1.5",
            "20:00-07:30@0.25:256",
        ):
            with self.subTest(bad_dim=bad_dim):
                with self.assertRaises(ConfigError):
                    validate_config({"display": {"dim": bad_dim}})

        with self.assertRaises(ConfigError):
            validate_config({"display": {"tz": "Mars/Olympus_Mons"}})

        # mirror.enabled requires valid mirror.url
        with self.assertRaises(ConfigError):
            validate_config({"display": {"mirror": {"enabled": True, "url": None}}})
        with self.assertRaises(ConfigError):
            validate_config({"display": {"mirror": {"enabled": True, "url": "not-a-url"}}})

    def test_numeric_ranges_and_types(self):
        bad_configs = [
            {"read_timeout_s": 0},
            {"read_timeout_s": True},
            {"probe_ttl_s": -1},
            {"sticky": {"table_size": 0}},
            {"sticky": {"table_size": 1.5}},
            {"request_log": {"max_mb": 0}},
            {"feed": {"size": 0}},
            {"feed": {"prompt_tail_chars": 0}},
            {"sampler": {"interval_s": 0}},
            {"sampler": {"history": 0}},
            {"display": {"rotate_s": 0}},
            {"display": {"ttl_s": -5}},
            {"display": {"enabled": "yes"}},
            {"display": {"nodes": "studio1"}},
        ]
        for bad in bad_configs:
            with self.subTest(bad=bad):
                with self.assertRaises(ConfigError):
                    validate_config(bad)

    def test_load_config_errors(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(ConfigError):
                load_config(os.path.join(tmp, "missing.json"))

            bad_json = os.path.join(tmp, "bad.json")
            with open(bad_json, "w", encoding="utf-8") as f:
                f.write("{bad")
            with self.assertRaises(ConfigError):
                load_config(bad_json)

            not_dict = os.path.join(tmp, "list.json")
            with open(not_dict, "w", encoding="utf-8") as f:
                f.write("[]")
            with self.assertRaises(ConfigError):
                load_config(not_dict)

    def test_resolve_api_key(self):
        with tempfile.TemporaryDirectory() as tmp:
            key_file = os.path.join(tmp, "api.key")
            with open(key_file, "w", encoding="utf-8") as f:
                f.write("file-secret\n")

            cfg = validate_config({"api_key_env": "TEST_ROUTER_KEY", "api_key_file": key_file})
            # Env takes precedence when non-empty
            self.assertEqual(resolve_api_key(cfg, {"TEST_ROUTER_KEY": "env-secret"}), "env-secret")
            # Empty env falls back to file
            self.assertEqual(resolve_api_key(cfg, {"TEST_ROUTER_KEY": ""}), "file-secret")
            # Missing env falls back to file
            self.assertEqual(resolve_api_key(cfg, {}), "file-secret")

            cfg_none = validate_config({"api_key_env": "TEST_ROUTER_KEY", "api_key_file": None})
            self.assertIsNone(resolve_api_key(cfg_none, {}))


if __name__ == "__main__":
    unittest.main()
