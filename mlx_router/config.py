"""Configuration loading, defaults, and strict validation for mlx-router."""
from __future__ import annotations

import copy
import json
import os
import re
import urllib.parse
from typing import Any, Mapping, Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from mlx_router.util import read_secret_file

VALID_LAYOUTS = frozenset({"auto", "rows", "cols", "quad", "spark", "focus"})
_DIM_SPEC_RE = re.compile(r"^(\d{1,2}):(\d{2})-(\d{1,2}):(\d{2})@(\d(?:\.\d+)?)(?::(\d{1,3}))?$")

DEFAULTS: dict[str, Any] = {
    "listen": "0.0.0.0:11234",
    "title": "mlx-router",
    "api_key_env": "MLX_ROUTER_API_KEY",
    "api_key_file": None,
    "read_timeout_s": 3600,
    "probe_ttl_s": 3,
    "backends": [
        {
            "name": "S1",
            "url": "http://127.0.0.1:11311",
            "box": "studio1",
            "mem_total_gb": 256,
        }
    ],
    "sticky": {"table_size": 4096, "file": None},
    "request_log": {"path": None, "max_mb": 256},
    "feed": {"size": 1000, "prompt_tail_chars": 500},
    "sampler": {"interval_s": 1, "history": 300},
    "display": {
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
}

_BACKEND_ALLOWED_KEYS = frozenset({"name", "url", "box", "mem_total_gb", "chip", "cpu_cores", "gpu_cores"})


class ConfigError(ValueError):
    """Raised when configuration loading or validation fails."""


def _is_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def _is_number(val: Any) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool)


def _require_positive_int(val: Any, path: str) -> int:
    if not _is_int(val) or val <= 0:
        raise ConfigError(f"{path} must be a positive integer")
    return val


def _require_positive_number(val: Any, path: str) -> float:
    if not _is_number(val) or val <= 0:
        raise ConfigError(f"{path} must be a positive number")
    return val


def _require_optional_nonempty_str(val: Any, path: str) -> Optional[str]:
    if val is None:
        return None
    if not isinstance(val, str) or not val.strip():
        raise ConfigError(f"{path} must be a non-empty string or null")
    return val


def _validate_http_url(url: Any, path: str) -> str:
    if not isinstance(url, str) or not url.strip():
        raise ConfigError(f"{path} must be a valid http:// or https:// URL")
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise ConfigError(f"{path} must be a valid http:// or https:// URL")
    try:
        port = parsed.port
    except ValueError as exc:
        raise ConfigError(f"{path} has an invalid port") from exc
    if port is not None and not (1 <= port <= 65535):
        raise ConfigError(f"{path} port must be between 1 and 65535")
    return url


def parse_listen(listen: Any) -> tuple[str, int]:
    """Parse a host:port listen address, supporting IPv4, hostnames, and [::1]:port."""
    if not isinstance(listen, str) or not listen.strip():
        raise ConfigError("listen must be a non-empty 'host:port' string")
    raw = listen.strip()
    if raw.startswith("["):
        end_bracket = raw.find("]:")
        if end_bracket == -1:
            raise ConfigError(f"invalid listen address {listen!r}: expected '[host]:port'")
        host = raw[1:end_bracket]
        port_str = raw[end_bracket + 2 :]
    else:
        if raw.count(":") != 1:
            raise ConfigError(f"invalid listen address {listen!r}: expected 'host:port'")
        host, port_str = raw.split(":", 1)
    if not host or not port_str:
        raise ConfigError(f"invalid listen address {listen!r}: expected 'host:port'")
    try:
        port = int(port_str)
    except ValueError as exc:
        raise ConfigError(f"invalid port in listen address {listen!r}") from exc
    if not (0 <= port <= 65535):
        raise ConfigError(f"listen port {port} must be between 0 and 65535")
    return host, port


def _validate_dim_spec(spec: str) -> None:
    m = _DIM_SPEC_RE.match(spec)
    if not m:
        raise ConfigError(
            f"display.dim {spec!r} must match HH:MM-HH:MM@LEVEL[:FLOOR] (e.g. 20:00-07:30@0.25)"
        )
    h1, m1, h2, m2 = (int(g) for g in m.groups()[:4])
    if h1 > 23 or h2 > 23 or m1 > 59 or m2 > 59:
        raise ConfigError(f"display.dim {spec!r} has an invalid clock time")
    floor = 40 if m.group(6) is None else int(m.group(6))
    if floor > 255:
        raise ConfigError(f"display.dim floor {floor} must be 0 to 255")
    start = h1 * 60 + m1
    end = h2 * 60 + m2
    if start == end:
        raise ConfigError(f"display.dim {spec!r} starts and ends at the same minute")
    level = float(m.group(5))
    if not (0.0 < level <= 1.0):
        raise ConfigError(f"display.dim level {level} must be > 0 and <= 1")


def _merge_dict_strict(defaults: dict[str, Any], raw: Any, prefix: str = "") -> dict[str, Any]:
    if not isinstance(raw, dict):
        label = prefix or "config"
        raise ConfigError(f"{label} must be a JSON object")
    out = copy.deepcopy(defaults)
    for key, val in raw.items():
        dotted = f"{prefix}.{key}" if prefix else str(key)
        if key not in defaults:
            raise ConfigError(f"unknown config key: {dotted}")
        if isinstance(defaults[key], dict):
            out[key] = _merge_dict_strict(defaults[key], val, dotted)
        else:
            out[key] = copy.deepcopy(val)
    return out


def validate_config(raw: dict[str, Any]) -> dict[str, Any]:
    """Deep-merge raw onto DEFAULTS, reject unknown keys, and validate all fields."""
    cfg = _merge_dict_strict(DEFAULTS, raw)

    parse_listen(cfg["listen"])
    if not isinstance(cfg["title"], str):
        raise ConfigError("title must be a string")
    _require_optional_nonempty_str(cfg["api_key_env"], "api_key_env")
    _require_optional_nonempty_str(cfg["api_key_file"], "api_key_file")
    _require_positive_number(cfg["read_timeout_s"], "read_timeout_s")
    _require_positive_number(cfg["probe_ttl_s"], "probe_ttl_s")

    backends = cfg["backends"]
    if not isinstance(backends, list) or not backends:
        raise ConfigError("backends must be a non-empty list")
    seen_names: set[str] = set()
    normalized_backends: list[dict[str, Any]] = []
    for idx, item in enumerate(backends):
        path = f"backends[{idx}]"
        if not isinstance(item, dict):
            raise ConfigError(f"{path} must be an object")
        for key in item:
            if key not in _BACKEND_ALLOWED_KEYS:
                raise ConfigError(f"unknown config key: {path}.{key}")
        name = item.get("name")
        if not isinstance(name, str) or not name.strip():
            raise ConfigError(f"{path}.name must be a non-empty string")
        if name in seen_names:
            raise ConfigError(f"duplicate backend name: {name!r}")
        seen_names.add(name)
        url = _validate_http_url(item.get("url"), f"{path}.url")
        box = item.get("box", "")
        if not isinstance(box, str):
            raise ConfigError(f"{path}.box must be a string")
        mem_total_gb = item.get("mem_total_gb", None)
        if mem_total_gb is not None:
            _require_positive_number(mem_total_gb, f"{path}.mem_total_gb")
        chip = item.get("chip", None)
        if chip is not None:
            _require_optional_nonempty_str(chip, f"{path}.chip")
        cpu_cores = item.get("cpu_cores", None)
        if cpu_cores is not None:
            _require_positive_int(cpu_cores, f"{path}.cpu_cores")
        gpu_cores = item.get("gpu_cores", None)
        if gpu_cores is not None:
            _require_positive_int(gpu_cores, f"{path}.gpu_cores")
        entry: dict[str, Any] = {
            "name": name,
            "url": url,
            "box": box,
            "mem_total_gb": mem_total_gb,
        }
        if chip is not None:
            entry["chip"] = chip
        if cpu_cores is not None:
            entry["cpu_cores"] = cpu_cores
        if gpu_cores is not None:
            entry["gpu_cores"] = gpu_cores
        normalized_backends.append(entry)
    cfg["backends"] = normalized_backends

    sticky = cfg["sticky"]
    _require_positive_int(sticky["table_size"], "sticky.table_size")
    _require_optional_nonempty_str(sticky["file"], "sticky.file")

    request_log = cfg["request_log"]
    _require_optional_nonempty_str(request_log["path"], "request_log.path")
    _require_positive_number(request_log["max_mb"], "request_log.max_mb")

    feed = cfg["feed"]
    _require_positive_int(feed["size"], "feed.size")
    _require_positive_int(feed["prompt_tail_chars"], "feed.prompt_tail_chars")

    sampler = cfg["sampler"]
    _require_positive_number(sampler["interval_s"], "sampler.interval_s")
    _require_positive_int(sampler["history"], "sampler.history")

    display = cfg["display"]
    if not isinstance(display["enabled"], bool):
        raise ConfigError("display.enabled must be a boolean")
    nodes = display["nodes"]
    if not isinstance(nodes, list) or any(not isinstance(n, str) or not n.strip() for n in nodes):
        raise ConfigError("display.nodes must be a list of non-empty strings")
    if display["enabled"] and not nodes:
        raise ConfigError("display.nodes must not be empty when display.enabled is true")
    if display["layout"] not in VALID_LAYOUTS:
        raise ConfigError(
            f"display.layout {display['layout']!r} must be one of {sorted(VALID_LAYOUTS)}"
        )
    _require_positive_number(display["rotate_s"], "display.rotate_s")
    _require_positive_number(display["ttl_s"], "display.ttl_s")
    _require_optional_nonempty_str(display["ingest_key_file"], "display.ingest_key_file")
    _require_optional_nonempty_str(display["state_file"], "display.state_file")
    if display["dim"] is not None:
        if not isinstance(display["dim"], str):
            raise ConfigError("display.dim must be a string or null")
        _validate_dim_spec(display["dim"])
    if not isinstance(display["tz"], str) or not display["tz"]:
        raise ConfigError("display.tz must be a timezone string")
    try:
        ZoneInfo(display["tz"])
    except (ZoneInfoNotFoundError, ValueError, KeyError) as exc:
        raise ConfigError(f"unknown timezone in display.tz: {display['tz']!r}") from exc

    mirror = display["mirror"]
    if not isinstance(mirror["enabled"], bool):
        raise ConfigError("display.mirror.enabled must be a boolean")
    if mirror["url"] is not None:
        _validate_http_url(mirror["url"], "display.mirror.url")
    elif mirror["enabled"]:
        raise ConfigError("display.mirror.url is required when display.mirror.enabled is true")
    _require_optional_nonempty_str(mirror["key_file"], "display.mirror.key_file")

    return cfg


def load_config(path: str) -> dict[str, Any]:
    """Load and validate JSON configuration from path."""
    expanded = os.path.expanduser(path)
    try:
        with open(expanded, "r", encoding="utf-8") as f:
            raw = json.load(f)
    except OSError as exc:
        raise ConfigError(f"cannot read config file {path!r}: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise ConfigError(f"invalid JSON in config file {path!r}: {exc}") from exc
    return validate_config(raw)


def resolve_api_key(cfg: dict[str, Any], environ: Optional[Mapping[str, str]] = None) -> Optional[str]:
    """Resolve router API key from api_key_env, else api_key_file (stripped), else None."""
    env = os.environ if environ is None else environ
    env_name = cfg.get("api_key_env")
    if env_name:
        val = env.get(env_name)
        if val is not None:
            stripped = val.strip()
            if stripped:
                return stripped
    key_file = cfg.get("api_key_file")
    if key_file:
        val = read_secret_file(key_file)
        return val if val else None
    return None
