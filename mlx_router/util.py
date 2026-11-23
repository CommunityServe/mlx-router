"""Small shared stdlib helpers for mlx-router."""
from __future__ import annotations

import ipaddress
import json
import os
import tempfile
from typing import Any, Optional


def is_loopback_addr(addr: Any) -> bool:
    """Return True if addr is an IPv4 127.0.0.0/8, IPv6 ::1, or IPv4-mapped ::ffff:127.0.0.0/8 address."""
    if not isinstance(addr, str):
        return False
    text = addr.strip()
    if not text:
        return False
    if text.startswith("[") and text.endswith("]"):
        text = text[1:-1]
    if "%" in text:
        text = text.split("%", 1)[0]
    try:
        ip = ipaddress.ip_address(text)
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return ip.is_loopback


def int_or_none(value: Any) -> Optional[int]:
    """Convert value to int, returning None for booleans or non-integer values."""
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def read_secret_file(path: Optional[str]) -> Optional[str]:
    """Expand '~' and return stripped contents of path, or None if path is None.

    Raises OSError if the file cannot be read.
    """
    if path is None:
        return None
    expanded = os.path.expanduser(path)
    with open(expanded, "r", encoding="utf-8") as f:
        return f.read().strip()


def atomic_write_json(path: str, data: dict) -> None:
    """Atomically write data as JSON to path (creating parent directories if needed)."""
    expanded = os.path.expanduser(path)
    abs_path = os.path.abspath(expanded)
    parent = os.path.dirname(abs_path) or "."
    os.makedirs(parent, exist_ok=True)
    payload = json.dumps(data, separators=(",", ":"))
    fd, tmp_path = tempfile.mkstemp(prefix=".tmp-", suffix=".json", dir=parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(payload)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, abs_path)
    except BaseException:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


def json_bytes(obj: Any) -> bytes:
    """Serialize obj to compact UTF-8 JSON bytes."""
    return json.dumps(obj, separators=(",", ":")).encode("utf-8")
