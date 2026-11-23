"""Feed and metrics authorization helpers."""

from __future__ import annotations

import hmac
import ipaddress
import json
from typing import Any, Mapping, Optional


def _fallback_is_loopback_addr(addr: str) -> bool:
    if not addr or not isinstance(addr, str):
        return False
    s = addr.strip()
    if s.startswith("[") and "]" in s:
        s = s[1:s.index("]")]
    if "%" in s:
        s = s.split("%", 1)[0]
    try:
        ip = ipaddress.ip_address(s)
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        return ip.ipv4_mapped.is_loopback
    return ip.is_loopback


try:
    from mlx_router.util import is_loopback_addr
except ImportError:
    is_loopback_addr = _fallback_is_loopback_addr


def _header_ci(headers: Optional[Mapping[str, Any]], name: str) -> str:
    if not headers:
        return ""
    val = headers.get(name)
    if val is not None:
        return val if isinstance(val, str) else str(val)
    target = name.lower()
    for k, v in headers.items():
        if isinstance(k, str) and k.lower() == target and v is not None:
            return v if isinstance(v, str) else str(v)
    return ""


def check_api_key(offered: Optional[str], expected: Optional[str]) -> bool:
    """Constant-time API key check; returns False when either value is missing or empty."""
    if not offered or not expected:
        return False
    if not isinstance(offered, str) or not isinstance(expected, str):
        return False
    return hmac.compare_digest(offered.encode("utf-8"), expected.encode("utf-8"))


def feed_allowed(client_addr: str, headers: Optional[Mapping[str, Any]], api_key: Optional[str]) -> bool:
    """Allow loopback callers, or remote callers presenting `api_key` via Bearer or x-api-key."""
    if is_loopback_addr(client_addr):
        return True
    if not api_key:
        return False
    auth = _header_ci(headers, "Authorization")
    bearer = auth[7:].strip() if auth[:7].lower() == "bearer " else ""
    x_api_key = _header_ci(headers, "x-api-key").strip()
    return check_api_key(bearer, api_key) or check_api_key(x_api_key, api_key)


def metrics_for_caller(data: bytes, allowed: bool) -> bytes:
    """Strip `recent_requests` from relayed /metrics.json payloads when caller lacks feed auth."""
    if allowed:
        return data
    try:
        obj = json.loads(data)
    except (ValueError, RecursionError, TypeError):
        return data
    if not isinstance(obj, dict) or "recent_requests" not in obj:
        return data
    obj.pop("recent_requests")
    return json.dumps(obj, separators=(",", ":")).encode("utf-8")
