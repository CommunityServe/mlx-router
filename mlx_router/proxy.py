"""HTTP proxy, route table, static dashboard serving, display/sampler routing, and streaming relay."""
from __future__ import annotations

import hashlib
import hmac
import http.client
import ipaddress
import json
import os
import posixpath
import socket
import time
import urllib.parse
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Optional

from mlx_router.router import (
    CONNECT_S,
    GENERATION_PATHS,
    is_memory_refusal,
    open_http_connection,
    parse_request as _router_parse_request,
    probe_health,
    fetch_metrics,
)

try:
    from mlx_router.util import int_or_none, is_loopback_addr, json_bytes
except ImportError:
    def int_or_none(val) -> Optional[int]:
        try:
            return int(val)
        except (TypeError, ValueError):
            return None

    def is_loopback_addr(addr: str) -> bool:
        if not addr:
            return False
        s = addr.strip()
        if s.startswith("[") and s.endswith("]"):
            s = s[1:-1]
        if "%" in s:
            s = s.split("%", 1)[0]
        try:
            ip = ipaddress.ip_address(s)
        except ValueError:
            return False
        if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
            return ip.ipv4_mapped.is_loopback
        return ip.is_loopback

    def json_bytes(obj) -> bytes:
        return json.dumps(obj, separators=(",", ":")).encode("utf-8")

try:
    from mlx_router.feed import (
        FEED_DEFAULT_LIMIT,
        FEED_MAX,
        PROMPT_TAIL_CHARS,
        REQUEST_ID_HEADER,
        UsageTail,
        parse_request,
        prompt_tail,
    )
except ImportError:
    FEED_MAX = 1000
    FEED_DEFAULT_LIMIT = 200
    PROMPT_TAIL_CHARS = 500
    REQUEST_ID_HEADER = "X-DS41-Request-Id"
    parse_request = _router_parse_request

    class UsageTail:
        def __init__(self, is_stream: bool) -> None:
            self.is_stream = is_stream
            self.data: Optional[bytearray] = bytearray()

        def feed(self, chunk: bytes) -> None:
            if self.data is None:
                return
            self.data.extend(chunk)
            if self.is_stream:
                del self.data[:-8192]
            elif len(self.data) > 4 * 1024 * 1024:
                self.data = None

        def usage(self) -> Optional[dict]:
            if not self.data:
                return None
            if self.is_stream:
                lines = self.data.decode("utf-8", "ignore").splitlines()
                for line in reversed(lines):
                    if line.startswith("data:"):
                        try:
                            obj = json.loads(line[5:].strip())
                        except (ValueError, RecursionError):
                            continue
                        if isinstance(obj, dict) and isinstance(obj.get("usage"), dict):
                            return obj["usage"]
                return None
            try:
                obj = json.loads(self.data)
            except (ValueError, TypeError, RecursionError):
                return None
            return obj.get("usage") if isinstance(obj, dict) and isinstance(obj.get("usage"), dict) else None

        def refused(self) -> bool:
            if self.data is None:
                return False
            return is_memory_refusal(bytes(self.data), self.is_stream)

    def prompt_tail(req, limit: int = PROMPT_TAIL_CHARS) -> Optional[str]:
        return None

try:
    from mlx_router.auth import check_api_key, feed_allowed, metrics_for_caller
except ImportError:
    def check_api_key(offered: Optional[str], expected: Optional[str]) -> bool:
        if not offered or not expected:
            return False
        return hmac.compare_digest(offered.encode("utf-8"), expected.encode("utf-8"))

    def feed_allowed(client_addr: str, headers, api_key: Optional[str]) -> bool:
        if is_loopback_addr(client_addr):
            return True
        if not api_key:
            return False
        auth = headers.get("Authorization") or ""
        bearer = auth[7:].strip() if auth.lower().startswith("bearer ") else ""
        return check_api_key(bearer, api_key) or check_api_key(headers.get("x-api-key") or "", api_key)

    def metrics_for_caller(data: bytes, allowed: bool) -> bytes:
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


ROUTES = {
    "/": ("GET",),
    "/health": ("GET",),
    "/stats.json": ("GET",),
    "/stats/history.json": ("GET",),
    "/requests.json": ("GET",),
    "/backends.json": ("GET",),
    "/metrics.json": ("GET",),
    "/dashboard": ("GET",),
    "/display/state.json": ("GET",),
    "/display/frame.png": ("GET",),
    "/display/frame.rgb": ("GET",),
    "/display/select": ("POST",),
    "/display/mirror": ("POST",),
    "/layout": ("POST",),
    "/ingest": ("POST",),
    "/cluster/mode": ("POST",),
    "/cluster/lease": ("POST",),
    "/requests/cancel": ("POST",),
}

DISPLAY_PATHS = (
    "/display/state.json",
    "/display/frame.png",
    "/display/frame.rgb",
    "/display/select",
    "/display/mirror",
    "/layout",
    "/ingest",
)

HOP = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
    "host",
    "content-length",
    "x-cache-export",
    "x-session-key",
    "x-ds41-pin-group",
}

CONTENT_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".json": "application/json",
}

BROWSER_GET_PREFIXES = ("/favicon.", "/apple-touch-icon", "/.well-known/")


def is_under(raw_path: str, root: str) -> bool:
    if raw_path.lower().startswith(("http://", "https://")):
        target = urllib.parse.urlsplit(raw_path).path
    else:
        target = raw_path.split("?", 1)[0].split("#", 1)[0]
    collapsed = "/" + urllib.parse.unquote(target).lstrip("/").lower()
    norm = posixpath.normpath(collapsed)
    return any(p == root or p.startswith(root + "/") for p in (collapsed, norm))


def is_cache_path(raw_path: str) -> bool:
    return is_under(raw_path, "/v1/cache")


def is_internal_path(raw_path: str) -> bool:
    return is_under(raw_path, "/v1/internal")


def is_display_path(raw_path: str) -> bool:
    return is_under(raw_path, "/display") or is_under(raw_path, "/layout") or is_under(raw_path, "/ingest")


def is_browser_asset(path: str) -> bool:
    return path in ("/favicon", "/robots.txt", "/dashboard/favicon.ico") or path.startswith(BROWSER_GET_PREFIXES)


class RouterServer(ThreadingHTTPServer):
    """Threaded HTTP server carrying optional router, sampler, display, and tuning attributes."""

    daemon_threads = True
    request_queue_size = 128

    def __init__(
        self,
        server_address,
        RequestHandlerClass=None,
        bind_and_activate: bool = True,
        *,
        router=None,
        sampler=None,
        display=None,
        read_s: Optional[float] = None,
        prompt_tail_chars: Optional[int] = None,
    ) -> None:
        if RequestHandlerClass is None:
            RequestHandlerClass = Handler
        self.router = router
        self.sampler = sampler
        self.display = display
        self.read_s = read_s
        self.prompt_tail_chars = prompt_tail_chars
        super().__init__(server_address, RequestHandlerClass, bind_and_activate=bind_and_activate)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    router = None
    sampler = None
    display = None
    read_s = 3600
    prompt_tail_chars = PROMPT_TAIL_CHARS
    dashboard_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dashboard")

    request_log_state = None
    relay_note = None
    reply_status_sent = False
    session_id = None
    request_id = None
    completed_usage = None
    key_request_exportable = False

    def log_message(self, fmt, *args) -> None:
        pass

    def _cfg_attr(self, name: str):
        val = getattr(self.server, name, None)
        if val is not None:
            return val
        return getattr(type(self), name, None)

    def _router(self):
        return self._cfg_attr("router")

    def _sampler(self):
        return self._cfg_attr("sampler")

    def _display(self):
        return self._cfg_attr("display")

    def _read_s(self) -> float:
        val = self._cfg_attr("read_s")
        return 3600.0 if val is None else float(val)

    def _prompt_tail_chars(self) -> int:
        val = self._cfg_attr("prompt_tail_chars")
        return PROMPT_TAIL_CHARS if val is None else int(val)

    def _drain_small_body(self, is_post: bool) -> None:
        if not is_post:
            return
        if self.headers.get("Transfer-Encoding"):
            self.close_connection = True
            return
        cl = int_or_none(self.headers.get("Content-Length")) or 0
        if 0 < cl <= 65536:
            try:
                self.rfile.read(cl)
            except OSError:
                self.close_connection = True
        elif cl > 65536:
            self.close_connection = True

    def reject_not_found(self, is_post: bool) -> int:
        self._drain_small_body(is_post)
        return self.reply(404, b'{"error":"not found"}', "application/json")

    def reject_method_not_allowed(self, allowed: tuple[str, ...], is_post: bool) -> int:
        self._drain_small_body(is_post)
        return self.reply(
            405,
            b'{"error":"method not allowed"}',
            "application/json",
            extra_headers={"Allow": ", ".join(allowed)},
        )

    def feed_caller(self) -> bool:
        router = self._router()
        api_key = router.api_key if router is not None else None
        return feed_allowed(self.client_address[0], self.headers, api_key)

    def _ingest_key_ok(self, display) -> bool:
        return check_api_key(self.headers.get("X-Api-Key"), display.ingest_key())

    def _read_json_dict(self) -> tuple[Optional[dict], Optional[bytes]]:
        if self.headers.get("Transfer-Encoding"):
            self.close_connection = True
            return None, b'{"error":"chunked body not supported"}'
        cl = int_or_none(self.headers.get("Content-Length"))
        if cl is None or cl <= 0 or cl > 1048576:
            if cl is not None and cl > 1048576:
                self.close_connection = True
            return None, b'{"error":"invalid content length"}'
        try:
            raw = self.rfile.read(cl)
            obj = json.loads(raw)
        except (OSError, ValueError, RecursionError):
            return None, b'{"error":"invalid json"}'
        if not isinstance(obj, dict):
            return None, b'{"error":"expected json object"}'
        return obj, None

    def _serve_dashboard(self, path: str) -> int:
        base_real = os.path.realpath(self._cfg_attr("dashboard_dir"))
        if path in ("/dashboard", "/dashboard/"):
            rel = "index.html"
        else:
            raw_rel = path[len("/dashboard/"):]
            if "\\" in raw_rel or "\x00" in raw_rel:
                return self.reply(404, b'{"error":"not found"}', "application/json")
            rel = urllib.parse.unquote(raw_rel)
            if "\\" in rel or "\x00" in rel or rel.startswith("/"):
                return self.reply(404, b'{"error":"not found"}', "application/json")
            parts = rel.split("/")
            if any(seg in ("", ".", "..") for seg in parts):
                return self.reply(404, b'{"error":"not found"}', "application/json")
        candidate = os.path.realpath(os.path.join(base_real, rel))
        if not candidate.startswith(base_real + os.sep) or not os.path.isfile(candidate):
            if path == "/dashboard/favicon.ico":
                return self.reply(204)
            return self.reply(404, b'{"error":"not found"}', "application/json")
        ext = os.path.splitext(candidate)[1].lower()
        ctype = CONTENT_TYPES.get(ext, "application/octet-stream")
        try:
            with open(candidate, "rb") as f:
                data = f.read()
        except OSError:
            return self.reply(404, b'{"error":"not found"}', "application/json")
        return self.reply(200, data, ctype)

    def _handle_display_get(self, path: str, query: dict) -> int:
        display = self._display()
        if display is None:
            return self.reject_not_found(False)
        if path == "/display/state.json":
            return self.reply(200, json_bytes(display.state(private=self.feed_caller())), "application/json")
        if path == "/display/frame.png":
            layout = query.get("layout", [None])[0] or None
            try:
                data = display.frame_png(layout) if layout is not None else display.frame_png()
            except ValueError as e:
                return self.reply(400, json_bytes({"error": str(e)}), "application/json")
            return self.reply(200, data, "image/png")
        if path == "/display/frame.rgb":
            layout = query.get("layout", [None])[0] or None
            try:
                data = display.frame_rgb(layout) if layout is not None else display.frame_rgb()
            except ValueError as e:
                return self.reply(400, json_bytes({"error": str(e)}), "application/json")
            return self.reply(200, data, "application/octet-stream")
        if path in ROUTES:
            return self.reject_method_not_allowed(ROUTES[path], False)
        return self.reject_not_found(False)

    def _handle_display_post(self, path: str) -> int:
        display = self._display()
        if display is None:
            return self.reject_not_found(True)
        if path in ("/display/select", "/layout"):
            if path == "/display/select":
                authorized = self.feed_caller() or self._ingest_key_ok(display)
            else:
                authorized = self._ingest_key_ok(display)
            if not authorized:
                self._drain_small_body(True)
                return self.reply(401, b'{"error":"unauthorized"}', "application/json")
            payload, err = self._read_json_dict()
            if err is not None:
                return self.reply(400, err, "application/json")
            layout = payload.get("layout")
            if not isinstance(layout, str):
                return self.reply(400, b'{"error":"expected string layout"}', "application/json")
            try:
                res = display.select(layout)
            except ValueError as e:
                return self.reply(400, json_bytes({"error": str(e)}), "application/json")
            return self.reply(200, json_bytes(res), "application/json")
        if path == "/display/mirror":
            if not self.feed_caller():
                self._drain_small_body(True)
                return self.reply(401, b'{"error":"unauthorized"}', "application/json")
            payload, err = self._read_json_dict()
            if err is not None:
                return self.reply(400, err, "application/json")
            enabled = payload.get("enabled")
            if type(enabled) is not bool:
                return self.reply(400, b'{"error":"expected boolean enabled"}', "application/json")
            try:
                res = display.set_mirror(enabled)
            except ValueError as e:
                return self.reply(400, json_bytes({"error": str(e)}), "application/json")
            return self.reply(200, json_bytes(res), "application/json")
        if path == "/ingest":
            if not self._ingest_key_ok(display):
                self._drain_small_body(True)
                return self.reply(401, b'{"error":"unauthorized"}', "application/json")
            payload, err = self._read_json_dict()
            if err is not None:
                return self.reply(400, err, "application/json")
            try:
                display.ingest(payload)
            except ValueError as e:
                return self.reply(400, json_bytes({"error": str(e)}), "application/json")
            return self.reply(200, b'{"ok":true}', "application/json")
        if path in ROUTES:
            return self.reject_method_not_allowed(ROUTES[path], True)
        return self.reject_not_found(True)

    def _reject_unknown_pin(self, pin_group: Optional[str], key: Optional[str], bytes_in: int) -> bool:
        router = self._router()
        if not pin_group or pin_group in {b.name for b in router.backends}:
            return False
        sent = self.reply(400, json_bytes({"error": "unknown pinned group"}), "application/json")
        self.request_log_state["reason"] = "unknown pinned group"
        dur_ms = (time.time() - self.request_log_state["ts_start"]) * 1000.0
        self.write_request_log(
            key, None, 400 if self.reply_status_sent else None, True, None, dur_ms, bytes_in, sent, False, None
        )
        return True

    def do_GET(self):
        if is_cache_path(self.path) or is_internal_path(self.path):
            return self.reject_not_found(False)
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path
        query = urllib.parse.parse_qs(parsed.query)
        if is_display_path(path):
            return self._handle_display_get(path, query)
        if path == "/":
            return self.reply(302, b"", extra_headers={"Location": "/dashboard"})
        if path == "/health":
            return self.health()
        if path == "/stats.json":
            return self.reply(200, json_bytes(self._router().stats()), "application/json")
        if path == "/stats/history.json":
            if not self.feed_caller():
                return self.reply(
                    401,
                    b'{"error":"/stats/history.json needs the router API key (Authorization: Bearer or x-api-key)"}',
                    "application/json",
                )
            return self.reply(
                503,
                b'{"error":"stats store unavailable"}',
                "application/json",
            )
        if path == "/requests.json":
            if not self.feed_caller():
                return self.reply(
                    401,
                    b'{"error":"/requests.json needs the router API key (Authorization: Bearer or x-api-key)"}',
                    "application/json",
                )
            return self.reply(
                200,
                json_bytes(self._router().requests_report(self.feed_limit(query))),
                "application/json",
            )
        if path == "/backends.json":
            sampler = self._sampler()
            if sampler is None:
                return self.reply(503, b'{"error":"sampler unavailable"}', "application/json")
            return self.reply(200, json_bytes(sampler.snapshot()), "application/json")
        if path == "/dashboard" or path.startswith("/dashboard/"):
            return self._serve_dashboard(path)
        if is_browser_asset(path):
            return self.reply(204)
        node = query.get("node", [None])[0]
        if path == "/metrics.json" and node:
            return self.node_metrics(node)
        if path in ROUTES and "GET" not in ROUTES[path]:
            return self.reject_method_not_allowed(ROUTES[path], False)

        self.begin_request_state()
        try:
            pin_group = self.headers.get("X-DS41-Pin-Group")
            if self._reject_unknown_pin(pin_group, None, 0):
                return
            self.forward(b"", None, pin_group=pin_group)
        finally:
            self.end_request_state()

    def do_POST(self):
        if is_cache_path(self.path) or is_internal_path(self.path):
            return self.reject_not_found(True)
        path = urllib.parse.urlsplit(self.path).path
        if is_display_path(path):
            return self._handle_display_post(path)
        if path == "/cluster/mode":
            self._drain_small_body(True)
            if not self.feed_caller():
                return self.reply(401, b'{"error":"unauthorized"}', "application/json")
            return self.reply(404, b'{"error":"cluster switcher not enabled"}', "application/json")
        if path == "/requests/cancel":
            self._drain_small_body(True)
            if not self.feed_caller():
                return self.reply(401, b'{"error":"unauthorized"}', "application/json")
            return self.reply(
                501,
                b'{"error":"request cancellation is only supported by Rust mlx-router"}',
                "application/json",
            )
        if path in ROUTES and "POST" not in ROUTES[path]:
            return self.reject_method_not_allowed(ROUTES[path], True)

        if self.headers.get("Transfer-Encoding"):
            self.close_connection = True
            return self.reply(400, b'{"error":"chunked request body not supported"}', "application/json")
        raw_cl = self.headers.get("Content-Length")
        cl = 0 if raw_cl is None else int_or_none(raw_cl)
        if cl is None or cl < 0:
            self.close_connection = True
            return self.reply(400, b'{"error":"invalid content length"}', "application/json")

        router = self._router()
        self.begin_request_state()
        try:
            body = self.rfile.read(cl) if cl > 0 else b""
            key, messages, req = parse_request(body)
            tail_limit = self._prompt_tail_chars()
            try:
                tail = prompt_tail(req, limit=tail_limit)
            except TypeError:
                tail = prompt_tail(req)
            self.request_log_state["prompt_tail"] = tail
            router.feed.update(self.request_id, prompt_tail=tail)
            pin_group = self.headers.get("X-DS41-Pin-Group")
            if self._reject_unknown_pin(pin_group, key, len(body)):
                return
            self.request_log_state["key"] = key
            if key is not None:
                router.feed.update(self.request_id, key=hashlib.sha256(key.encode()).hexdigest()[:16])
            self.forward(body, key, messages, pin_group=pin_group)
        finally:
            self.end_request_state()

    def feed_limit(self, query: dict) -> int:
        raw = query.get("limit", [None])[0]
        limit = int_or_none(raw)
        return FEED_DEFAULT_LIMIT if limit is None else max(0, min(FEED_MAX, limit))

    def begin_request_state(self) -> None:
        router = self._router()
        rid = self.request_id = uuid.uuid4().hex[:16]
        ts_start = time.time()
        self.request_log_state = {
            "id": rid,
            "ts_start": ts_start,
            "inflight": router.inflight_snapshot(),
            "moved_from": None,
        }
        router.feed.begin(
            rid,
            {
                "id": rid,
                "ts_start": ts_start,
                "method": self.command,
                "path": self.path.split("?", 1)[0],
                "group": None,
                "key": None,
                "client": self.client_address[0],
                "ua": (self.headers.get("User-Agent") or "")[:64],
            },
        )

    def end_request_state(self) -> None:
        router = self._router()
        if self.request_id is not None and router is not None:
            router.feed.end(self.request_id)
        self.request_log_state = None
        self.request_id = None

    def node_metrics(self, node: str) -> int:
        router = self._router()
        b = router.backend_by_box(node)
        if b is None:
            return self.reply(404, json_bytes({"error": "unknown node", "node": node}), "application/json")
        status, data, ctype = fetch_metrics(b, router.api_key)
        if status == 502:
            return self.reply(503, json_bytes({"error": "down", "node": node}), "application/json")
        return self.reply(status, metrics_for_caller(data, self.feed_caller()), ctype)

    def health(self) -> int:
        router = self._router()
        probe_fn = probe_health if router.probe is probe_health else router.probe
        for b in router.backends:
            ok = probe_fn(b, timeout=3.0) if probe_fn is probe_health else probe_fn(b)
            if ok:
                return self.reply(200, b'{"status":"ok"}', "application/json")
        return self.reply(503, b'{"status":"no backend"}', "application/json")

    def write_request_log(self, key, backend, status, is_error, ttfb_ms, dur_ms, bytes_in, bytes_out, cut, note) -> None:
        router = self._router()
        state = self.request_log_state
        if state is None or router is None:
            return
        request_log = getattr(router, "request_log", None)
        key = key if key is not None else state.get("key")
        note = note or {}
        tail = note.get("tail")
        usage = tail.usage() if tail is not None else None
        if note and not note.get("headers_sent"):
            status = None
        entry = {
            "id": state["id"],
            "method": self.command,
            "client": self.client_address[0],
            "ua": (self.headers.get("User-Agent") or "")[:64],
            "ts_start": state["ts_start"],
            "ts_end": time.time(),
            "ttfb_ms": ttfb_ms,
            "dur_ms": dur_ms,
            "status": status,
            "error": bool(is_error),
            "cut": bool(cut),
            "client_gone": bool(note.get("client_gone")),
            "bytes_in": bytes_in,
            "bytes_out": bytes_out,
            "path": self.path.split("?", 1)[0],
            "key": hashlib.sha256(key.encode()).hexdigest()[:16] if key is not None else None,
            "group": backend.name if backend is not None else None,
            "moved_from": state["moved_from"],
            "inflight": state["inflight"],
        }
        if note.get("refused"):
            entry["refused"] = True
        if "reason" in state:
            entry["reason"] = state["reason"]
        if usage is not None:
            entry["prompt_tokens"] = usage.get("prompt_tokens")
            details = usage.get("prompt_tokens_details")
            entry["cached_tokens"] = details.get("cached_tokens") if isinstance(details, dict) else None
            entry["completion_tokens"] = usage.get("completion_tokens")
        router.feed.finish(state["id"], dict(entry, prompt_tail=state.get("prompt_tail")))
        if request_log is not None and self.command == "POST":
            request_log.write(entry)

    def forward(self, body: bytes, key: Optional[str], messages=None, pin_group: Optional[str] = None) -> None:
        router = self._router()
        path = self.path.split("?", 1)[0]
        is_chat = self.command == "POST" and path == "/v1/chat/completions"
        is_generation = self.command == "POST" and path in GENERATION_PATHS
        self.key_request_exportable = is_chat
        self.session_id = key
        if is_chat and key is not None and messages:
            from mlx_router.router import chat_cache_variant

            self.session_id = router.assign_session(key, messages, chat_cache_variant(body))

        t0 = router.clock()
        skip: set[str] = set()
        state = self.request_log_state
        sticky_prev = None
        first_route = True
        self._last_refusal = None

        while True:
            b, prev = router.pick(key, skip=skip, strict_live=self._last_refusal is not None, pin_group=pin_group)
            if first_route:
                sticky_prev = prev
                first_route = False
            if state is not None and state["moved_from"] is None and sticky_prev is not None and b is not None and sticky_prev is not b:
                state["moved_from"] = sticky_prev.name
            if b is None:
                if self._last_refusal is not None:
                    router.restore_after_all_refused(key, sticky_prev)
                    if state is not None:
                        state["moved_from"] = None
                    rb, rhdrs, rbody = self._last_refusal
                    router.proxied(rb)
                    router.status(rb, 400)
                    ttfb_ms, sent, client_gone = self.send_buffered(rb, 400, rhdrs, rbody, t0)
                    dur_ms = (router.clock() - t0) * 1000.0
                    router.record(rb, True, ttfb_ms, dur_ms, len(body), sent)
                    if state is not None:
                        tail = UsageTail(False)
                        tail.feed(rbody)
                        self.write_request_log(
                            key, rb, 400, True, ttfb_ms, dur_ms, len(body), sent, False,
                            {"tail": tail, "headers_sent": self.reply_status_sent, "client_gone": client_gone, "refused": True},
                        )
                    return

                refused_backend = None
                sent = self.reply(
                    503,
                    b'{"error":"no backend reachable"}',
                    "application/json",
                    retry_after=1 if is_generation else None,
                )
                dur_ms = (router.clock() - t0) * 1000.0
                router.record(refused_backend, True, None, dur_ms, len(body), sent)
                if state is not None:
                    self.write_request_log(
                        key, refused_backend, 503 if self.reply_status_sent else None, True,
                        None, dur_ms, len(body), sent, False, None,
                    )
                return

            try:
                self.completed_usage = None
                served = self.attempt(b, body, t0, skip, key=key)
            finally:
                router.done(b)
            if self.completed_usage is not None:
                router.record_key_usage(*self.completed_usage)
            if served:
                return

    def attempt(self, b, body: bytes, t0: float, skip: set[str], key: Optional[str] = None) -> bool:
        """Forward to one backend. Returns True if client got an answer, False to try next backend."""
        router = self._router()
        conn = open_http_connection(b, CONNECT_S)
        try:
            try:
                conn.connect()
            except OSError:
                router.failed(b)
                skip.add(b.name)
                return False

            conn.sock.settimeout(self._read_s())
            try:
                headers = {k: v for k, v in self.headers.items() if k.lower() not in HOP}
                lower_keys = {k.lower() for k in headers}
                if "authorization" not in lower_keys and "x-api-key" not in lower_keys:
                    if router.api_key and is_loopback_addr(self.client_address[0]):
                        headers["Authorization"] = f"Bearer {router.api_key}"
                if key is not None and self.key_request_exportable:
                    headers["X-Session-Key"] = self.session_id or key
                headers = {k: v for k, v in headers.items() if k.lower() != REQUEST_ID_HEADER.lower()}
                if self.request_id is not None:
                    headers[REQUEST_ID_HEADER] = self.request_id
                    router.feed.update(self.request_id, group=b.name)
                conn.request(self.command, self.path, body=body or None, headers=headers)
                if "X-Session-Key" in headers and key is not None:
                    router.tag_sent(key, headers["X-Session-Key"])
                resp = conn.getresponse()
            except (OSError, http.client.HTTPException) as e:
                code = 504 if isinstance(e, socket.timeout) else 502
                err = json_bytes({"error": f"group {b.name}: {e!r}"})
                router.status(b, code)
                sent = 0
                try:
                    sent = self.reply(code, err, "application/json")
                finally:
                    dur_ms = (router.clock() - t0) * 1000.0
                    router.record(b, True, None, dur_ms, len(body), sent)
                    if self.request_log_state is not None:
                        self.write_request_log(
                            key, b, code if self.reply_status_sent else None, True,
                            None, dur_ms, len(body), sent, False, None,
                        )
                return True

            if resp.status == 400:
                try:
                    raw = resp.read()
                except (OSError, http.client.HTTPException):
                    raw = None
                if raw is not None and not resp.length and is_memory_refusal(raw):
                    router.refused(b)
                    self._last_refusal = (b, resp.getheaders(), raw)
                    skip.add(b.name)
                    return False
                if raw is None or resp.length:
                    router.proxied(b)
                    router.status(b, 400)
                    router.cut(b)
                    self.close_connection = True
                    dur_ms = (router.clock() - t0) * 1000.0
                    router.record(b, True, None, dur_ms, len(body), 0)
                    if self.request_log_state is not None:
                        self.write_request_log(
                            key, b, None, True, None, dur_ms, len(body), 0, True,
                            {"headers_sent": False, "client_gone": False},
                        )
                    return True
                router.proxied(b)
                router.status(b, 400)
                ttfb_ms, bytes_out, client_gone = self.send_buffered(b, 400, resp.getheaders(), raw, t0)
                dur_ms = (router.clock() - t0) * 1000.0
                router.record(b, True, ttfb_ms, dur_ms, len(body), bytes_out)
                if self.request_log_state is not None:
                    tail = UsageTail(False)
                    tail.feed(raw)
                    self.write_request_log(
                        key, b, 400, True, ttfb_ms, dur_ms, len(body), bytes_out, False,
                        {"tail": tail, "headers_sent": self.reply_status_sent, "client_gone": client_gone},
                    )
                return True

            router.proxied(b)
            router.status(b, resp.status)
            ttfb_ms = None
            bytes_out = 0
            was_cut = False
            self.relay_note = None
            try:
                ttfb_ms, bytes_out, was_cut = self.relay(b, resp, t0)
                tail = self.relay_note.get("tail") if self.relay_note else None
                if key is not None and tail is not None:
                    self.completed_usage = (key, b.name, tail.usage())
                if resp.status == 200 and tail is not None and tail.is_stream and tail.refused():
                    self.relay_note["refused"] = True
                    router.refused(b)
                    router.rehome_after_refusal(key, b)
                elif 200 <= resp.status < 300 and not was_cut and key is not None:
                    router.clear_refusals(key)
            finally:
                dur_ms = (router.clock() - t0) * 1000.0
                is_err = resp.status >= 400 or was_cut or bool(self.relay_note and self.relay_note.get("refused"))
                router.record(b, is_err, ttfb_ms, dur_ms, len(body), bytes_out)
                if self.request_log_state is not None:
                    self.write_request_log(
                        key, b, resp.status, is_err, ttfb_ms, dur_ms, len(body), bytes_out, was_cut, self.relay_note
                    )
            return True
        finally:
            conn.close()

    def send_buffered(self, b, status: int, hdrs, data: bytes, t0: float) -> tuple[Optional[float], int, bool]:
        router = self._router()
        self.reply_status_sent = False
        try:
            self.send_response(status)
            for k, v in hdrs:
                if k.lower() not in HOP:
                    self.send_header(k, v)
            self.send_header("X-DS41-Group", b.name)
            self.send_header("Content-Length", str(len(data)))
            if self.close_connection:
                self.send_header("Connection", "close")
            self.end_headers()
            self.reply_status_sent = True
            if data:
                self.wfile.write(data)
            self.wfile.flush()
            return (router.clock() - t0) * 1000.0, len(data), False
        except OSError:
            self.close_connection = True
            return None, 0, True

    def relay(self, b, resp, t0: float) -> tuple[Optional[float], int, bool]:
        router = self._router()
        note = self.relay_note = {"tail": None, "headers_sent": False, "client_gone": False}
        try:
            self.send_response(resp.status)
            for k, v in resp.getheaders():
                if k.lower() not in HOP:
                    self.send_header(k, v)
            self.send_header("X-DS41-Group", b.name)
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
        except OSError:
            self.close_connection = True
            note["client_gone"] = True
            return None, 0, False
        note["headers_sent"] = True
        ttfb_ms = None
        bytes_out = 0
        is_stream = "text/event-stream" in (resp.getheader("Content-Type") or "").lower()
        tail = note["tail"] = UsageTail(is_stream)
        while True:
            try:
                chunk = resp.read1(65536)
            except (OSError, http.client.HTTPException):
                chunk = None
            if not chunk:
                break
            try:
                self.wfile.write(b"%x\r\n%s\r\n" % (len(chunk), chunk))
                self.wfile.flush()
            except OSError:
                self.close_connection = True
                note["client_gone"] = True
                return ttfb_ms, bytes_out, False
            if ttfb_ms is None:
                ttfb_ms = (router.clock() - t0) * 1000.0
            bytes_out += len(chunk)
            tail.feed(chunk)
        if chunk is None or resp.length:
            router.cut(b)
            self.close_connection = True
            return ttfb_ms, bytes_out, True
        try:
            self.wfile.write(b"0\r\n\r\n")
            self.wfile.flush()
        except OSError:
            self.close_connection = True
            note["client_gone"] = True
            return ttfb_ms, bytes_out, False
        if ttfb_ms is None:
            ttfb_ms = (router.clock() - t0) * 1000.0
        return ttfb_ms, bytes_out, False

    def reply(
        self,
        status: int,
        data: bytes = b"",
        ctype: Optional[str] = None,
        retry_after: Optional[int] = None,
        extra_headers: Optional[dict[str, str]] = None,
    ) -> int:
        self.reply_status_sent = False
        try:
            self.send_response(status)
            if ctype:
                self.send_header("Content-Type", ctype)
            if retry_after is not None:
                self.send_header("Retry-After", str(retry_after))
            if extra_headers:
                for hk, hv in extra_headers.items():
                    self.send_header(hk, hv)
            if status != 204:
                self.send_header("Content-Length", str(len(data)))
            if self.close_connection:
                self.send_header("Connection", "close")
            self.end_headers()
            self.reply_status_sent = True
            if data:
                self.wfile.write(data)
            self.wfile.flush()
            return len(data)
        except OSError:
            self.close_connection = True
            return 0
