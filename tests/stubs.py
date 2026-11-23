"""Test HTTP stubs for mlx-serve backends and pixoticker frame relay."""
from __future__ import annotations

import copy
import json
import socket
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Optional

_GUARD_REFUSAL_MSG = (
    "This prompt (1000 tokens) does not fit in GPU memory even after freeing the prefix cache: "
    "it requires ~8000MB GPU memory but only ~4000MB is available."
)


class _CaseInsensitiveDict(dict):
    """Dict subclass preserving key iteration while supporting case-insensitive lookups."""

    def __init__(self, items):
        super().__init__(items)
        self._lower = {k.lower(): v for k, v in items}

    def __contains__(self, key: object) -> bool:
        return isinstance(key, str) and key.lower() in self._lower

    def __getitem__(self, key: str) -> Any:
        if isinstance(key, str) and key.lower() in self._lower:
            return self._lower[key.lower()]
        raise KeyError(key)

    def get(self, key: str, default: Any = None) -> Any:
        if isinstance(key, str):
            return self._lower.get(key.lower(), default)
        return default


def _default_metrics_payload() -> dict[str, Any]:
    return {
        "gauges": {
            "process_start_time_seconds": time.time(),
            "generation_tokens_live": 0,
            "prefill_tokens_live": 0,
            "requests_running": 0,
            "requests_waiting": 0,
            "requests_prefilling": 0,
            "memory_mb": 1024.0,
            "gpu_utilization_pct": 0.0,
        },
        "counters": {
            "generation_tokens_total": 0,
            "prefill_tokens_total": 0,
            "prefix_cache_hits_total": 0,
            "prefix_cache_queries_total": 0,
            "requests_total": 0,
        },
        "histograms": {
            "decode_time_seconds": {"buckets": [{"le": "+Inf", "count": 0}], "sum": 0.0, "count": 0},
            "prefill_time_seconds": {"buckets": [{"le": "+Inf", "count": 0}], "sum": 0.0, "count": 0},
            "time_to_first_token_ms": {
                "buckets": [
                    {"le": 10.0, "count": 0},
                    {"le": 50.0, "count": 0},
                    {"le": 100.0, "count": 0},
                    {"le": 500.0, "count": 0},
                    {"le": "+Inf", "count": 0},
                ],
                "sum": 0.0,
                "count": 0,
            },
        },
        "sessions": [],
        "recent_requests": [],
    }


def _extract_prompt_tail(req: dict[str, Any], limit: int = 200) -> str:
    messages = req.get("messages")
    if isinstance(messages, list) and messages:
        last = messages[-1]
        if isinstance(last, dict):
            content = last.get("content", "")
            if isinstance(content, str):
                return content[-limit:]
    prompt = req.get("prompt")
    if isinstance(prompt, str):
        return prompt[-limit:]
    return ""


class _ThreadedStubHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class StubBackend:
    """Configurable threaded HTTP stub mimicking mlx-serve."""

    def __init__(
        self,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
        healthy: bool = True,
        status_override: Optional[int] = None,
        delay_s: float = 0.0,
        memory_refusal: bool = False,
        stream_memory_refusal: bool = False,
        cut_after_bytes: Optional[int] = None,
        auth_key: Optional[str] = None,
        recent_requests: Optional[list[dict[str, Any]]] = None,
        metrics_payload: Optional[dict[str, Any]] = None,
        record_recent: bool = True,
    ) -> None:
        self.healthy = healthy
        self.status_override = status_override
        self.delay_s = delay_s
        self.memory_refusal = memory_refusal
        self.stream_memory_refusal = stream_memory_refusal
        self.cut_after_bytes = cut_after_bytes
        self.auth_key = auth_key
        self.metrics_payload = (
            copy.deepcopy(metrics_payload) if metrics_payload is not None else _default_metrics_payload()
        )
        if recent_requests is not None:
            self.recent_requests = list(recent_requests)
        else:
            self.recent_requests = list(self.metrics_payload.get("recent_requests", []))
        self.record_recent = record_recent
        self.requests: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        self._bind_host = host
        self._bind_port = port
        self._httpd: Optional[_ThreadedStubHTTPServer] = None
        self._thread: Optional[threading.Thread] = None

    @property
    def host(self) -> str:
        if self._httpd is not None:
            return self._httpd.server_address[0]
        return self._bind_host

    @property
    def port(self) -> int:
        if self._httpd is not None:
            return self._httpd.server_address[1]
        return self._bind_port

    @property
    def url(self) -> str:
        return f"http://{self.host}:{self.port}"

    def start(self) -> "StubBackend":
        if self._httpd is not None:
            return self
        stub = self

        class _Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt, *args):
                pass

            def _send_bytes(self, status: int, content_type: str, data: bytes) -> None:
                self.close_connection = True
                if stub.cut_after_bytes is not None:
                    n = max(0, stub.cut_after_bytes)
                    advertised = max(len(data), n + 64)
                    self.send_response(status)
                    self.send_header("Content-Type", content_type)
                    self.send_header("Content-Length", str(advertised))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    if n > 0:
                        self.wfile.write(data[:n])
                    self.wfile.flush()
                    try:
                        self.connection.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    self.connection.close()
                    return
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Connection", "close")
                self.end_headers()
                if data:
                    self.wfile.write(data)
                self.wfile.flush()

            def _send_json(self, status: int, obj: Any) -> None:
                self._send_bytes(status, "application/json", json.dumps(obj).encode("utf-8"))

            def _authorized(self) -> bool:
                if not stub.auth_key:
                    return True
                auth = self.headers.get("Authorization") or ""
                bearer = auth[7:].strip() if auth.lower().startswith("bearer ") else ""
                x_key = self.headers.get("X-Api-Key") or ""
                if bearer == stub.auth_key or x_key == stub.auth_key:
                    return True
                self._send_json(401, {"error": {"message": "unauthorized", "type": "authentication_error"}})
                return False

            def _record_request(self, body: bytes) -> _CaseInsensitiveDict:
                hdrs = _CaseInsensitiveDict(self.headers.items())
                with stub._lock:
                    stub.requests.append(
                        {
                            "method": self.command,
                            "path": self.path,
                            "headers": hdrs,
                            "body": body,
                        }
                    )
                return hdrs

            def _handle(self) -> None:
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length) if length > 0 else b""
                hdrs = self._record_request(body)
                if stub.delay_s > 0:
                    time.sleep(stub.delay_s)

                parsed_path = urllib.parse.urlsplit(self.path).path

                if stub.status_override is not None:
                    self._send_json(
                        stub.status_override,
                        {"error": {"message": f"status override {stub.status_override}"}},
                    )
                    return

                if parsed_path == "/health":
                    if stub.healthy:
                        self._send_json(200, {"status": "ok"})
                    else:
                        self._send_json(503, {"status": "unhealthy"})
                    return

                if not self._authorized():
                    return

                if parsed_path == "/v1/models":
                    self._send_json(
                        200,
                        {"object": "list", "data": [{"id": "stub-model", "object": "model"}]},
                    )
                    return

                if parsed_path == "/metrics.json":
                    with stub._lock:
                        payload = copy.deepcopy(stub.metrics_payload)
                        if "recent_requests" in payload:
                            payload["recent_requests"] = list(stub.recent_requests)
                    self._send_json(200, payload)
                    return

                if self.command == "POST" and parsed_path in (
                    "/v1/chat/completions",
                    "/v1/completions",
                    "/v1/messages",
                ):
                    try:
                        req = json.loads(body.decode("utf-8")) if body else {}
                    except (ValueError, UnicodeDecodeError):
                        req = {}
                    if not isinstance(req, dict):
                        req = {}
                    is_stream = bool(req.get("stream"))
                    req_id = hdrs.get("X-DS41-Request-Id")

                    if stub.record_recent:
                        with stub._lock:
                            stub.recent_requests.append(
                                {
                                    "id": f"srv-{len(stub.recent_requests) + 1}",
                                    "ts_end": time.time(),
                                    "path": parsed_path,
                                    "stream": is_stream,
                                    "outcome": "error" if stub.memory_refusal else "success",
                                    "router_id": req_id,
                                    "prompt_tokens": 12,
                                    "cached_tokens": 4,
                                    "generation_tokens": 8,
                                    "ttft_ms": 10.0,
                                    "dur_ms": 20.0,
                                    "client": self.client_address[0],
                                    "peer": self.client_address[0],
                                    "prompt_tail": _extract_prompt_tail(req),
                                }
                            )

                    if stub.memory_refusal:
                        self._send_json(
                            400,
                            {
                                "error": {
                                    "message": _GUARD_REFUSAL_MSG,
                                    "type": "invalid_request_error",
                                    "reason": "memory_refused",
                                }
                            },
                        )
                        return

                    usage = {
                        "prompt_tokens": 12,
                        "prompt_tokens_details": {"cached_tokens": 4},
                        "completion_tokens": 8,
                        "total_tokens": 20,
                    }

                    if is_stream:
                        if stub.stream_memory_refusal:
                            frames = [
                                b'data: {"choices":[{"index":0,"delta":{"role":"assistant"}}]}\n\n',
                                (
                                    b'event: error\ndata: {"error":{"message":"prefill declined",'
                                    b'"type":"invalid_request_error","reason":"memory_refused"}}\n\n'
                                ),
                            ]
                            self._send_bytes(200, "text/event-stream", b"".join(frames))
                            return
                        if parsed_path == "/v1/messages":
                            frames = [
                                (
                                    b'event: message_start\ndata: {"type":"message_start","message":'
                                    b'{"id":"msg-stub","role":"assistant","usage":{"input_tokens":12,"cache_read_input_tokens":4}}}\n\n'
                                ),
                                (
                                    b'event: content_block_delta\ndata: {"type":"content_block_delta",'
                                    b'"delta":{"type":"text_delta","text":"hello"}}\n\n'
                                ),
                                (
                                    b'event: message_delta\ndata: {"type":"message_delta","delta":{"stop_reason":"end_turn"},'
                                    b'"usage":{"output_tokens":8}}\n\n'
                                ),
                                b"data: [DONE]\n\n",
                            ]
                        elif parsed_path == "/v1/completions":
                            frames = [
                                b'data: {"id":"cmpl-stub","object":"text_completion","choices":[{"index":0,"text":"hello"}]}\n\n',
                                (
                                    b"data: "
                                    + json.dumps(
                                        {
                                            "id": "cmpl-stub",
                                            "object": "text_completion",
                                            "choices": [],
                                            "usage": usage,
                                        }
                                    ).encode("utf-8")
                                    + b"\n\n"
                                ),
                                b"data: [DONE]\n\n",
                            ]
                        else:
                            frames = [
                                b'data: {"id":"chatcmpl-stub","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":"hello"}}]}\n\n',
                                (
                                    b"data: "
                                    + json.dumps(
                                        {
                                            "id": "chatcmpl-stub",
                                            "object": "chat.completion.chunk",
                                            "choices": [],
                                            "usage": usage,
                                        }
                                    ).encode("utf-8")
                                    + b"\n\n"
                                ),
                                b"data: [DONE]\n\n",
                            ]
                        self._send_bytes(200, "text/event-stream", b"".join(frames))
                        return

                    if parsed_path == "/v1/messages":
                        self._send_json(
                            200,
                            {
                                "id": "msg-stub",
                                "type": "message",
                                "role": "assistant",
                                "content": [{"type": "text", "text": "hello"}],
                                "usage": {
                                    "input_tokens": 12,
                                    "cache_read_input_tokens": 4,
                                    "output_tokens": 8,
                                },
                            },
                        )
                        return

                    if parsed_path == "/v1/completions":
                        self._send_json(
                            200,
                            {
                                "id": "cmpl-stub",
                                "object": "text_completion",
                                "choices": [{"index": 0, "text": "hello", "finish_reason": "stop"}],
                                "usage": usage,
                            },
                        )
                        return

                    self._send_json(
                        200,
                        {
                            "id": "chatcmpl-stub",
                            "object": "chat.completion",
                            "choices": [
                                {"index": 0, "message": {"role": "assistant", "content": "hello"}, "finish_reason": "stop"}
                            ],
                            "usage": usage,
                        },
                    )
                    return

                self._send_json(404, {"error": {"message": f"unknown path {parsed_path}"}})

            def do_GET(self):
                self._handle()

            def do_POST(self):
                self._handle()

        self._httpd = _ThreadedStubHTTPServer((self._bind_host, self._bind_port), _Handler)
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._thread.start()
        return self

    def stop(self) -> None:
        if self._httpd is not None:
            self._httpd.shutdown()
            self._httpd.server_close()
            self._httpd = None
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None

    def __enter__(self) -> "StubBackend":
        return self.start()

    def __exit__(self, exc_type, exc, tb) -> None:
        self.stop()


class StubRelay:
    """Configurable threaded HTTP stub mimicking a pixoticker frame relay."""

    def __init__(
        self,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
        required_key: Optional[str] = None,
        status_override: Optional[int] = None,
        redirect_to: Optional[str] = None,
    ) -> None:
        self.required_key = required_key
        self.status_override = status_override
        self.redirect_to = redirect_to
        self.frames: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        self._bind_host = host
        self._bind_port = port
        self._httpd: Optional[_ThreadedStubHTTPServer] = None
        self._thread: Optional[threading.Thread] = None

    @property
    def host(self) -> str:
        if self._httpd is not None:
            return self._httpd.server_address[0]
        return self._bind_host

    @property
    def port(self) -> int:
        if self._httpd is not None:
            return self._httpd.server_address[1]
        return self._bind_port

    @property
    def url(self) -> str:
        return f"http://{self.host}:{self.port}"

    def start(self) -> "StubRelay":
        if self._httpd is not None:
            return self
        relay = self

        class _RelayHandler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt, *args):
                pass

            def _send_json(self, status: int, obj: Any, extra_headers: Optional[dict[str, str]] = None) -> None:
                data = json.dumps(obj).encode("utf-8")
                self.close_connection = True
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Connection", "close")
                if extra_headers:
                    for k, v in extra_headers.items():
                        self.send_header(k, v)
                self.end_headers()
                self.wfile.write(data)
                self.wfile.flush()

            def do_POST(self):
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length) if length > 0 else b""
                parsed = urllib.parse.urlsplit(self.path)

                if relay.redirect_to is not None:
                    self._send_json(302, {"redirect": relay.redirect_to}, {"Location": relay.redirect_to})
                    return

                if relay.status_override is not None:
                    self._send_json(relay.status_override, {"error": f"status override {relay.status_override}"})
                    return

                if parsed.path != "/frame":
                    self._send_json(404, {"error": "not found"})
                    return

                if relay.required_key is not None:
                    offered = self.headers.get("X-Api-Key") or ""
                    if offered != relay.required_key:
                        self._send_json(401, {"error": "unauthorized"})
                        return

                qs = urllib.parse.parse_qs(parsed.query)
                if qs.get("fmt") != ["888"]:
                    self._send_json(400, {"error": "expected fmt=888"})
                    return

                hdrs = _CaseInsensitiveDict(self.headers.items())
                with relay._lock:
                    relay.frames.append(
                        {
                            "path": parsed.path,
                            "query": parsed.query,
                            "headers": hdrs,
                            "body": body,
                        }
                    )
                self._send_json(200, {"ok": True})

        self._httpd = _ThreadedStubHTTPServer((self._bind_host, self._bind_port), _RelayHandler)
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._thread.start()
        return self

    def stop(self) -> None:
        if self._httpd is not None:
            self._httpd.shutdown()
            self._httpd.server_close()
            self._httpd = None
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None

    def __enter__(self) -> "StubRelay":
        return self.start()

    def __exit__(self, exc_type, exc, tb) -> None:
        self.stop()
