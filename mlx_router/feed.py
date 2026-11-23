"""Request log, live request feed, usage extraction, and bounded prompt tails."""

from __future__ import annotations

import hashlib
import json
import os
import threading
import time
from collections import deque
from typing import Any, Callable, Dict, List, Optional, Tuple

FEED_MAX = 1000
FEED_DEFAULT_LIMIT = 200
FEED_SEED_BYTES = 1 << 20
PROMPT_TAIL_CHARS = 500
REQUEST_ID_HEADER = "X-DS41-Request-Id"

USAGE_TAIL = 8192
USAGE_BODY_MAX = 4 * 1024 * 1024
TAIL_DEPTH = 16
MEMORY_REFUSAL_REASONS = frozenset({"memory_refused", "no_memory", "import_no_room"})


class RequestLog:
    """Thread-safe JSONL request log with atomic .1 size rotation and 0600 mode."""

    def __init__(self, path: str, max_mb: float):
        self.path = path
        self.max_bytes = max_mb * 1024 * 1024
        self.lines = 0
        self.errors = 0
        self.lock = threading.Lock()

    def write(self, entry: Dict[str, Any]) -> None:
        line = (json.dumps(entry, separators=(",", ":")) + "\n").encode("utf-8")
        with self.lock:
            try:
                parent = os.path.dirname(self.path) or "."
                os.makedirs(parent, exist_ok=True)
                try:
                    size = os.path.getsize(self.path)
                except FileNotFoundError:
                    size = 0
                if size > self.max_bytes:
                    os.replace(self.path, self.path + ".1")
                fd = os.open(self.path, os.O_APPEND | os.O_CREAT | os.O_WRONLY, 0o600)
                try:
                    view = memoryview(line)
                    while view:
                        written = os.write(fd, view)
                        if written <= 0:
                            raise OSError("short request log write")
                        view = view[written:]
                finally:
                    os.close(fd)
                self.lines += 1
            except OSError:
                self.errors += 1

    def stats(self) -> Dict[str, Any]:
        with self.lock:
            return {"path": self.path, "lines": self.lines, "errors": self.errors}


class RequestFeed:
    """In-flight and recent finished request rows served by /requests.json (no bodies)."""

    def __init__(self, size: int = FEED_MAX, clock: Callable[[], float] = time.time):
        self.recent: deque = deque(maxlen=max(0, size))
        self.inflight: Dict[str, Dict[str, Any]] = {}
        self.lock = threading.Lock()
        self.clock = clock
        self.seeded = 0

    def begin(self, rid: str, row: Dict[str, Any]) -> None:
        with self.lock:
            self.inflight[rid] = row

    def update(self, rid: str, **fields: Any) -> None:
        with self.lock:
            row = self.inflight.get(rid)
            if row is not None:
                row.update(fields)

    def finish(self, rid: str, entry: Dict[str, Any]) -> None:
        with self.lock:
            self.inflight.pop(rid, None)
            self.recent.append(entry)

    def end(self, rid: str) -> None:
        with self.lock:
            self.inflight.pop(rid, None)

    @staticmethod
    def tail_lines(path: str) -> List[bytes]:
        try:
            with open(path, "rb") as f:
                size = f.seek(0, os.SEEK_END)
                f.seek(max(0, size - FEED_SEED_BYTES))
                lines = f.read().splitlines()
        except OSError:
            return []
        return lines[1:] if size > FEED_SEED_BYTES else lines

    def seed(self, path: str) -> None:
        maxlen = self.recent.maxlen or 0
        if maxlen <= 0:
            with self.lock:
                self.seeded = 0
            return
        lines = self.tail_lines(path + ".1") + self.tail_lines(path)
        rows: List[Dict[str, Any]] = []
        for line in lines[-maxlen:]:
            try:
                row = json.loads(line)
            except (ValueError, RecursionError):
                continue
            if isinstance(row, dict):
                rows.append(row)
        with self.lock:
            self.recent.extend(rows)
            self.seeded = len(rows)

    def snapshot(self, limit: Optional[int] = FEED_DEFAULT_LIMIT) -> Dict[str, Any]:
        cap = FEED_DEFAULT_LIMIT if limit is None else max(0, limit)
        now = self.clock()
        with self.lock:
            live = [dict(row, age_s=round(now - row["ts_start"], 1)) for row in self.inflight.values()]
            recent = list(self.recent)
            seeded = self.seeded
        live.sort(key=lambda row: row["ts_start"])
        return {"inflight": live, "recent": recent[::-1][:cap], "seeded": seeded}


def _text_is_memory_refusal(text: str) -> bool:
    return "does not fit in GPU memory" in text or (
        "requires ~" in text and "GPU memory but only" in text
    )


def _obj_is_memory_refusal(obj: Any) -> bool:
    if not isinstance(obj, dict):
        return False
    err = obj.get("error")
    if isinstance(err, str):
        return _text_is_memory_refusal(err)
    target = err if isinstance(err, dict) else (obj if "choices" not in obj else None)
    if target is None:
        return False
    reason = target.get("reason") if "reason" in target else obj.get("reason")
    if reason is not None:
        return isinstance(reason, str) and reason in MEMORY_REFUSAL_REASONS
    msg = target.get("message")
    return isinstance(msg, str) and _text_is_memory_refusal(msg)


def is_memory_refusal(data: bytes, is_stream: bool = False) -> bool:
    """Return True when a backend body/stream indicates a GPU memory refusal."""
    if not data:
        return False
    if is_stream:
        lines = data.decode("utf-8", "ignore").splitlines()
        payloads = [line[5:].strip() for line in lines if line.startswith("data:")]
        for payload in reversed(payloads):
            try:
                obj = json.loads(payload)
            except (ValueError, RecursionError):
                continue
            if _obj_is_memory_refusal(obj):
                return True
        return False
    try:
        return _obj_is_memory_refusal(json.loads(data))
    except (ValueError, TypeError, RecursionError):
        text = data.decode("utf-8", "ignore")
        return '"reason":"memory_refused"' in text or _text_is_memory_refusal(text)


def _extract_stream_usage(data: bytes) -> Optional[dict]:
    lines = data.decode("utf-8", "ignore").splitlines()
    payloads = [line[5:].strip() for line in lines if line.startswith("data:")]
    for payload in reversed(payloads):
        try:
            obj = json.loads(payload)
        except (ValueError, RecursionError):
            continue
        usage = obj.get("usage") if isinstance(obj, dict) else None
        if isinstance(usage, dict):
            return usage
    return None


def extract_usage(data: bytes, is_stream: Optional[bool] = None) -> Optional[dict]:
    """Extract the usage dict from a buffered JSON body or SSE tail."""
    if not data:
        return None
    if is_stream is True:
        return _extract_stream_usage(data)
    try:
        obj = json.loads(data)
    except (ValueError, TypeError, RecursionError):
        if is_stream is None:
            return _extract_stream_usage(data)
        return None
    usage = obj.get("usage") if isinstance(obj, dict) else None
    return usage if isinstance(usage, dict) else None


class UsageTail:
    """Bounded tail collector for extracting usage and memory refusals from relayed responses."""

    def __init__(self, is_stream: bool):
        self.is_stream = is_stream
        self.data: Optional[bytearray] = bytearray()

    def feed(self, chunk: bytes) -> None:
        if self.data is None:
            return
        self.data.extend(chunk)
        if self.is_stream:
            del self.data[:-USAGE_TAIL]
        elif len(self.data) > USAGE_BODY_MAX:
            self.data = None

    def usage(self) -> Optional[dict]:
        if self.data is None:
            return None
        return extract_usage(bytes(self.data), self.is_stream)

    def refused(self) -> bool:
        if self.data is None:
            return False
        return is_memory_refusal(bytes(self.data), self.is_stream)


def text_of(content: Any) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "".join(p.get("text", "") for p in content if isinstance(p, dict))
    return ""


def conversation_key_of(req: Dict[str, Any], msgs: Any) -> Optional[str]:
    if isinstance(msgs, list):
        system = "".join(
            text_of(m.get("content")) for m in msgs if isinstance(m, dict) and m.get("role") == "system"
        )
        first_user = next(
            (text_of(m.get("content")) for m in msgs if isinstance(m, dict) and m.get("role") == "user"),
            "",
        )
        seed = system + "\x00" + first_user
    else:
        seed = str(req.get("prompt", ""))[:4096]
    return hashlib.sha256(seed.encode("utf-8", "surrogatepass")).hexdigest() if seed.strip("\x00") else None


def parse_request(body: bytes) -> Tuple[Optional[str], Optional[List[Dict[str, Any]]], Optional[Dict[str, Any]]]:
    """Return (sticky_key, messages, decoded_request) of a POST body, or (None, None, None)."""
    try:
        req = json.loads(body)
    except (ValueError, TypeError, RecursionError):
        return None, None, None
    if not isinstance(req, dict):
        return None, None, None
    msgs = req.get("messages")
    messages = msgs if isinstance(msgs, list) and all(isinstance(m, dict) for m in msgs) else None
    return conversation_key_of(req, msgs), messages, req


class TailText:
    """Text gathered back to front, keeping only the last `size` characters."""

    def __init__(self, size: int = PROMPT_TAIL_CHARS):
        self.size = max(0, size)
        self.need = self.size
        self.pieces: List[str] = []

    def full(self) -> bool:
        return self.need <= 0

    def add(self, text: str) -> None:
        if self.need > 0 and text:
            piece = text[-self.need:]
            self.pieces.append(piece)
            self.need -= len(piece)

    def text(self) -> str:
        return "".join(reversed(self.pieces))


def _tail_json_items(items, tail: TailText, depth: int, close: str, opening: str) -> None:
    tail.add(close)
    for i, (key, item) in enumerate(items):
        if tail.full():
            return
        if i:
            tail.add(", ")
        _tail_json(item, tail, depth + 1)
        if key is not None and not tail.full():
            k = key[-tail.need:] if isinstance(key, str) else key
            tail.add(json.dumps(k, ensure_ascii=False)[-tail.size:] + ": ")
        if tail.full():
            return
    tail.add(opening)


def _tail_json(v: Any, tail: TailText, depth: int) -> None:
    if tail.full():
        return
    if depth >= TAIL_DEPTH:
        tail.add("…")
    elif isinstance(v, str):
        tail.add('"')
        if tail.full():
            return
        tail.add(json.dumps(v[-tail.need:], ensure_ascii=False)[1:-1])
        tail.add('"')
    elif isinstance(v, dict):
        _tail_json_items(reversed(list(v.items())), tail, depth, "}", "{")
    elif isinstance(v, list):
        _tail_json_items(((None, item) for item in reversed(v)), tail, depth, "]", "[")
    else:
        tail.add(json.dumps(v))


def _tail_value(v: Any, tail: TailText, depth: int) -> None:
    if isinstance(v, str):
        tail.add(v)
    elif v is not None:
        _tail_json(v, tail, depth)


def _tail_content(content: Any, tail: TailText, depth: int = 0) -> None:
    if tail.full() or depth >= TAIL_DEPTH:
        return
    if isinstance(content, str):
        tail.add(content)
    elif isinstance(content, list):
        for part in reversed(content):
            _tail_content(part, tail, depth + 1)
            if tail.full():
                return
    elif isinstance(content, dict):
        kind = content.get("type")
        if kind in ("tool_use", "function_call"):
            tail.add(">")
            args = content.get("input") if kind == "tool_use" else content.get("arguments")
            _tail_value(args, tail, depth + 1)
            tail.add("<tool_call %s " % content.get("name"))
        elif kind == "function_call_output":
            _tail_value(content.get("output"), tail, depth + 1)
        elif isinstance(content.get("text"), str):
            tail.add(content["text"])
        else:
            _tail_content(content.get("content"), tail, depth + 1)


def _tail_message(m: Dict[str, Any], tail: TailText) -> None:
    calls = m.get("tool_calls")
    for c in reversed(calls) if isinstance(calls, list) else []:
        fn = c.get("function") if isinstance(c, dict) else None
        if isinstance(fn, dict):
            tail.add(">")
            _tail_value(fn.get("arguments"), tail, 1)
            tail.add("<tool_call %s " % fn.get("name"))
    kind = m.get("type")
    if kind in ("function_call", "function_call_output"):
        _tail_content(m, tail)
        tail.add("[assistant] " if kind == "function_call" else "[tool] ")
        return
    _tail_content(m.get("content"), tail)
    tail.add("[%s] " % m.get("role"))


def prompt_tail(req: Any, limit: int = PROMPT_TAIL_CHARS) -> Optional[str]:
    """Return the last `limit` chars of a request's prompt, walked back to front."""
    if not isinstance(req, dict) or limit <= 0:
        return None
    tail = TailText(limit)
    items: List[Tuple[str, Any]] = []
    for field in ("system", "instructions"):
        if req.get(field):
            items.append(("system", req[field]))
    for field in ("messages", "input"):
        v = req.get(field)
        if isinstance(v, list):
            items.extend(("message", m) if isinstance(m, dict) else ("text", m) for m in v)
        elif v:
            items.append(("user", v))
    if req.get("prompt"):
        items.append(("text", req["prompt"]))
    try:
        for i, (kind, v) in enumerate(reversed(items)):
            if i:
                tail.add("\n")
            if kind == "message":
                _tail_message(v, tail)
            else:
                _tail_content(v, tail)
                if kind != "text":
                    tail.add("[%s] " % kind)
            if tail.full():
                break
    except RecursionError:
        return None
    return tail.text() or None
