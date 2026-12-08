"""Sticky conversation routing, backend health probing, refusal re-homing, and traffic windows."""
from __future__ import annotations

import hashlib
import http.client
import json
import re
import threading
import time
import urllib.parse
import uuid
from collections import OrderedDict, deque
from typing import Optional

try:
    from mlx_router.feed import RequestFeed
except ImportError:
    class RequestFeed:
        """Minimal in-memory RequestFeed fallback until mlx_router.feed is available."""

        def __init__(self, size: int = 1000, clock=time.time) -> None:
            self.recent = deque(maxlen=size)
            self.inflight = {}
            self.lock = threading.Lock()
            self.clock = clock
            self.seeded = 0

        def begin(self, rid, row) -> None:
            with self.lock:
                self.inflight[rid] = row

        def update(self, rid, **fields) -> None:
            with self.lock:
                row = self.inflight.get(rid)
                if row is not None:
                    row.update(fields)

        def finish(self, rid, entry) -> None:
            with self.lock:
                self.inflight.pop(rid, None)
                self.recent.append(entry)

        def end(self, rid) -> None:
            with self.lock:
                self.inflight.pop(rid, None)

        def snapshot(self, limit: int) -> dict:
            now = self.clock()
            with self.lock:
                live = [dict(row, age_s=round(now - row["ts_start"], 1)) for row in self.inflight.values()]
                recent = list(self.recent)
            live.sort(key=lambda row: row["ts_start"])
            return {"inflight": live, "recent": recent[::-1][: max(0, limit)], "seeded": self.seeded}

try:
    from mlx_router.util import int_or_none
except ImportError:
    def int_or_none(val) -> Optional[int]:
        try:
            return int(val)
        except (TypeError, ValueError):
            return None


CONNECT_S = 5.0
DOWN_S = 30.0
PROBE_TIMEOUT_S = 0.5
PROBE_TTL_S = 3.0
SESSION_S = 600.0
ACTIVE_S = 120.0
HISTORY_MAX = 65536
CONV_PER_KEY = 8
WINDOWS = (("1m", 60.0), ("5m", 300.0), ("1h", 3600.0))
MEMORY_REFUSAL_REASONS = {"memory_refused", "no_memory", "import_no_room"}
GENERATION_PATHS = ("/v1/chat/completions", "/v1/completions", "/v1/messages", "/v1/responses")
CHAT_CACHE_FIELDS = (
    "model",
    "tools",
    "tool_choice",
    "response_format",
    "enable_thinking",
    "reasoning_effort",
    "reasoning_budget_tokens",
    "chat_template_kwargs",
    "continue_final_message",
    "kv_quant",
    "ablation",
    "modalities",
)


class Backend:
    """Represents one configured mlx-serve backend and its live counters."""

    def __init__(
        self,
        name: str,
        url: str,
        box: str = "",
        mem_total_gb: Optional[float] = None,
        chip: Optional[str] = None,
        cpu_cores: Optional[int] = None,
        gpu_cores: Optional[int] = None,
    ) -> None:
        u = urllib.parse.urlparse(url)
        self.name = name
        self.url = url
        self.scheme = u.scheme or "http"
        self.host = u.hostname or ""
        self.port = u.port or (443 if self.scheme == "https" else 80)
        self.box = box
        self.mem_total_gb = mem_total_gb
        self.chip = chip
        self.cpu_cores = cpu_cores
        self.gpu_cores = gpu_cores
        self.inflight = 0
        self.routed = 0
        self.failed = 0
        self.cut = 0
        self.refused = 0
        self.s2xx = 0
        self.s4xx = 0
        self.s5xx = 0
        self.down_until = 0.0
        self.bytes_in = 0
        self.bytes_out = 0
        self.probe_ok = True
        self.probe_until: Optional[float] = None
        self.probe_lock = threading.Lock()


def open_http_connection(backend: Backend, timeout: float) -> http.client.HTTPConnection:
    cls = http.client.HTTPSConnection if backend.scheme == "https" else http.client.HTTPConnection
    return cls(backend.host, backend.port, timeout=timeout)


def probe_health(backend: Backend, timeout: float = 3.0) -> bool:
    conn = open_http_connection(backend, timeout)
    try:
        conn.request("GET", "/health", headers={"Connection": "close"})
        resp = conn.getresponse()
        resp.read()
        return resp.status == 200
    except (OSError, http.client.HTTPException):
        return False
    finally:
        conn.close()


def fetch_metrics(
    backend: Backend,
    api_key: Optional[str] = None,
    timeout: float = 2.0,
) -> tuple[int, bytes, str]:
    hdrs = {"Connection": "close"}
    if api_key:
        hdrs["Authorization"] = f"Bearer {api_key}"
    conn = open_http_connection(backend, timeout)
    try:
        conn.request("GET", "/metrics.json", headers=hdrs)
        resp = conn.getresponse()
        return resp.status, resp.read(), resp.getheader("Content-Type") or "application/json"
    except (OSError, http.client.HTTPException):
        return 502, b"", "application/json"
    finally:
        conn.close()


def percentile(sorted_vals: list[float], pct: float) -> Optional[float]:
    if not sorted_vals:
        return None
    if len(sorted_vals) == 1:
        return round(sorted_vals[0], 2)
    k = (len(sorted_vals) - 1) * (pct / 100.0)
    lo = int(k)
    hi = min(lo + 1, len(sorted_vals) - 1)
    return round(sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (k - lo), 2)


def percentiles(vals: list[float]) -> dict[str, Optional[float]]:
    s = sorted(vals)
    return {"p50": percentile(s, 50), "p90": percentile(s, 90), "p99": percentile(s, 99)}


def summarize_window(recs: list[tuple]) -> dict[str, object]:
    reqs = len(recs)
    errs = sum(1 for r in recs if r[2])
    ttfbs = [r[3] for r in recs if r[3] is not None]
    durs = [r[4] for r in recs if r[4] is not None]
    return {
        "requests": reqs,
        "errors": errs,
        "error_rate": round(errs / reqs, 4) if reqs else 0.0,
        "bytes_in": sum(r[5] for r in recs),
        "bytes_out": sum(r[6] for r in recs),
        "ttfb_ms": percentiles(ttfbs),
        "duration_ms": percentiles(durs),
    }


def windows_for(recs: list[tuple], now: float) -> dict[str, dict[str, object]]:
    return {label: summarize_window([r for r in recs if now - r[0] <= span]) for label, span in WINDOWS}


def summarize_series(recs: list[tuple], now: float) -> dict[str, list]:
    req_bins = [0] * 60
    err_bins = [0] * 60
    ttfb_bins: list[list[float]] = [[] for _ in range(60)]
    for r in recs:
        age = now - r[0]
        if age > 3600.0:
            continue
        idx = 59 - min(59, max(0, int(age // 60.0)))
        req_bins[idx] += 1
        if r[2]:
            err_bins[idx] += 1
        if r[3] is not None:
            ttfb_bins[idx].append(r[3])
    ttfb_p90_ms = [percentile(sorted(b), 90) for b in ttfb_bins]
    return {"requests": req_bins, "errors": err_bins, "ttfb_p90_ms": ttfb_p90_ms}


def _text_is_memory_refusal(text: str) -> bool:
    return "does not fit in GPU memory" in text or (
        "requires ~" in text and "GPU memory but only" in text
    )


def _obj_is_memory_refusal(obj: object) -> bool:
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


def is_memory_refusal(body: bytes, is_stream: bool = False) -> bool:
    if not body:
        return False
    if is_stream:
        lines = body.decode("utf-8", "ignore").splitlines()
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
        return _obj_is_memory_refusal(json.loads(body))
    except (ValueError, TypeError, RecursionError):
        text = body.decode("utf-8", "ignore")
        return '"reason":"memory_refused"' in text or _text_is_memory_refusal(text)


def group_state(down: bool) -> str:
    return "down" if down else "serving"


def text_of(content: object) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "".join(p.get("text", "") for p in content if isinstance(p, dict))
    return ""


def message_chain(messages: list[dict], variant: Optional[dict] = None) -> list[str]:
    seed = json.dumps(variant, separators=(",", ":"), ensure_ascii=False) if variant else ""
    chain = [hashlib.sha256(seed.encode("utf-8", "surrogatepass")).hexdigest() if seed else ""]
    for m in messages:
        blob = json.dumps(m, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        chain.append(hashlib.sha256((chain[-1] + blob).encode("utf-8", "surrogatepass")).hexdigest())
    return chain


def raw_cache_variant(body: bytes) -> dict[str, str]:
    text = body.decode("utf-8-sig")
    decoder = json.JSONDecoder()
    skip_space = re.compile(r"[ \t\r\n]*").match
    pos = skip_space(text, 0).end() + 1
    fields = {}
    while True:
        pos = skip_space(text, pos).end()
        if text[pos] == "}":
            break
        field, pos = decoder.raw_decode(text, pos)
        pos = skip_space(text, pos).end() + 1
        start = skip_space(text, pos).end()
        _, pos = decoder.raw_decode(text, start)
        if field in CHAT_CACHE_FIELDS:
            fields[field] = text[start:pos]
        pos = skip_space(text, pos).end()
        if text[pos] == ",":
            pos += 1
    return {field: fields[field] for field in CHAT_CACHE_FIELDS if field in fields}


def chat_cache_variant(body: bytes) -> dict[str, str]:
    try:
        return raw_cache_variant(body)
    except (UnicodeDecodeError, ValueError, IndexError, TypeError, RecursionError):
        try:
            req = json.loads(body)
        except (ValueError, RecursionError):
            return {}
        if not isinstance(req, dict):
            return {}
        return {
            field: json.dumps(req[field], separators=(",", ":"), ensure_ascii=False)
            for field in CHAT_CACHE_FIELDS
            if field in req
        }


def continued_session(sids: OrderedDict, chain: list[str]) -> Optional[str]:
    length = len(chain) - 1
    for sid, (count, tip, _) in reversed(sids.items()):
        if count <= length and chain[count] == tip:
            return sid
    return None


def conversation_key_of(req: dict, msgs: object) -> Optional[str]:
    if isinstance(msgs, list):
        system = "".join(text_of(m.get("content")) for m in msgs if isinstance(m, dict) and m.get("role") == "system")
        first_user = next(
            (text_of(m.get("content")) for m in msgs if isinstance(m, dict) and m.get("role") == "user"),
            "",
        )
        seed = system + "\x00" + first_user
    else:
        seed = str(req.get("prompt", ""))[:4096]
    return hashlib.sha256(seed.encode()).hexdigest() if seed.strip("\x00") else None


def parse_request(body: bytes) -> tuple[Optional[str], Optional[list], Optional[dict]]:
    try:
        req = json.loads(body)
    except (ValueError, RecursionError):
        return None, None, None
    if not isinstance(req, dict):
        return None, None, None
    msgs = req.get("messages")
    messages = msgs if isinstance(msgs, list) and all(isinstance(m, dict) for m in msgs) else None
    return conversation_key_of(req, msgs), messages, req


def parse_conversation(body: bytes) -> tuple[Optional[str], Optional[list]]:
    key, messages, _ = parse_request(body)
    return key, messages


def conversation_key(body: bytes) -> Optional[str]:
    return parse_conversation(body)[0]


class Router:
    """Sticky prefix-cache router across mlx-serve backends."""

    def __init__(
        self,
        backends: list[Backend],
        *,
        title: str = "mlx-router",
        api_key: Optional[str] = None,
        probe_ttl: float = PROBE_TTL_S,
        sticky_size: int = 4096,
        feed=None,
        request_log=None,
        direct_cache=None,
        clock=time.time,
        probe=probe_health,
        history_size: int = HISTORY_MAX,
    ) -> None:
        self.backends = list(backends)
        self.title = title
        self.api_key = api_key
        self.probe_ttl = probe_ttl
        self.probe = probe
        self.size = sticky_size
        self.clock = clock
        self.feed = feed if feed is not None else RequestFeed(clock=time.time)
        self.request_log = request_log
        self.direct_cache = direct_cache
        self.sticky_store = None

        self.table: OrderedDict[str, str] = OrderedDict()
        self.sessions: OrderedDict[str, tuple[float, str]] = OrderedDict()
        self.key_meta: OrderedDict[str, dict] = OrderedDict()
        self.key_meta_generation = 0
        self.key_refusals: OrderedDict[str, set[str]] = OrderedDict()
        self.convs: OrderedDict[str, dict] = OrderedDict()
        self.records: deque[tuple] = deque(maxlen=history_size)

        self.start_time = round(time.time(), 3)
        self.start_mono = clock()
        self.total_bytes_in = 0
        self.total_bytes_out = 0
        self.lock = threading.RLock()

    def backend_by_box(self, box: str) -> Optional[Backend]:
        if not box:
            return None
        return next((b for b in self.backends if b.box == box), None)

    def _prune_sessions(self, now: float) -> None:
        while self.sessions:
            _, (ts, _) = next(iter(self.sessions.items()))
            if now - ts <= SESSION_S and len(self.sessions) <= self.size:
                break
            self.sessions.popitem(last=False)

    def _prune_records(self, now: float) -> None:
        while self.records and now - self.records[0][0] > 3600.0:
            self.records.popleft()

    def active_sessions(self, now: float) -> dict[str, int]:
        counts = {b.name: 0 for b in self.backends}
        for ts, name in self.sessions.values():
            if now - ts <= ACTIVE_S and name in counts:
                counts[name] += 1
        return counts

    def assign_session(self, key: str, messages: list[dict], variant: Optional[dict] = None) -> str:
        chain = message_chain(messages, variant)
        count = len(chain) - 1
        with self.lock:
            entry = self.convs.setdefault(key, {"sids": OrderedDict(), "sent": None})
            self.convs.move_to_end(key)
            while len(self.convs) > self.size:
                self.convs.popitem(last=False)
            sids = entry["sids"]
            sid = continued_session(sids, chain)
            if sid is None:
                sid = key if not sids else f"{key}.{uuid.uuid4().hex[:8]}"
            sids[sid] = (count, chain[count], chain[max(count - 1, 0)])
            sids.move_to_end(sid)
            while len(sids) > CONV_PER_KEY:
                sids.popitem(last=False)
            return sid

    def tag_sent(self, key: str, sid: str) -> None:
        with self.lock:
            entry = self.convs.setdefault(key, {"sids": OrderedDict(), "sent": None})
            entry["sent"] = sid

    def export_sid_locked(self, key: str) -> Optional[str]:
        entry = self.convs.get(key)
        if entry is not None and entry["sent"] is not None:
            return entry["sent"]
        return self.key_meta.get(key, {}).get("sid")

    def record_key_usage(self, key: str, group: str, usage: Optional[dict]) -> None:
        with self.lock:
            prior = self.key_meta.get(key, {})
            counts = [
                int_or_none(usage.get(field))
                for field in ("prompt_tokens", "completion_tokens")
                if isinstance(usage, dict)
            ]
            known_counts = [count for count in counts if count is not None]
            tokens = sum(known_counts) if known_counts else prior.get("tokens")
            meta = {"last": time.time(), "tokens": tokens, "group": group}
            sid = self.export_sid_locked(key)
            if sid is not None:
                meta["sid"] = sid
            self.key_meta[key] = meta
            self.key_meta.move_to_end(key)
            while len(self.key_meta) > self.size:
                self.key_meta.popitem(last=False)
            self.key_meta_generation += 1

    def lightest_locked(
        self,
        candidates: list[Backend],
        active: Optional[dict[str, int]] = None,
        now: Optional[float] = None,
    ) -> Backend:
        now = self.clock() if now is None else now
        active = self.active_sessions(now) if active is None else active
        return min(candidates, key=lambda b: (active[b.name], b.inflight, b.routed))

    def candidates(
        self,
        skip=(),
        strict_live: bool = False,
        pin_group: Optional[str] = None,
    ) -> list[Backend]:
        live = [b for b in self.backends if b.name not in skip]
        now = self.clock()
        up = [b for b in live if b.down_until <= now]
        eligible = up if strict_live else (up or live)
        return eligible if pin_group is None else [b for b in eligible if b.name == pin_group]

    def _pick_locked(self, key: Optional[str], live: list[Backend]) -> tuple[Optional[Backend], Optional[Backend]]:
        prev_name = self.table.get(key) if key is not None else None
        prev = next((b for b in self.backends if b.name == prev_name), None) if prev_name else None
        if not live:
            return None, prev
        chosen = next((b for b in live if b.name == prev_name), None)
        now = self.clock()
        if chosen is None:
            if key is not None:
                chosen = self.lightest_locked(live, now=now)
            else:
                chosen = min(live, key=lambda b: (b.inflight, b.routed))
        if key is not None:
            self.table[key] = chosen.name
            self.table.move_to_end(key)
            while len(self.table) > self.size:
                self.table.popitem(last=False)
            self.sessions[key] = (now, chosen.name)
            self.sessions.move_to_end(key)
            self._prune_sessions(now)
        chosen.inflight += 1
        return chosen, prev

    def pick(
        self,
        key: Optional[str],
        skip=(),
        strict_live: bool = False,
        pin_group: Optional[str] = None,
    ) -> tuple[Optional[Backend], Optional[Backend]]:
        with self.lock:
            return self._pick_locked(key, self.candidates(skip, strict_live=strict_live, pin_group=pin_group))

    def rehome_after_refusal(self, key: Optional[str], backend: Backend) -> Optional[Backend]:
        if key is None:
            return None
        with self.lock:
            refused = self.key_refusals.get(key)
            if refused is None:
                refused = set()
                self.key_refusals[key] = refused
            refused.add(backend.name)
            self.key_refusals.move_to_end(key)
            while len(self.key_refusals) > self.size:
                self.key_refusals.popitem(last=False)
            live = self.candidates(refused, strict_live=True)
            if not live:
                return None
            chosen = self.lightest_locked(live)
            self.table[key] = chosen.name
            self.table.move_to_end(key)
            sess = self.sessions.get(key)
            if sess is not None:
                self.sessions[key] = (sess[0], chosen.name)
                self.sessions.move_to_end(key)
            return chosen

    def clear_refusals(self, key: Optional[str]) -> None:
        if key is None:
            return
        with self.lock:
            self.key_refusals.pop(key, None)

    def restore_after_all_refused(self, key: Optional[str], sticky_prev: Optional[Backend]) -> None:
        if key is None:
            return
        with self.lock:
            if sticky_prev is not None:
                self.table[key] = sticky_prev.name
                self.table.move_to_end(key)
                sess = self.sessions.get(key)
                if sess is not None:
                    self.sessions[key] = (sess[0], sticky_prev.name)
                    self.sessions.move_to_end(key)
            else:
                self.table.pop(key, None)
                self.sessions.pop(key, None)

    def proxied(self, backend: Backend) -> None:
        with self.lock:
            backend.routed += 1

    def status(self, backend: Backend, code: int) -> None:
        with self.lock:
            if 200 <= code < 300:
                backend.s2xx += 1
            elif 400 <= code < 500:
                backend.s4xx += 1
            elif 500 <= code < 600:
                backend.s5xx += 1

    def failed(self, backend: Backend) -> None:
        with self.lock:
            backend.failed += 1
            now = self.clock()
            deadline = now + DOWN_S
            if deadline > max(now, backend.down_until):
                backend.down_until = deadline
            backend.probe_until = None
            backend.probe_ok = False

    def cut(self, backend: Backend) -> None:
        with self.lock:
            backend.cut += 1

    def refused(self, backend: Backend) -> None:
        with self.lock:
            backend.refused += 1

    def done(self, backend: Backend) -> None:
        with self.lock:
            backend.inflight -= 1

    def inflight_snapshot(self) -> dict[str, int]:
        with self.lock:
            return {b.name: b.inflight for b in self.backends}

    def _cached_reach(self, b: Backend) -> Optional[bool]:
        with self.lock:
            now = self.clock()
            if b.down_until > now:
                return False
            if b.probe_until is not None and now < b.probe_until:
                return b.probe_ok
            return None

    def reachable(self, b: Backend) -> bool:
        cached = self._cached_reach(b)
        if cached is not None:
            return cached
        with b.probe_lock:
            cached = self._cached_reach(b)
            if cached is not None:
                return cached
            ok = bool(self.probe(b))
            with self.lock:
                now = self.clock()
                if b.down_until > now:
                    b.probe_until = None
                    b.probe_ok = False
                    return False
                b.probe_ok = ok
                b.probe_until = now + self.probe_ttl
                return ok

    def record(
        self,
        backend: Optional[Backend],
        is_error: bool,
        ttfb_ms: Optional[float],
        duration_ms: Optional[float],
        bytes_in: int,
        bytes_out: int,
        ts: Optional[float] = None,
    ) -> None:
        with self.lock:
            now = self.clock() if ts is None else ts
            self._prune_records(now)
            self.total_bytes_in += bytes_in
            self.total_bytes_out += bytes_out
            if backend is not None:
                backend.bytes_in += bytes_in
                backend.bytes_out += bytes_out
            t_val = round(ttfb_ms, 2) if ttfb_ms is not None else None
            d_val = round(duration_ms, 2) if duration_ms is not None else None
            name = backend.name if backend is not None else None
            self.records.append((now, name, bool(is_error), t_val, d_val, bytes_in, bytes_out))

    def requests_report(self, limit: int) -> dict[str, object]:
        direct = self.direct_cache.snapshot() if self.direct_cache is not None else {}
        return {"now": round(time.time(), 3), **self.feed.snapshot(limit), "direct": direct}

    def report(self) -> dict[str, object]:
        with self.lock:
            now = self.clock()
            return {
                "keys": len(self.table),
                "groups": {
                    b.name: {
                        "inflight": b.inflight,
                        "routed": b.routed,
                        "failed": b.failed,
                        "cut": b.cut,
                        "refused": b.refused,
                        "s2xx": b.s2xx,
                        "s4xx": b.s4xx,
                        "s5xx": b.s5xx,
                        "down": b.down_until > now,
                        "at": f"{b.host}:{b.port}",
                        "box": b.box,
                    }
                    for b in self.backends
                },
            }

    def stats(self) -> dict[str, object]:
        with self.lock:
            now = self.clock()
            self._prune_records(now)
            self._prune_sessions(now)
            recs = list(self.records)
            keys_n = len(self.table)
            sess_total = len(self.sessions)
            sess_by_group = {b.name: 0 for b in self.backends}
            for _, grp in self.sessions.values():
                if grp in sess_by_group:
                    sess_by_group[grp] += 1
            snaps = [
                {
                    "backend": b,
                    "name": b.name,
                    "inflight": b.inflight,
                    "routed": b.routed,
                    "failed": b.failed,
                    "cut": b.cut,
                    "refused": b.refused,
                    "s2xx": b.s2xx,
                    "s4xx": b.s4xx,
                    "s5xx": b.s5xx,
                    "down": b.down_until > now,
                    "at": f"{b.host}:{b.port}",
                    "box": b.box,
                    "bytes_in": b.bytes_in,
                    "bytes_out": b.bytes_out,
                }
                for b in self.backends
            ]
            tot_in = self.total_bytes_in
            tot_out = self.total_bytes_out
            sticky = self.sticky_store
            sticky_snap = sticky.stats() if sticky is not None else None
            request_log = self.request_log
            request_log_snap = request_log.stats() if request_log is not None else None

        by_group: dict[str, list[tuple]] = {s["name"]: [] for s in snaps}
        for r in recs:
            if r[1] in by_group:
                by_group[r[1]].append(r)

        groups = {}
        for s in snaps:
            name = s["name"]
            down = s["down"] or not self.reachable(s["backend"])
            grecs = by_group[name]
            groups[name] = {
                "inflight": s["inflight"],
                "routed": s["routed"],
                "failed": s["failed"],
                "cut": s["cut"],
                "refused": s["refused"],
                "s2xx": s["s2xx"],
                "s4xx": s["s4xx"],
                "s5xx": s["s5xx"],
                "down": down,
                "state": group_state(down),
                "at": s["at"],
                "box": s["box"],
                "sessions": sess_by_group[name],
                "bytes_in": s["bytes_in"],
                "bytes_out": s["bytes_out"],
                "windows": windows_for(grecs, now),
                "series_1h": summarize_series(grecs, now),
            }

        total = {
            "inflight": sum(s["inflight"] for s in snaps),
            "routed": sum(s["routed"] for s in snaps),
            "failed": sum(s["failed"] for s in snaps),
            "cut": sum(s["cut"] for s in snaps),
            "refused": sum(s["refused"] for s in snaps),
            "s2xx": sum(s["s2xx"] for s in snaps),
            "s4xx": sum(s["s4xx"] for s in snaps),
            "s5xx": sum(s["s5xx"] for s in snaps),
            "bytes_in": tot_in,
            "bytes_out": tot_out,
            "windows": windows_for(recs, now),
            "series_1h": summarize_series(recs, now),
        }

        result: dict[str, object] = {
            "title": self.title,
            "keys": keys_n,
            "sessions": sess_total,
            "start_time": self.start_time,
            "uptime_s": round(max(0.0, now - self.start_mono), 3),
            "total": total,
            "groups": groups,
        }
        if sticky_snap is not None:
            result["sticky"] = sticky_snap
        if request_log_snap is not None:
            result["request_log"] = request_log_snap
        return result
