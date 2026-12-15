from __future__ import annotations

from collections import deque
import http.client
import inspect
import json
import math
import threading
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

WINDOW_S = 8.0
WINDOW_5M_S = 300.0
_TTFT_HIST_KEYS = (
    "time_to_first_token_ms",
    "ttft_ms",
    "time_to_first_token_seconds",
    "ttft_seconds",
)
_SERIES_KEYS = (
    "t",
    "decode_tps",
    "prefill_tps",
    "running",
    "waiting",
    "memory_gb",
    "gpu_pct",
)


def _num(val: Any) -> Optional[float]:
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        return None
    f = float(val)
    return f if math.isfinite(f) else None


def _int_or_zero(val: Any) -> int:
    n = _num(val)
    return int(n) if n is not None else 0


def _parse_le(raw: Any, scale_ms: float) -> Optional[float]:
    if raw is None:
        return math.inf
    if isinstance(raw, str):
        s = raw.strip().lower()
        if s in ("+inf", "inf", "infinity"):
            return math.inf
        try:
            f = float(s)
        except ValueError:
            return None
        return math.inf if math.isinf(f) else (f * scale_ms if math.isfinite(f) else None)
    n = _num(raw)
    if n is None:
        if isinstance(raw, (int, float)) and not isinstance(raw, bool) and math.isinf(float(raw)):
            return math.inf
        return None
    return n * scale_ms


def _parse_ttft_histogram(
    histograms: Dict[str, Any],
) -> Tuple[Optional[Dict[float, float]], Optional[float], Optional[float]]:
    for key in _TTFT_HIST_KEYS:
        h = histograms.get(key)
        if not isinstance(h, dict):
            continue
        scale_ms = 1000.0 if key.endswith("_seconds") else 1.0
        raw_buckets = h.get("buckets")
        buckets: Dict[float, float] = {}
        if isinstance(raw_buckets, dict):
            for k, v in raw_buckets.items():
                le = _parse_le(k, scale_ms)
                cnt = _num(v)
                if le is not None and cnt is not None:
                    buckets[le] = cnt
        elif isinstance(raw_buckets, list):
            for item in raw_buckets:
                if isinstance(item, dict):
                    le = _parse_le(item.get("le"), scale_ms)
                    cnt = _num(item.get("count"))
                elif isinstance(item, (list, tuple)) and len(item) >= 2:
                    le = _parse_le(item[0], scale_ms)
                    cnt = _num(item[1])
                else:
                    continue
                if le is not None and cnt is not None:
                    buckets[le] = cnt
        count = _num(h.get("count"))
        hsum = _num(h.get("sum"))
        if count is None and math.inf in buckets:
            count = buckets[math.inf]
        if buckets and math.inf not in buckets and count is not None:
            buckets[math.inf] = count
        if not buckets and count is None and hsum is None:
            continue
        return buckets, count, hsum
    return None, None, None


def _histogram_quantile(
    base_buckets: Optional[Dict[float, float]],
    cur_buckets: Optional[Dict[float, float]],
    base_count: Optional[float],
    cur_count: Optional[float],
    q: float,
) -> Optional[float]:
    if not base_buckets or not cur_buckets:
        return None
    deltas: List[Tuple[float, float]] = []
    for le in sorted(cur_buckets.keys()):
        cur_v = cur_buckets[le]
        base_v = base_buckets.get(le, 0.0)
        deltas.append((le, max(0.0, cur_v - base_v)))
    if not deltas:
        return None
    if math.inf in cur_buckets and math.inf in base_buckets:
        total = max(0.0, cur_buckets[math.inf] - base_buckets[math.inf])
    elif cur_count is not None and base_count is not None:
        total = max(0.0, cur_count - base_count)
    else:
        total = max(c for _, c in deltas)
    if total <= 0.0:
        return None

    target = q * total
    prev_le = 0.0
    prev_c = 0.0
    for le, c in deltas:
        if c >= target:
            if math.isinf(le):
                return round(prev_le, 2) if prev_le > 0.0 or prev_c > 0.0 else None
            bucket_count = c - prev_c
            if bucket_count <= 0.0:
                return round(le, 2)
            frac = (target - prev_c) / bucket_count
            return round(prev_le + (le - prev_le) * frac, 2)
        if not math.isinf(le):
            prev_le = le
        prev_c = c
    return round(prev_le, 2) if prev_le > 0.0 else None


class Rates:
    """Token rates from successive /metrics.json reads.

    Port of pixoticker/board/agent.py Rates (lines 325-392).
    """

    def __init__(self) -> None:
        self.prev: Optional[Dict[str, Any]] = None
        self.window: List[Dict[str, Any]] = []
        self.last_dec: Optional[float] = None
        self.last_pre: Optional[float] = None
        self.dec_at: Optional[float] = None
        self.pre_at: Optional[float] = None

    def update(self, m: Optional[Dict[str, Any]], now: float) -> Dict[str, Any]:
        if m is None:
            self.prev, self.window = None, []
            return {"dec": None, "pre": None, **self._last(now), "running": None, "serving": False}
        g, c, h = m.get("gauges") or {}, m.get("counters") or {}, m.get("histograms") or {}
        cur = {
            "t": now,
            "start": g.get("process_start_time_seconds"),
            "gen": g.get("generation_tokens_live") or 0,
            "pl": g.get("prefill_tokens_live") or 0,
            "gen_total": c.get("generation_tokens_total") or 0,
            "pre_total": c.get("prefill_tokens_total") or 0,
            "dec_s": (h.get("decode_time_seconds") or {}).get("sum") or 0,
            "pre_s": (h.get("prefill_time_seconds") or {}).get("sum") or 0,
        }
        prev, self.prev = self.prev, cur
        if prev and prev["start"] != cur["start"]:
            prev, self.window = None, []
        running = (g.get("requests_running") or 0) + (g.get("requests_prefilling") or 0)
        self.window = [s for s in self.window + [cur] if now - s["t"] <= WINDOW_S] if running else []
        if prev:
            dec = self._average(cur, prev, "gen_total", "dec_s")
            pre = self._average(cur, prev, "pre_total", "pre_s")
            if dec:
                self.last_dec, self.dec_at = dec, now
            if pre:
                self.last_pre, self.pre_at = pre, now
        prefilling = g.get("requests_prefilling")
        pre = 0.0 if prefilling == 0 else self._rate("pl")
        return {
            "dec": self._rate("gen"),
            "pre": pre,
            **self._last(now),
            "running": g.get("requests_running"),
            "serving": True,
        }

    def _last(self, now: float) -> Dict[str, Optional[float]]:
        def age(at: Optional[float]) -> Optional[float]:
            return None if at is None else round(max(0.0, now - at), 1)

        return {
            "dec_last": self.last_dec,
            "pre_last": self.last_pre,
            "dec_last_age": age(self.dec_at),
            "pre_last_age": age(self.pre_at),
        }

    def _rate(self, key: str) -> float:
        w = self.window
        span = w[-1]["t"] - w[0]["t"] if len(w) > 1 else 0
        if span <= 0:
            return 0.0
        grown = sum(max(0, b[key] - a[key]) for a, b in zip(w, w[1:]))
        return round(grown / span, 1)

    @staticmethod
    def _average(cur: Dict[str, Any], prev: Dict[str, Any], tokens: str, seconds: str) -> Optional[float]:
        dt, dn = cur[seconds] - prev[seconds], cur[tokens] - prev[tokens]
        return round(dn / dt, 1) if dt > 0 and dn > 0 else None


def fetch_metrics(
    backend: Any,
    api_key: Optional[str] = None,
    timeout: float = 1.0,
) -> Tuple[int, bytes, str]:
    """Fetch /metrics.json from a backend over HTTP(S)."""
    hdrs = {"Connection": "close"}
    if api_key:
        hdrs["Authorization"] = f"Bearer {api_key}"
    url = getattr(backend, "url", "") or ""
    conn_cls = http.client.HTTPSConnection if url.startswith("https://") else http.client.HTTPConnection
    conn = conn_cls(backend.host, backend.port, timeout=timeout)
    try:
        conn.request("GET", "/metrics.json", headers=hdrs)
        resp = conn.getresponse()
        return resp.status, resp.read(), resp.getheader("Content-Type") or "application/json"
    except (OSError, http.client.HTTPException):
        return 502, b"", "application/json"
    finally:
        conn.close()


def _make_fetcher_caller(fetcher: Optional[Callable[..., Any]]) -> Callable[[Any, Optional[str], float], Any]:
    if fetcher is None:
        return fetch_metrics
    try:
        sig = inspect.signature(fetcher)
        params = list(sig.parameters.values())
    except (ValueError, TypeError):
        return lambda b, key, timeout: fetcher(b, key, timeout)

    has_varargs = any(p.kind == inspect.Parameter.VAR_POSITIONAL for p in params)
    pos_params = [
        p for p in params if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    ]
    if has_varargs or len(pos_params) >= 3:
        return lambda b, key, timeout: fetcher(b, key, timeout)
    if len(pos_params) == 2:
        second_name = pos_params[1].name.lower()
        if "timeout" in second_name:
            return lambda b, key, timeout: fetcher(b, timeout)
        return lambda b, key, timeout: fetcher(b, key)
    if len(pos_params) == 1:
        return lambda b, key, timeout: fetcher(b)
    return lambda b, key, timeout: fetcher()


def _normalize_fetch_result(res: Any) -> Tuple[bool, Optional[Dict[str, Any]], str]:
    if res is None:
        return False, None, "server unreachable"
    if isinstance(res, dict):
        return True, res, ""
    if isinstance(res, tuple) and len(res) >= 2:
        status, body = res[0], res[1]
        if status != 200:
            note = "server unreachable" if status == 502 else f"/metrics.json answered {status}"
            return False, None, note
        if isinstance(body, dict):
            return True, body, ""
        res = body
    if isinstance(res, (bytes, bytearray)):
        try:
            res = res.decode("utf-8")
        except UnicodeDecodeError:
            return False, None, "invalid json"
    if isinstance(res, str):
        try:
            obj = json.loads(res)
        except (ValueError, TypeError, RecursionError):
            return False, None, "invalid json"
        if isinstance(obj, dict):
            return True, obj, ""
        return False, None, "invalid json"
    return False, None, "invalid response"


class _BackendState:
    def __init__(self, backend: Any, history: int) -> None:
        self.backend = backend
        self.name = backend.name
        self.at = f"{backend.host}:{backend.port}"
        self.box = getattr(backend, "box", None) or ""
        self.mem_total_gb = _num(getattr(backend, "mem_total_gb", None))
        self.chip = getattr(backend, "chip", None)
        self.cpu_cores = getattr(backend, "cpu_cores", None)
        self.gpu_cores = getattr(backend, "gpu_cores", None)
        self.model: Optional[str] = None
        self.rates = Rates()
        self.ok = False
        self.note = ""
        self.fetched_at: Optional[float] = None
        self.latest: Dict[str, Any] = {
            "decode_tps": None,
            "prefill_tps": None,
            "running": 0,
            "waiting": 0,
            "prefilling": 0,
            "memory_gb": None,
            "gpu_pct": None,
            "ttft_p50_ms": None,
            "ttft_p90_ms": None,
            "cache_hit_rate": None,
        }
        self.series: Dict[str, deque] = {k: deque(maxlen=history) for k in _SERIES_KEYS}
        self.win_samples: deque = deque()
        self.prev_cumulative: Optional[Dict[str, Any]] = None
        self.window_5m: Dict[str, Any] = {
            "ttft_p50_ms": None,
            "ttft_p90_ms": None,
            "cache_hit_rate": None,
            "requests": 0,
        }
        self.sessions: List[Dict[str, Any]] = []
        self.max_context: Optional[int] = None
        self.last_nm_mem_gb: Optional[float] = None
        self.last_nm_gpu_pct: Optional[float] = None
        self.last_nm_busy: bool = False
        self.last_rates: Dict[str, Any] = {
            "dec": None,
            "pre": None,
            "dec_last": None,
            "pre_last": None,
            "dec_last_age": None,
            "pre_last_age": None,
        }
        self.in_flight = False

    def _append_series(
        self,
        now: float,
        decode_tps: Optional[float],
        prefill_tps: Optional[float],
        running: int,
        waiting: int,
        memory_gb: Optional[float],
        gpu_pct: Optional[float],
    ) -> None:
        self.series["t"].append(now)
        self.series["decode_tps"].append(decode_tps)
        self.series["prefill_tps"].append(prefill_tps)
        self.series["running"].append(running)
        self.series["waiting"].append(waiting)
        self.series["memory_gb"].append(memory_gb)
        self.series["gpu_pct"].append(gpu_pct)

    def _check_restart_and_update_5m(self, m: Dict[str, Any], now: float) -> None:
        g = m.get("gauges") or {}
        c = m.get("counters") or {}
        h = m.get("histograms") or {}

        start_time = _num(g.get("process_start_time_seconds"))
        counters_num: Dict[str, float] = {}
        if isinstance(c, dict):
            for k, v in c.items():
                nv = _num(v)
                if nv is not None:
                    counters_num[k] = nv

        dec_hist = h.get("decode_time_seconds") if isinstance(h.get("decode_time_seconds"), dict) else {}
        pre_hist = h.get("prefill_time_seconds") if isinstance(h.get("prefill_time_seconds"), dict) else {}
        ttft_buckets, ttft_count, ttft_sum = _parse_ttft_histogram(h if isinstance(h, dict) else {})

        cur_cum = {
            "start": start_time,
            "counters": counters_num,
            "dec_s": _num(dec_hist.get("sum")),
            "dec_c": _num(dec_hist.get("count")),
            "pre_s": _num(pre_hist.get("sum")),
            "pre_c": _num(pre_hist.get("count")),
            "ttft_buckets": ttft_buckets,
            "ttft_count": ttft_count,
            "ttft_sum": ttft_sum,
        }

        restarted = False
        prev = self.prev_cumulative
        if prev is not None:
            if prev["start"] != cur_cum["start"]:
                restarted = True
            else:
                for k, v in counters_num.items():
                    pv = prev["counters"].get(k)
                    if pv is not None and v < pv:
                        restarted = True
                        break
                if not restarted:
                    for field in ("dec_s", "dec_c", "pre_s", "pre_c", "ttft_count", "ttft_sum"):
                        pv = prev[field]
                        cv = cur_cum[field]
                        if pv is not None and cv is not None and cv < pv:
                            restarted = True
                            break
                if not restarted and prev["ttft_buckets"] and ttft_buckets:
                    for le, cv in ttft_buckets.items():
                        pv = prev["ttft_buckets"].get(le)
                        if pv is not None and cv < pv:
                            restarted = True
                            break

        self.prev_cumulative = cur_cum
        if restarted:
            self.win_samples.clear()
            self.model = None

        req_total = counters_num.get("requests_total")
        if req_total is None:
            req_total = ttft_count

        sample = {
            "t": now,
            "requests": req_total,
            "hits": counters_num.get("prefix_cache_hits_total"),
            "queries": counters_num.get("prefix_cache_queries_total"),
            "ttft_buckets": ttft_buckets,
            "ttft_count": ttft_count,
        }
        self.win_samples.append(sample)
        while self.win_samples and now - self.win_samples[0]["t"] > WINDOW_5M_S:
            self.win_samples.popleft()

        if len(self.win_samples) < 2:
            self.window_5m = {
                "ttft_p50_ms": None,
                "ttft_p90_ms": None,
                "cache_hit_rate": None,
                "requests": 0,
            }
            return

        base = self.win_samples[0]
        cur = self.win_samples[-1]

        requests = 0
        if cur["requests"] is not None and base["requests"] is not None:
            requests = max(0, int(cur["requests"] - base["requests"]))

        cache_hit_rate = None
        if (
            cur["hits"] is not None
            and base["hits"] is not None
            and cur["queries"] is not None
            and base["queries"] is not None
        ):
            dq = cur["queries"] - base["queries"]
            dh = cur["hits"] - base["hits"]
            if dq > 0:
                cache_hit_rate = round(max(0.0, min(1.0, dh / dq)), 4)

        p50 = _histogram_quantile(
            base["ttft_buckets"], cur["ttft_buckets"], base["ttft_count"], cur["ttft_count"], 0.50
        )
        p90 = _histogram_quantile(
            base["ttft_buckets"], cur["ttft_buckets"], base["ttft_count"], cur["ttft_count"], 0.90
        )

        self.window_5m = {
            "ttft_p50_ms": p50,
            "ttft_p90_ms": p90,
            "cache_hit_rate": cache_hit_rate,
            "requests": requests,
        }

    def apply_success(self, m: Dict[str, Any], now: float) -> None:
        g = m.get("gauges") or {}
        rates_res = self.rates.update(m, now)
        self._check_restart_and_update_5m(m, now)

        running = _int_or_zero(g.get("requests_running"))
        waiting = _int_or_zero(g.get("requests_waiting"))
        prefilling = _int_or_zero(g.get("requests_prefilling"))

        raw_mem_gb = _num(g.get("memory_gb"))
        if raw_mem_gb is None:
            raw_mem_mb = _num(g.get("memory_mb"))
            if raw_mem_mb is not None:
                raw_mem_gb = raw_mem_mb / 1024.0
        mem_gb_snapshot = round(raw_mem_gb, 3) if raw_mem_gb is not None else None
        gpu_pct = _num(g.get("gpu_utilization_pct"))

        self.ok = True
        self.note = ""
        self.fetched_at = now
        self.last_rates = rates_res
        self.last_nm_mem_gb = raw_mem_gb
        self.last_nm_gpu_pct = gpu_pct
        self.last_nm_busy = (running > 0) or (prefilling > 0)

        pre_live = _num(g.get("prefill_tokens_live"))
        pre_expected = _num(g.get("prefill_tokens_expected"))
        self.latest = {
            "decode_tps": rates_res["dec"],
            "prefill_tps": rates_res["pre"],
            "running": running,
            "waiting": waiting,
            "prefilling": prefilling,
            "memory_gb": mem_gb_snapshot,
            "gpu_pct": gpu_pct,
            "ttft_p50_ms": self.window_5m["ttft_p50_ms"],
            "ttft_p90_ms": self.window_5m["ttft_p90_ms"],
            "cache_hit_rate": self.window_5m["cache_hit_rate"],
        }
        if pre_live is not None and pre_live >= 0:
            self.latest["prefill_tokens_live"] = int(round(pre_live))
        if pre_expected is not None and pre_expected >= 0:
            self.latest["prefill_tokens_expected"] = int(round(pre_expected))
        if rates_res.get("pre_last") is not None:
            self.latest["prefill_last"] = rates_res["pre_last"]
        if rates_res.get("pre_last_age") is not None:
            self.latest["prefill_last_age"] = rates_res["pre_last_age"]
        series_pre = rates_res["pre"]
        if (series_pre is None or series_pre <= 0) and rates_res.get("pre_last_age") == 0.0 and (rates_res.get("pre_last") or 0) > 0:
            series_pre = rates_res["pre_last"]
        self._append_series(
            now,
            rates_res["dec"],
            series_pre,
            running,
            waiting,
            mem_gb_snapshot,
            gpu_pct,
        )

        raw_sessions = m.get("sessions")
        sessions: List[Dict[str, Any]] = []
        raw_top_model = m.get("model")
        live_model = raw_top_model.strip()[:128] if isinstance(raw_top_model, str) and raw_top_model.strip() else None
        raw_top_ctx = (
            _num(m.get("max_context"))
            or _num(m.get("max_context_tokens"))
            or _num(m.get("context_length"))
            or _num(g.get("max_context_tokens"))
        )
        if raw_top_ctx is not None and raw_top_ctx > 0:
            self.max_context = int(round(raw_top_ctx))
        if isinstance(raw_sessions, list):
            for s in raw_sessions:
                if not isinstance(s, dict):
                    continue
                raw_sm = s.get("model")
                sm = raw_sm.strip()[:128] if isinstance(raw_sm, str) and raw_sm.strip() else None
                if live_model is None and sm is not None:
                    live_model = sm
                row: Dict[str, Any] = {
                    "phase": str(s.get("phase") or ""),
                    "context_tokens": _int_or_zero(s.get("context_tokens")),
                    "cached_tokens": _int_or_zero(s.get("cached_tokens")),
                    "generated_tokens": _int_or_zero(s.get("generated_tokens")),
                    "client": str(s.get("client") or ""),
                }
                raw_sid = s.get("id") if s.get("id") is not None else s.get("request_id")
                if raw_sid is not None and str(raw_sid).strip():
                    row["id"] = str(raw_sid).strip()[:64]
                raw_rid = s.get("router_id")
                if raw_rid is not None and str(raw_rid).strip():
                    row["router_id"] = str(raw_rid).strip()[:64]
                if sm is not None:
                    row["model"] = sm
                s_max_ctx = (
                    _num(s.get("max_context"))
                    or _num(s.get("max_context_tokens"))
                    or _num(s.get("context_length"))
                    or _num(s.get("context_window"))
                )
                if s_max_ctx is not None and s_max_ctx > 0:
                    row["max_context"] = int(round(s_max_ctx))
                    if self.max_context is None:
                        self.max_context = row["max_context"]
                s_max_tok = _num(s.get("max_tokens")) or _num(s.get("max_completion_tokens"))
                if s_max_tok is not None and s_max_tok > 0:
                    row["max_tokens"] = int(round(s_max_tok))
                s_elapsed = _num(s.get("elapsed_s"))
                if s_elapsed is None:
                    s_elapsed = _num(s.get("elapsed_seconds"))
                if s_elapsed is None:
                    s_elapsed_ms = _num(s.get("elapsed_ms"))
                    if s_elapsed_ms is not None and s_elapsed_ms >= 0:
                        s_elapsed = round(s_elapsed_ms / 1000.0, 1)
                if s_elapsed is not None and s_elapsed >= 0:
                    row["elapsed_s"] = s_elapsed
                s_speed = (
                    _num(s.get("speed_tps"))
                    if _num(s.get("speed_tps")) is not None
                    else _num(s.get("decode_tps"))
                    if _num(s.get("decode_tps")) is not None
                    else _num(s.get("gen_tps"))
                    if _num(s.get("gen_tps")) is not None
                    else _num(s.get("tok_per_s"))
                )
                if s_speed is not None and s_speed >= 0:
                    row["speed_tps"] = round(s_speed, 1)
                s_mem_b = (
                    _num(s.get("memory_bytes"))
                    if _num(s.get("memory_bytes")) is not None
                    else _num(s.get("state_bytes"))
                    if _num(s.get("state_bytes")) is not None
                    else _num(s.get("kv_bytes"))
                    if _num(s.get("kv_bytes")) is not None
                    else _num(s.get("kv_cache_bytes"))
                )
                if s_mem_b is not None and s_mem_b >= 0:
                    row["memory_bytes"] = int(round(s_mem_b))
                else:
                    s_mem_mb = (
                        _num(s.get("memory_mib"))
                        if _num(s.get("memory_mib")) is not None
                        else _num(s.get("memory_mb"))
                        if _num(s.get("memory_mb")) is not None
                        else _num(s.get("kv_mib"))
                        if _num(s.get("kv_mib")) is not None
                        else _num(s.get("kv_mb"))
                        if _num(s.get("kv_mb")) is not None
                        else _num(s.get("kv_cache_mb"))
                    )
                    if s_mem_mb is not None and s_mem_mb >= 0:
                        row["memory_bytes"] = int(round(s_mem_mb * 1024.0 * 1024.0))
                s_pre_done = (
                    _num(s.get("prefill_done"))
                    if _num(s.get("prefill_done")) is not None
                    else _num(s.get("prefilled_tokens"))
                    if _num(s.get("prefilled_tokens")) is not None
                    else _num(s.get("prefill_tokens_done"))
                    if _num(s.get("prefill_tokens_done")) is not None
                    else _num(s.get("prefill_tokens_live"))
                )
                if s_pre_done is not None and s_pre_done >= 0:
                    row["prefill_done"] = int(round(s_pre_done))
                s_pre_tot = (
                    _num(s.get("prefill_total"))
                    or _num(s.get("prefill_tokens_expected"))
                    or _num(s.get("prefill_tokens_total"))
                    or _num(s.get("uncached_tokens"))
                )
                if s_pre_tot is not None and s_pre_tot > 0:
                    row["prefill_total"] = int(round(s_pre_tot))
                sessions.append(row)
        if live_model is not None:
            self.model = live_model
        self.sessions = sessions

    def apply_failure(self, note: str, now: float) -> None:
        rates_res = self.rates.update(None, now)
        self.ok = False
        self.note = note
        self.last_rates = rates_res
        self.last_nm_mem_gb = None
        self.last_nm_gpu_pct = None
        self.last_nm_busy = False
        self.latest = {
            "decode_tps": None,
            "prefill_tps": None,
            "running": 0,
            "waiting": 0,
            "prefilling": 0,
            "memory_gb": None,
            "gpu_pct": None,
            "ttft_p50_ms": self.window_5m["ttft_p50_ms"],
            "ttft_p90_ms": self.window_5m["ttft_p90_ms"],
            "cache_hit_rate": self.window_5m["cache_hit_rate"],
        }
        self._append_series(now, None, None, 0, 0, None, None)
        self.sessions = []

    def to_snapshot_dict(self) -> Dict[str, Any]:
        out = {
            "at": self.at,
            "box": self.box,
            "ok": self.ok,
            "note": self.note,
            "fetched_at": self.fetched_at,
            "latest": dict(self.latest),
            "series": {k: list(v) for k, v in self.series.items()},
            "window_5m": dict(self.window_5m),
            "sessions": [dict(s) for s in self.sessions],
        }
        if self.mem_total_gb is not None:
            out["mem_total_gb"] = self.mem_total_gb
        if self.chip is not None:
            out["chip"] = self.chip
        if self.cpu_cores is not None:
            out["cpu_cores"] = self.cpu_cores
        if self.gpu_cores is not None:
            out["gpu_cores"] = self.gpu_cores
        if self.model is not None:
            out["model"] = self.model
        if self.max_context is not None:
            out["max_context"] = self.max_context
        return out

    def to_node_metrics(self, now: float) -> Dict[str, Any]:
        ages = self.rates._last(now)
        return {
            "fetched_at": self.fetched_at,
            "ok": self.ok,
            "gpu_pct": self.last_nm_gpu_pct,
            "mem_gb": self.last_nm_mem_gb,
            "mem_total_gb": self.mem_total_gb,
            "decode_tps": self.last_rates["dec"],
            "prefill_tps": self.last_rates["pre"],
            "decode_last": ages["dec_last"],
            "prefill_last": ages["pre_last"],
            "decode_last_age": ages["dec_last_age"],
            "prefill_last_age": ages["pre_last_age"],
            "busy": self.last_nm_busy,
        }


class BackendSampler:
    """Polls backend /metrics.json endpoints and computes live rates and 5m windows."""

    def __init__(
        self,
        backends: Iterable[Any],
        *,
        api_key: Optional[str] = None,
        interval_s: float = 1.0,
        history: int = 300,
        fetcher: Optional[Callable[..., Any]] = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._api_key = api_key
        self._interval_s = float(interval_s) if interval_s > 0 else 0.1
        self._history = max(1, int(history))
        self._fetch_fn = _make_fetcher_caller(fetcher)
        self._clock = clock
        self._lock = threading.Lock()
        self._states = [_BackendState(b, self._history) for b in backends]
        self._by_box: Dict[str, List[_BackendState]] = {}
        for st in self._states:
            if st.box:
                self._by_box.setdefault(st.box, []).append(st)
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop_event.clear()
            self._thread = threading.Thread(
                target=self._run_loop,
                name="mlx-router-sampler",
                daemon=True,
            )
            self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        with self._lock:
            t = self._thread
        if t is not None and t.is_alive():
            t.join(timeout=2.0)
        with self._lock:
            if self._thread is t:
                self._thread = None

    def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            t0 = time.monotonic()
            self.sample_once()
            remaining = max(0.0, self._interval_s - (time.monotonic() - t0))
            if self._stop_event.wait(remaining):
                break

    def sample_once(self) -> None:
        if not self._states:
            return
        sample_now = float(self._clock())
        timeout_s = max(self._interval_s, 0.05)
        deadline = time.monotonic() + timeout_s
        expired = threading.Event()

        pending: List[Tuple[_BackendState, threading.Event]] = []
        skipped_busy: List[_BackendState] = []

        for st in self._states:
            with self._lock:
                if st.in_flight:
                    skipped_busy.append(st)
                    continue
                st.in_flight = True
            done = threading.Event()
            pending.append((st, done))
            t = threading.Thread(
                target=self._poll_one,
                args=(st, sample_now, expired, done),
                daemon=True,
            )
            t.start()

        for _, done in pending:
            rem = deadline - time.monotonic()
            if rem > 0:
                done.wait(timeout=rem)

        expired.set()
        with self._lock:
            for st in skipped_busy:
                st.apply_failure("timeout", sample_now)
            for st, done in pending:
                if not done.is_set():
                    st.apply_failure("timeout", sample_now)

    def _poll_one(
        self,
        st: _BackendState,
        sample_now: float,
        expired: threading.Event,
        done: threading.Event,
    ) -> None:
        try:
            res = self._fetch_fn(st.backend, self._api_key, self._interval_s)
            ok, payload, note = _normalize_fetch_result(res)
        except Exception:
            ok, payload, note = False, None, "fetch error"
        finally:
            with self._lock:
                st.in_flight = False
                if not expired.is_set():
                    if ok and payload is not None:
                        st.apply_success(payload, sample_now)
                    else:
                        st.apply_failure(note, sample_now)
                    done.set()

    def snapshot(self) -> Dict[str, Any]:
        now = float(self._clock())
        with self._lock:
            backends_out = {st.name: st.to_snapshot_dict() for st in self._states}
        return {
            "now": now,
            "interval_s": self._interval_s,
            "backends": backends_out,
        }

    def node_metrics(self, box: str) -> Optional[Dict[str, Any]]:
        if not box:
            return None
        matches = self._by_box.get(box)
        if not matches:
            return None
        now = float(self._clock())
        with self._lock:
            chosen = next((st for st in matches if st.ok), matches[0])
            return chosen.to_node_metrics(now)
