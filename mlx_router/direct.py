"""Direct-to-server request inspection and bounded parallel TTL cache."""

from __future__ import annotations

import http.client
import json
import threading
import time
from typing import Any, Callable, Dict, Iterable, Optional, Tuple

DIRECT_TIMEOUT_S = 1.0
DIRECT_DEADLINE_S = 2.0

Fetcher = Callable[[Any, Optional[str], float], Tuple[int, bytes, str]]


def _default_fetch_metrics(backend: Any, api_key: Optional[str], timeout: float = DIRECT_TIMEOUT_S) -> Tuple[int, bytes, str]:
    hdrs = {"Connection": "close"}
    if api_key:
        hdrs["Authorization"] = f"Bearer {api_key}"
    conn_cls = http.client.HTTPSConnection if getattr(backend, "scheme", "http") == "https" else http.client.HTTPConnection
    conn = conn_cls(backend.host, backend.port, timeout=timeout)
    try:
        conn.request("GET", "/metrics.json", headers=hdrs)
        resp = conn.getresponse()
        return resp.status, resp.read(), resp.getheader("Content-Type") or "application/json"
    except (OSError, http.client.HTTPException):
        return 502, b"", "application/json"
    finally:
        conn.close()


def _resolve_fetcher(fetcher: Optional[Fetcher]) -> Fetcher:
    if fetcher is not None:
        return fetcher
    try:
        from mlx_router.router import fetch_metrics
        return fetch_metrics
    except ImportError:
        return _default_fetch_metrics


def direct_rows(
    backend: Any,
    api_key: Optional[str],
    timeout: float = DIRECT_TIMEOUT_S,
    fetcher: Optional[Fetcher] = None,
) -> Dict[str, Any]:
    """Fetch a backend's /metrics.json and split `recent_requests` by `router_id`."""
    report: Dict[str, Any] = {
        "at": f"{backend.host}:{backend.port}",
        "available": False,
        "note": "",
        "rows": [],
        "via_router": 0,
        "total": 0,
    }
    fn = _resolve_fetcher(fetcher)
    try:
        status, data, _ = fn(backend, api_key, timeout)
    except (OSError, http.client.HTTPException):
        status, data = 502, b""
    if status != 200:
        report["note"] = "server unreachable" if status == 502 else f"/metrics.json answered {status}"
        return report
    try:
        ring = json.loads(data).get("recent_requests")
    except (ValueError, AttributeError, RecursionError, TypeError):
        ring = None
    if not isinstance(ring, list):
        report["note"] = "server has no recent_requests (needs the request-ring build)"
        return report
    rows = [row for row in ring if isinstance(row, dict)]
    direct = [row for row in rows if not row.get("router_id")]
    report.update(available=True, rows=direct[::-1], via_router=len(rows) - len(direct), total=len(rows))
    return report


class DirectCache:
    """Parallel, deadline-bounded TTL cache for direct-to-server request rows."""

    def __init__(
        self,
        backends: Iterable[Any],
        api_key: Optional[str] = None,
        ttl_s: float = 2.0,
        timeout: float = DIRECT_TIMEOUT_S,
        deadline_s: float = DIRECT_DEADLINE_S,
        fetcher: Optional[Fetcher] = None,
        clock: Callable[[], float] = time.time,
    ):
        self.backends = list(backends)
        self.api_key = api_key
        self.ttl_s = ttl_s
        self.timeout = timeout
        self.deadline_s = deadline_s
        self.fetcher = fetcher
        self.clock = clock
        self._lock = threading.Lock()
        self._cache: Optional[Tuple[float, Dict[str, Dict[str, Any]]]] = None
        self._fetches: Dict[str, threading.Event] = {}

    def _start_fetch(self, backend: Any) -> threading.Event:
        done = threading.Event()

        def run() -> None:
            try:
                done.report = direct_rows(backend, self.api_key, timeout=self.timeout, fetcher=self.fetcher)  # type: ignore[attr-defined]
            except Exception as exc:
                done.report = {  # type: ignore[attr-defined]
                    "at": f"{backend.host}:{backend.port}",
                    "available": False,
                    "note": str(exc),
                    "rows": [],
                    "via_router": 0,
                    "total": 0,
                }
            finally:
                done.set()

        threading.Thread(target=run, name=f"direct-{backend.name}", daemon=True).start()
        return done

    def snapshot(self) -> Dict[str, Dict[str, Any]]:
        """Return per-backend direct request reports, polling expired caches in parallel."""
        with self._lock:
            now = self.clock()
            if self._cache is not None and now < self._cache[0]:
                return self._cache[1]
            for b in self.backends:
                running = self._fetches.get(b.name)
                if running is None or running.is_set():
                    self._fetches[b.name] = self._start_fetch(b)
            deadline = time.monotonic() + self.deadline_s
            for b in self.backends:
                self._fetches[b.name].wait(max(0.0, deadline - time.monotonic()))
            value: Dict[str, Dict[str, Any]] = {}
            for b in self.backends:
                done = self._fetches[b.name]
                if done.is_set():
                    value[b.name] = done.report  # type: ignore[attr-defined]
                else:
                    value[b.name] = {
                        "at": f"{b.host}:{b.port}",
                        "available": False,
                        "rows": [],
                        "via_router": 0,
                        "total": 0,
                        "note": f"/metrics.json did not answer within {self.deadline_s:g} s",
                    }
            self._cache = (self.clock() + self.ttl_s, value)
            return value
