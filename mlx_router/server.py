"""Server wiring for mlx-router."""
from __future__ import annotations

import copy
import os
import socket
import threading
from typing import Any, Optional

from mlx_router.config import parse_listen


def _expand_display_paths(display_cfg: dict[str, Any]) -> dict[str, Any]:
    cfg = copy.deepcopy(display_cfg)
    for key in ("ingest_key_file", "state_file"):
        if cfg.get(key) is not None:
            cfg[key] = os.path.expanduser(cfg[key])
    mirror = cfg.get("mirror")
    if isinstance(mirror, dict) and mirror.get("key_file") is not None:
        mirror["key_file"] = os.path.expanduser(mirror["key_file"])
    return cfg


class AppServer:
    """Lifecycle wrapper around RouterServer and background services."""

    def __init__(
        self,
        *,
        httpd: Any,
        router: Any,
        sampler: Any,
        display: Any = None,
        sticky_store: Any = None,
    ) -> None:
        self.httpd = httpd
        self.router = router
        self.sampler = sampler
        self.display = display
        self.sticky_store = sticky_store
        self._lock = threading.Lock()
        self._stop_lock = threading.Lock()
        self._services_started = False
        self._stopped = False
        self._http_thread: Optional[threading.Thread] = None

    @property
    def server_address(self):
        return self.httpd.server_address

    def _start_services(self) -> None:
        with self._lock:
            if self._services_started:
                return
            self._services_started = True
        if self.sticky_store is not None:
            self.sticky_store.start()
        if self.sampler is not None:
            self.sampler.start()
        if self.display is not None:
            self.display.start()

    def start(self) -> "AppServer":
        """Start background services and run the HTTP server in a daemon thread."""
        self._start_services()
        with self._lock:
            if self._http_thread is None:
                t = threading.Thread(
                    target=self.httpd.serve_forever,
                    name="mlx-router-http",
                    daemon=True,
                )
                self._http_thread = t
                t.start()
        return self

    def serve_forever(self) -> None:
        """Start background services and block serving HTTP requests until shutdown."""
        self._start_services()
        try:
            self.httpd.serve_forever()
        finally:
            self.stop()

    def stop(self) -> None:
        """Idempotently shut down the HTTP server and all background services."""
        with self._stop_lock:
            with self._lock:
                if self._stopped:
                    return
                self._stopped = True
                http_thread = self._http_thread

            errors: list[BaseException] = []
            for fn in (
                self.httpd.shutdown,
                self.httpd.server_close,
                self.display.stop if self.display is not None else None,
                self.sampler.stop if self.sampler is not None else None,
                self.sticky_store.stop if self.sticky_store is not None else None,
            ):
                if fn is None:
                    continue
                try:
                    fn()
                except BaseException as exc:  # pragma: no cover - defensive cleanup
                    errors.append(exc)
            if http_thread is not None and http_thread.is_alive():
                http_thread.join(timeout=2.0)
            if errors:
                raise errors[0]

    def __enter__(self) -> "AppServer":
        return self.start()

    def __exit__(self, exc_type, exc, tb) -> None:
        self.stop()


def create_server(cfg: dict[str, Any], *, api_key: Optional[str] = None) -> AppServer:
    """Wire validated configuration into Router, Sampler, DisplayService, and RouterServer."""
    from mlx_router.direct import DirectCache
    from mlx_router.feed import RequestFeed, RequestLog
    from mlx_router.proxy import Handler, RouterServer
    from mlx_router.router import Backend, Router
    from mlx_router.sampler import BackendSampler
    from mlx_router.sticky import StickyStore

    backends = []
    for b in cfg["backends"]:
        extra = {}
        for k in ("chip", "cpu_cores", "gpu_cores"):
            if b.get(k) is not None:
                extra[k] = b[k]
        backends.append(
            Backend(
                b["name"],
                b["url"],
                box=b.get("box", ""),
                mem_total_gb=b.get("mem_total_gb"),
                **extra,
            )
        )

    feed = RequestFeed(size=cfg["feed"]["size"])
    req_log = None
    log_path = cfg["request_log"]["path"]
    if log_path:
        expanded_log = os.path.expanduser(log_path)
        req_log = RequestLog(expanded_log, cfg["request_log"]["max_mb"])
        feed.seed(expanded_log)

    direct_cache = DirectCache(
        backends,
        api_key=api_key,
        ttl_s=cfg["probe_ttl_s"],
    )

    router = Router(
        backends,
        title=cfg["title"],
        api_key=api_key,
        probe_ttl=cfg["probe_ttl_s"],
        sticky_size=cfg["sticky"]["table_size"],
        feed=feed,
        request_log=req_log,
        direct_cache=direct_cache,
    )

    sticky_store = None
    sticky_file = cfg["sticky"]["file"]
    if sticky_file:
        sticky_store = StickyStore(router, os.path.expanduser(sticky_file))
        sticky_store.load()
        router.sticky_store = sticky_store

    sampler = BackendSampler(
        backends,
        api_key=api_key,
        interval_s=cfg["sampler"]["interval_s"],
        history=cfg["sampler"]["history"],
    )

    display = None
    if cfg["display"]["enabled"]:
        from mlx_router.display.service import DisplayService

        display = DisplayService(_expand_display_paths(cfg["display"]), sampler)

    host, port = parse_listen(cfg["listen"])
    server_cls = RouterServer
    if ":" in host:
        class _IPv6RouterServer(RouterServer):
            address_family = socket.AF_INET6

        server_cls = _IPv6RouterServer

    httpd = server_cls((host, port), Handler)
    httpd.router = router
    httpd.sampler = sampler
    httpd.display = display
    httpd.read_s = cfg["read_timeout_s"]
    httpd.prompt_tail_chars = cfg["feed"]["prompt_tail_chars"]

    return AppServer(
        httpd=httpd,
        router=router,
        sampler=sampler,
        display=display,
        sticky_store=sticky_store,
    )
