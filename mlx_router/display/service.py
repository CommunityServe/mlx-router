"""DisplayService implementing the docs/plan.md §6 contract."""
from __future__ import annotations

import json
import os
import threading
import time
from typing import Dict, List, Optional

from mlx_router.display import layouts, png
from mlx_router.display.board import LAST_S, RATE_FIELDS, ROTATE_S, SAVE_EVERY_S, TICK_S, TTL_S, Board, Dimmer, Peaks, dim_image
from mlx_router.display.sink import FrameSink

_NUMERIC_INGEST_FIELDS = (
    "gpu",
    "mem_gb",
    "mem_total_gb",
    "running",
    "temp",
    "watts",
    "cpu",
) + RATE_FIELDS


try:
    from mlx_router.util import atomic_write_json as _atomic_write_json
except ImportError:
    def _atomic_write_json(path: str, data: dict) -> None:
        expanded = os.path.expanduser(path)
        parent = os.path.dirname(os.path.abspath(expanded))
        if parent:
            os.makedirs(parent, exist_ok=True)
        tmp = f"{expanded}.{os.getpid()}.{threading.get_ident()}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f)
        os.replace(tmp, expanded)


class DisplayService:
    """Manages cluster display state, rendering, caching, persistence, and mirroring."""

    def __init__(self, cfg: dict, sampler, clock=time.time):
        self.cfg = cfg or {}
        self.sampler = sampler
        self.clock = clock

        nodes = list(self.cfg.get("nodes") or [])
        if not nodes:
            raise ValueError("display.nodes must not be empty")

        layout_cfg = self.cfg.get("layout", "auto")
        if layout_cfg != "auto" and layout_cfg not in layouts.LAYOUTS:
            raise ValueError(f"unknown display layout: {layout_cfg!r}")

        rotate_s = float(self.cfg.get("rotate_s", ROTATE_S))
        ttl_s = float(self.cfg.get("ttl_s", TTL_S))
        self._ingest_key_file: Optional[str] = self.cfg.get("ingest_key_file")
        self._state_file: Optional[str] = self.cfg.get("state_file")

        dim_spec = self.cfg.get("dim")
        tz = self.cfg.get("tz") or "UTC"
        self._dimmer: Optional[Dimmer] = Dimmer(dim_spec, tz) if dim_spec else None

        mirror_cfg = self.cfg.get("mirror") or {}
        self._mirror_enabled: bool = bool(mirror_cfg.get("enabled", False))
        mirror_url = mirror_cfg.get("url")
        mirror_key_file = mirror_cfg.get("key_file")
        self._sink: Optional[FrameSink] = (
            FrameSink(mirror_url, key_file=mirror_key_file, clock=clock)
            if mirror_url
            else None
        )

        self._peaks = Peaks(clock=clock)
        self._board = Board(
            nodes,
            pinned=layout_cfg,
            clock=clock,
            peaks=self._peaks,
            ttl_s=ttl_s,
            rotate_s=rotate_s,
        )

        self._lock = threading.Lock()
        self._tick_seq: int = 0
        self._rgb_cache: Dict[str, bytes] = {}
        self._png_cache: Dict[str, bytes] = {}
        self._state_saved_at: float = 0.0
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

        self._load_state()

    def _load_state(self) -> None:
        if not self._state_file:
            return
        path = os.path.expanduser(self._state_file)
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
        except (FileNotFoundError, OSError, ValueError):
            return
        if not isinstance(data, dict):
            return
        saved_layout = data.get("layout")
        if isinstance(saved_layout, str) and (saved_layout == "auto" or saved_layout in layouts.LAYOUTS):
            self._board.pin(saved_layout)
        saved_mirror = data.get("mirror_enabled")
        if isinstance(saved_mirror, bool):
            self._mirror_enabled = saved_mirror
        saved_peaks = data.get("peaks")
        if isinstance(saved_peaks, dict):
            self._peaks.load_peaks(saved_peaks)

    def _save_state_locked(self) -> None:
        if not self._state_file:
            return
        body = {
            "layout": self._board.pinned,
            "mirror_enabled": self._mirror_enabled,
            "peaks": self._peaks.dump_peaks(),
        }
        try:
            _atomic_write_json(self._state_file, body)
            self._peaks.dirty = False
            self._state_saved_at = self.clock()
        except OSError:
            pass

    def start(self) -> None:
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop_event.clear()
            self._thread = threading.Thread(target=self._run_loop, name="display-tick", daemon=True)
            self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        t = self._thread
        if t is not None and t.is_alive():
            t.join(timeout=2.0)
        with self._lock:
            self._thread = None
            self._save_state_locked()

    def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            started = time.monotonic()
            try:
                self.tick()
            except Exception:
                pass
            elapsed = time.monotonic() - started
            wait_s = max(0.0, TICK_S - elapsed)
            self._stop_event.wait(wait_s)

    def tick(self) -> None:
        """Advance one display tick: poll sampler, update history/peaks, render, mirror."""
        self._board.update_sampler(self.sampler)
        with self._lock:
            self._tick_seq += 1
            self._rgb_cache.clear()
            self._png_cache.clear()
            self._board.tick()

            current_layout = self._board.layout()
            rgb = self._render_rgb_locked(current_layout)

            now = self.clock()
            if self._state_file and self._peaks.dirty and (now - self._state_saved_at >= SAVE_EVERY_S):
                self._save_state_locked()

            mirror_enabled = self._mirror_enabled
            sink = self._sink
            dim_factor = self._dimmer.factor(now) if self._dimmer else 1.0
            dim_floor = self._dimmer.floor if self._dimmer else 40

        if mirror_enabled and sink is not None:
            mirrored = dim_image(rgb, dim_factor, dim_floor) if dim_factor < 1.0 else rgb
            sink.push(mirrored)

    def layouts(self) -> List[str]:
        return list(layouts.LAYOUTS)

    def _render_rgb_locked(self, layout_name: str) -> bytes:
        cached = self._rgb_cache.get(layout_name)
        if cached is not None:
            return cached
        views = self._board.nodes()
        rgb = layouts.render(layout_name, views).tobytes()
        self._rgb_cache[layout_name] = rgb
        return rgb

    def _resolve_layout_locked(self, layout: Optional[str]) -> str:
        name = self._board.layout() if layout is None else layout
        if name not in layouts.LAYOUTS:
            raise ValueError(f"unknown layout: {name!r}")
        return name

    def frame_rgb(self, layout: Optional[str] = None) -> bytes:
        with self._lock:
            name = self._resolve_layout_locked(layout)
            return self._render_rgb_locked(name)

    def frame_png(self, layout: Optional[str] = None) -> bytes:
        with self._lock:
            name = self._resolve_layout_locked(layout)
            cached = self._png_cache.get(name)
            if cached is not None:
                return cached
            rgb = self._render_rgb_locked(name)
            encoded = png.encode_rgb(rgb, layouts.W, layouts.H)
            self._png_cache[name] = encoded
            return encoded

    def state(self, private: bool = False) -> dict:
        self._board.update_sampler(self.sampler)
        with self._lock:
            now = self.clock()
            views, sources, seen_at, rates_seen_at = self._board.nodes_snapshot()
            dim_factor = self._dimmer.factor(now) if self._dimmer else 1.0
            mirror_enabled = self._mirror_enabled
            sink = self._sink
            mirror_info = (
                sink.status(private=private, enabled=mirror_enabled)
                if sink is not None
                else (
                    {
                        "enabled": mirror_enabled,
                        "sent": 0,
                        "last_sent_at": None,
                        "last_ok": None,
                        **({"url": None, "last_error": None} if private else {}),
                    }
                )
            )
            return {
                "layouts": list(layouts.LAYOUTS),
                "layout": self._board.pinned,
                "current": self._board.layout(now),
                "rotate_s": self._board.rotate_s,
                "tick_s": TICK_S,
                "dim_factor": dim_factor,
                "nodes": [
                    {
                        "name": v.name,
                        "state": v.state,
                        "source": sources[v.name],
                        "age": v.age,
                        "seen_at": seen_at[v.name],
                        "rates_seen_at": rates_seen_at[v.name],
                        "gpu": v.gpu,
                        "mem": v.mem,
                        "dec": v.dec,
                        "pre": v.pre,
                        "temp": v.temp,
                        "watts": v.watts,
                        "cpu": v.cpu,
                        "tp": v.tp,
                    }
                    for v in views
                ],
                "mirror": mirror_info,
            }

    def select(self, layout: str) -> dict:
        if not isinstance(layout, str):
            raise ValueError("layout must be a string")
        with self._lock:
            if not self._board.pin(layout):
                raise ValueError(f"unknown layout: {layout!r}")
            self._save_state_locked()
            return {
                "ok": True,
                "layout": self._board.pinned,
                "current": self._board.layout(),
            }

    def set_mirror(self, enabled: bool) -> dict:
        if not isinstance(enabled, bool):
            raise ValueError("enabled must be a boolean")
        with self._lock:
            self._mirror_enabled = enabled
            if not enabled and self._sink is not None:
                self._sink.reset()
            self._save_state_locked()
            return {"ok": True, "enabled": self._mirror_enabled}

    def ingest(self, payload: dict) -> None:
        if not isinstance(payload, dict):
            raise ValueError("ingest payload must be a JSON object")
        node = payload.get("node")
        if not isinstance(node, str) or not node:
            raise ValueError("ingest payload missing valid 'node'")
        for field_name in _NUMERIC_INGEST_FIELDS:
            if field_name in payload:
                val = payload[field_name]
                if val is not None and (isinstance(val, bool) or not isinstance(val, (int, float))):
                    raise ValueError(f"ingest field {field_name!r} must be a number or null")
        if "worker" in payload and payload["worker"] is not None and not isinstance(payload["worker"], bool):
            raise ValueError("ingest field 'worker' must be a boolean")
        if "follows" in payload and payload["follows"] is not None and not isinstance(payload["follows"], str):
            raise ValueError("ingest field 'follows' must be a string or null")

        err = self._board.ingest(payload)
        if err:
            raise ValueError(err)
        with self._lock:
            self._rgb_cache.clear()
            self._png_cache.clear()

    def ingest_key(self) -> Optional[str]:
        if not self._ingest_key_file:
            return None
        path = os.path.expanduser(self._ingest_key_file)
        try:
            with open(path, "r", encoding="utf-8") as f:
                key = f.read().strip()
        except OSError:
            return None
        return key or None
