"""Atomic persistence for the router sticky conversation table."""
from __future__ import annotations

import json
import os
import threading
from collections import OrderedDict

STICKY_SAVE_S = 30.0


def _write_json_atomic(path: str, data: object) -> None:
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    tmp = f"{path}.tmp.{os.getpid()}.{threading.get_ident()}"
    with open(tmp, "w", encoding="utf-8") as stream:
        json.dump(data, stream, separators=(",", ":"))
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(tmp, path)


class StickyStore:
    """Periodically persists and restores a Router's sticky table atomically."""

    def __init__(self, router, path: str, save_interval_s: float = STICKY_SAVE_S) -> None:
        self.router = router
        self.path = path
        self.save_interval_s = save_interval_s
        self.saves = 0
        self.errors = 0
        self.loaded = 0
        self.stop_event = threading.Event()
        self.last_saved = None
        self.meta_saved_generation = 0
        self.thread: threading.Thread | None = None

    def load(self) -> None:
        valid = {b.name for b in self.router.backends}
        try:
            with open(self.path, "r", encoding="utf-8") as stream:
                data = json.load(stream)
            if not isinstance(data, dict) or any(
                not isinstance(k, str) or not isinstance(v, str) for k, v in data.items()
            ):
                raise ValueError("sticky table must be an object of strings")
            entries = [(k, v) for k, v in data.items() if v in valid]
            limit = max(0, self.router.size)
            trimmed = entries[-limit:] if limit else []
            with self.router.lock:
                self.router.table = OrderedDict(trimmed)
            try:
                with open(self.path + ".meta", "r", encoding="utf-8") as stream:
                    meta = json.load(stream)
                if isinstance(meta, dict):
                    with self.router.lock:
                        self.router.key_meta = OrderedDict(
                            (key, value)
                            for key, value in meta.items()
                            if key in self.router.table
                            and isinstance(value, dict)
                            and isinstance(value.get("last"), (int, float))
                            and (value.get("tokens") is None or isinstance(value.get("tokens"), int))
                        )
                        self.router.key_meta_generation = 0
                        self.meta_saved_generation = 0
            except (OSError, ValueError):
                pass
            with self.router.lock:
                self.loaded = len(self.router.table)
                self.last_saved = list(self.router.table.items())
        except (OSError, ValueError):
            with self.router.lock:
                self.router.table.clear()
                self.last_saved = []

    def snapshot(self) -> list[tuple[str, str]]:
        with self.router.lock:
            return list(self.router.table.items())

    def save(self, force: bool = False) -> None:
        data = self.snapshot()
        if not force and data == self.last_saved:
            return
        try:
            _write_json_atomic(self.path, OrderedDict(data))
            self.last_saved = data
            self.saves += 1
        except OSError:
            self.errors += 1

    def save_meta(self, force: bool = False) -> None:
        with self.router.lock:
            generation = self.router.key_meta_generation
            if not force and generation == self.meta_saved_generation:
                return
            data = OrderedDict((key, dict(value)) for key, value in self.router.key_meta.items())
        try:
            _write_json_atomic(self.path + ".meta", data)
            with self.router.lock:
                self.meta_saved_generation = generation
        except OSError:
            self.errors += 1

    def run(self) -> None:
        while not self.stop_event.wait(self.save_interval_s):
            self.save()
            self.save_meta()

    def start(self) -> None:
        if self.thread is not None and self.thread.is_alive():
            return
        self.stop_event.clear()
        self.thread = threading.Thread(target=self.run, name="sticky-save", daemon=True)
        self.thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        if self.thread is not None:
            self.thread.join(timeout=max(1.0, self.save_interval_s + 1.0))
            self.thread = None
        self.save(force=True)
        self.save_meta(force=True)

    def stats(self) -> dict[str, object]:
        return {
            "path": self.path,
            "saves": self.saves,
            "errors": self.errors,
            "loaded": self.loaded,
        }
