"""Board state machine, Peaks learning, Dimmer, and RGB888 dimming."""
from __future__ import annotations

import json
import math
import os
import re
import threading
import time
from collections import deque
from datetime import datetime
from typing import Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from mlx_router.display import layouts
from mlx_router.display.layouts import ABSENT, IDLE, LIVE, STALE, Node

TTL_S = 10
TICK_S = 1.0
ROTATE_S = 15
BUSY_TPS = 0.5
LAST_S = 30
RATE_FIELDS = ("dec", "pre", "dec_last", "pre_last", "dec_last_age", "pre_last_age")
LAST_FIELDS = ("dec_last", "pre_last")

HALF_LIFE_S = 3 * 86400
HOLD = 3
LEARN_N = 60
SAVE_EVERY_S = 60

NIGHT_FLOOR = 40
FLOOR_SLOPE = 0.5
MIN_SLOPE = 0.025
CONTENT_MIN = 50


def number(v, lo=0.0, hi=1e9) -> Optional[float]:
    if isinstance(v, bool) or not isinstance(v, (int, float)) or v != v:
        return None
    return float(min(hi, max(lo, v)))


def _finite(x) -> bool:
    try:
        return math.isfinite(x)
    except OverflowError:
        return False


class Peaks:
    """Each metric's usual peak, learned by watching."""

    def __init__(self, path: str = "", clock=time.time):
        self.path, self.clock = path, clock
        self.peak: Dict[Tuple[str, str], List] = {}
        self.runs: Dict[Tuple[str, str], List] = {}
        self.dirty, self.saved_at, self.failing = False, 0.0, False
        if path:
            self.load()

    def _decayed(self, entry, now: float) -> float:
        return entry[0] * 0.5 ** (max(0.0, now - entry[1]) / HALF_LIFE_S)

    def observe(self, key: str, metric: str, value: Optional[float], tick: int) -> None:
        if not value or value <= 0:
            return
        slot = (key, metric)
        run = self.runs.get(slot)
        if run is None or run[0] != tick - 1:
            run = self.runs[slot] = [tick, deque(maxlen=HOLD)]
        run[0] = tick
        run[1].append(value)
        if len(run[1]) < HOLD:
            return
        held, now = min(run[1]), self.clock()
        entry = self.peak.get(slot)
        self.peak[slot] = (
            [held, now, 1]
            if entry is None
            else [max(self._decayed(entry, now), held), now, entry[2] + 1]
        )
        self.dirty = True

    def get(self, key: str, metric: str, seed):
        entry = self.peak.get((key, metric))
        if entry is None or entry[2] < LEARN_N:
            return seed
        return self._decayed(entry, self.clock())

    def dump_peaks(self) -> Dict[str, List]:
        return {f"{k}|{m}": list(e) for (k, m), e in self.peak.items()}

    def load_peaks(self, raw) -> None:
        for name, entry in raw.items() if isinstance(raw, dict) else []:
            key, _, metric = name.rpartition("|")
            ok = (
                key
                and metric
                and isinstance(entry, list)
                and len(entry) == 3
                and all(isinstance(x, (int, float)) and not isinstance(x, bool) and _finite(x) for x in entry)
                and entry[0] > 0
            )
            if ok:
                self.peak[(key, metric)] = [float(entry[0]), float(entry[1]), int(entry[2])]

    def save_if_due(self) -> bool:
        now = self.clock()
        if not (self.path and self.dirty and now - self.saved_at >= SAVE_EVERY_S):
            return False
        body = {"peaks": self.dump_peaks()}
        tmp = f"{self.path}.tmp"
        try:
            parent = os.path.dirname(os.path.abspath(self.path))
            if parent:
                os.makedirs(parent, exist_ok=True)
            with open(tmp, "w") as f:
                json.dump(body, f)
            os.replace(tmp, self.path)
        except OSError:
            self.failing = True
            return False
        self.dirty, self.saved_at, self.failing = False, now, False
        return True

    def load(self) -> None:
        try:
            with open(self.path) as f:
                raw = json.load(f).get("peaks", {})
        except (FileNotFoundError, OSError, ValueError, AttributeError):
            return
        self.load_peaks(raw)


class Board:
    """Cluster display state machine supporting agent reports and backend sampler fallback."""

    def __init__(
        self,
        names: List[str],
        pinned: str = "auto",
        rotation=None,
        clock=time.time,
        peaks: Optional[Peaks] = None,
        ttl_s: float = TTL_S,
        rotate_s: float = ROTATE_S,
    ):
        self.names = list(names)
        if not self.names:
            raise ValueError("a board needs at least one node")
        self.clock = clock
        self.lock = threading.Lock()
        self.ttl_s = ttl_s
        self.rotate_s = rotate_s
        self.reports: Dict[str, dict] = {}
        self.seen: Dict[str, float] = {}
        self.sampler_reports: Dict[str, dict] = {}
        self.sampler_seen: Dict[str, float] = {}
        self.hist = {n: deque(maxlen=layouts.HIST) for n in self.names}
        self.pinned = pinned
        self.rotation = list(rotation) if rotation else list(layouts.LAYOUTS)
        self.started = clock()
        self.peaks = peaks if peaks is not None else Peaks(clock=clock)
        self.ticks = 0

    def ingest(self, body: dict) -> Optional[str]:
        """Store one agent report; returns an error string or None."""
        name = body.get("node")
        if name not in self.names:
            return "unknown node"
        report = {
            "gpu": number(body.get("gpu"), 0, 100),
            "mem_gb": number(body.get("mem_gb")),
            "mem_total_gb": number(body.get("mem_total_gb")),
            "running": number(body.get("running")),
        }
        report.update({k: number(body.get(k)) for k in RATE_FIELDS})
        temp = body.get("temp")
        report["temp"] = (
            float(temp)
            if (isinstance(temp, (int, float)) and not isinstance(temp, bool) and 10 <= temp <= 130)
            else None
        )
        for field_name, in_range in (("watts", lambda v: 0 < v <= 1000), ("cpu", lambda v: 0 <= v <= 100)):
            v = body.get(field_name)
            report[field_name] = (
                float(v)
                if (isinstance(v, (int, float)) and not isinstance(v, bool) and in_range(v))
                else None
            )
        follows = body.get("follows")
        report["worker"] = body.get("worker") is True
        report["follows"] = follows if follows in self.names else None
        with self.lock:
            self.reports[name] = report
            self.seen[name] = self.clock()
        return None

    def update_sampler(self, sampler) -> None:
        """Poll sampler.node_metrics(box) for each configured node and cache fresh results."""
        if sampler is None:
            return
        updates = {}
        for name in self.names:
            nm = sampler.node_metrics(name)
            if isinstance(nm, dict) and nm.get("ok") and nm.get("fetched_at") is not None:
                updates[name] = (float(nm["fetched_at"]), dict(nm))
        if updates:
            with self.lock:
                for name, (ts, nm) in updates.items():
                    self.sampler_reports[name] = nm
                    self.sampler_seen[name] = ts

    def nodes(self) -> List[Node]:
        views, _ = self.nodes_with_sources()
        return views

    def nodes_snapshot(self) -> Tuple[List[Node], Dict[str, str], Dict[str, Optional[float]]]:
        """Atomically snapshot node views, active sources, and observation timestamps under one lock."""
        with self.lock:
            now = self.clock()
            views = []
            sources: Dict[str, str] = {}
            seen_at: Dict[str, Optional[float]] = {}
            for n in self.names:
                view, src = self._view_with_source(n, now)
                views.append(view)
                sources[n] = src
                if src == "agent":
                    seen_at[n] = self.seen.get(n)
                elif src == "sampler":
                    seen_at[n] = self.sampler_seen.get(n)
                else:
                    seen_at[n] = None
            self._mirror_snapshot(views, seen_at)
            self._attach_peaks(views)
            return views, sources, seen_at

    def nodes_with_sources(self) -> Tuple[List[Node], Dict[str, str]]:
        views, sources, _ = self.nodes_snapshot()
        return views, sources

    @staticmethod
    def peak_key(view: Node, views: List[Node]) -> str:
        leader = view.tp or view.name
        return f"{leader}/{1 + sum(1 for v in views if v.tp == leader)}"

    def _attach_peaks(self, views: List[Node]) -> None:
        for v in views:
            if v.fresh:
                key = self.peak_key(v, views)
                v.dec_peak = self.peaks.get(key, "dec", None)
                v.pre_peak = self.peaks.get(key, "pre", None)

    def _mirror_snapshot(self, views: List[Node], seen_at: Dict[str, Optional[float]]) -> None:
        by_name = {v.name: v for v in views}
        initial_seen = dict(seen_at)
        is_worker = {n: bool((self.reports.get(n) or {}).get("worker")) for n in self.names}
        servers = [v for v in views if v.fresh and not is_worker[v.name]]
        for v in views:
            if not is_worker[v.name] or not v.fresh:
                continue
            named = self.reports[v.name]["follows"]
            lead = by_name.get(named) if named else max(servers, key=lambda s: s.activity, default=None)
            if lead is None or not lead.fresh or is_worker[lead.name]:
                continue
            v.dec, v.pre, v.dec_last, v.pre_last = lead.dec, lead.pre, lead.dec_last, lead.pre_last
            v.state, v.tp = lead.state, lead.name
            own_ts = initial_seen.get(v.name)
            lead_ts = initial_seen.get(lead.name)
            if own_ts is not None and lead_ts is not None:
                seen_at[v.name] = max(own_ts, lead_ts)
            elif lead_ts is not None:
                seen_at[v.name] = lead_ts

    def _view_from_agent(self, name: str, now: float) -> Node:
        node = Node(name, hist=list(self.hist[name]))
        node.age = max(0, int(now - self.seen[name]))
        if node.age > self.ttl_s:
            node.state = STALE
            return node
        r = self.reports[name]
        node.gpu, node.dec, node.pre, node.temp = r["gpu"], r["dec"], r["pre"], r["temp"]
        node.watts, node.cpu = r["watts"], r["cpu"]
        node.dec_last, node.pre_last = r["dec_last"], r["pre_last"]
        if r["mem_gb"] is not None and r["mem_total_gb"]:
            node.mem = min(100.0, 100.0 * r["mem_gb"] / r["mem_total_gb"])
        busy = (r["running"] or 0) > 0 or (node.dec or 0) > BUSY_TPS or (node.pre or 0) > BUSY_TPS
        node.state = LIVE if busy else IDLE
        for k in LAST_FIELDS:
            measured_ago = r[k + "_age"]
            if measured_ago is None or measured_ago + (now - self.seen[name]) > LAST_S:
                setattr(node, k, None)
        return node

    def _view_from_sampler(self, name: str, now: float) -> Node:
        node = Node(name, hist=list(self.hist[name]))
        seen_at = self.sampler_seen[name]
        node.age = max(0, int(now - seen_at))
        if node.age > self.ttl_s:
            node.state = STALE
            return node
        r = self.sampler_reports[name]
        node.gpu = number(r.get("gpu_pct"), 0, 100)
        node.dec = number(r.get("decode_tps"))
        node.pre = number(r.get("prefill_tps"))
        node.dec_last = number(r.get("decode_last"))
        node.pre_last = number(r.get("prefill_last"))
        mem_gb = number(r.get("mem_gb"))
        mem_total = number(r.get("mem_total_gb"))
        if mem_gb is not None and mem_total:
            node.mem = min(100.0, 100.0 * mem_gb / mem_total)
        busy = bool(r.get("busy")) or (node.dec or 0) > BUSY_TPS or (node.pre or 0) > BUSY_TPS
        node.state = LIVE if busy else IDLE
        for dst, age_key in (("dec_last", "decode_last_age"), ("pre_last", "prefill_last_age")):
            if age_key in r:
                measured_ago = number(r.get(age_key))
                if measured_ago is None or measured_ago + (now - seen_at) > LAST_S:
                    setattr(node, dst, None)
        return node

    def _view_with_source(self, name: str, now: float) -> Tuple[Node, str]:
        has_agent = name in self.seen
        has_sampler = name in self.sampler_seen
        if has_agent:
            agent_view = self._view_from_agent(name, now)
            if agent_view.fresh:
                return agent_view, "agent"
            if has_sampler:
                sampler_view = self._view_from_sampler(name, now)
                if sampler_view.fresh or self.sampler_seen[name] > self.seen[name]:
                    return sampler_view, "sampler"
            return agent_view, "agent"
        if has_sampler:
            return self._view_from_sampler(name, now), "sampler"
        return Node(name, hist=list(self.hist[name])), "none"

    def tick(self) -> List[Node]:
        """Append every fresh node's sample to its history and observe peaks."""
        self.ticks += 1
        views = self.nodes()
        for n in views:
            if n.fresh:
                self.hist[n.name].append((n.dec or 0.0, n.gpu or 0.0, n.pre or 0.0))
            if n.state == LIVE and n.tp is None:
                key = self.peak_key(n, views)
                self.peaks.observe(key, "dec", n.dec, self.ticks)
                self.peaks.observe(key, "pre", n.pre, self.ticks)
        return views

    def layout(self, now: Optional[float] = None) -> str:
        if self.pinned != "auto":
            return self.pinned
        now = self.clock() if now is None else now
        return self.rotation[int((now - self.started) // self.rotate_s) % len(self.rotation)]

    def pin(self, name: str) -> bool:
        if name != "auto" and name not in layouts.LAYOUTS:
            return False
        self.pinned = name
        return True

    def frame(self):
        name = self.layout()
        return name, layouts.render(name, self.nodes())


class Dimmer:
    """Scales mirrored frames in a daily window: HH:MM-HH:MM@LEVEL[:FLOOR]."""

    SPEC = re.compile(r"^(\d{1,2}):(\d{2})-(\d{1,2}):(\d{2})@(\d(?:\.\d+)?)(?::(\d{1,3}))?$")

    def __init__(self, spec: str, tz: str = "UTC"):
        m = self.SPEC.match(spec or "")
        if not m:
            raise ValueError(f"dim spec {spec!r} is not HH:MM-HH:MM@LEVEL[:FLOOR], for example 20:00-07:30@0.25")
        h1, m1, h2, m2 = (int(g) for g in m.groups()[:4])
        if h1 > 23 or h2 > 23 or m1 > 59 or m2 > 59:
            raise ValueError(f"dim spec {spec!r} has a time that is not on the clock")
        self.floor = NIGHT_FLOOR if m.group(6) is None else int(m.group(6))
        if self.floor > 255:
            raise ValueError(f"dim floor {self.floor} must be 0 to 255")
        self.start, self.end, self.level = h1 * 60 + m1, h2 * 60 + m2, float(m.group(5))
        if self.start == self.end:
            raise ValueError(f"dim spec {spec!r} starts and ends at the same minute")
        if not 0 < self.level <= 1:
            raise ValueError(f"dim level {self.level} must be above 0 and at most 1")
        try:
            self.tz = ZoneInfo(tz or "UTC")
        except (ZoneInfoNotFoundError, ValueError):
            raise ValueError(f"unknown time zone {tz!r}") from None

    def factor(self, now: float) -> float:
        local = datetime.fromtimestamp(now, self.tz)
        minute = local.hour * 60 + local.minute
        inside = self.start <= minute < self.end if self.start < self.end else minute >= self.start or minute < self.end
        return self.level if inside else 1.0


def dim_image(rgb, factor: float, floor: int = NIGHT_FLOOR) -> bytes:
    """Dim a raw RGB888 byte buffer by brightest channel with a content luminance floor."""
    raw = rgb.tobytes() if hasattr(rgb, "tobytes") else bytes(rgb)
    if factor >= 1.0:
        return raw
    out = bytearray(raw)
    slope = max(factor * FLOOR_SLOPE, MIN_SLOPE)
    cache: Dict[Tuple[int, int, int], Tuple[int, int, int]] = {}
    for i in range(0, len(out), 3):
        r, g, b = out[i], out[i + 1], out[i + 2]
        if not (r or g or b):
            continue
        key = (r, g, b)
        mapped = cache.get(key)
        if mapped is None:
            top = max(r, g, b)
            target = factor * top
            if top >= CONTENT_MIN:
                target = max(target, floor + (top - CONTENT_MIN) * slope)
            k = min(1.0, target / top)
            mapped = (
                min(255, int(r * k + 0.5)),
                min(255, int(g * k + 0.5)),
                min(255, int(b * k + 0.5)),
            )
            cache[key] = mapped
        out[i], out[i + 1], out[i + 2] = mapped
    return bytes(out)
