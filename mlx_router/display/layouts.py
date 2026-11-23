"""128x64 layouts for a cluster of up to four nodes.

Port of pixoticker/board/layouts.py onto pure-Python Canvas (zero Pillow).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import List, Optional

from mlx_router.display import font46 as font
from mlx_router.display.canvas import BG, FG, TRACK, Canvas, H, W

DIM = (95, 95, 95)
RULE = (30, 30, 30)
GPU_C = (0, 200, 255)
MEM_C = (190, 100, 255)
MEM_HOT = (255, 90, 70)
TEMP_WARM = (255, 160, 0)
WATT_C = (190, 200, 215)    # system watts: neutral, so it never reads as the amber of prefill
CPU_C = (150, 170, 255)     # CPU percent
TEMP_WARN_C, TEMP_HOT_C = 70.0, 85.0   # white below, amber from 70, red from 85
DEC_C = (0, 225, 120)
PRE_C = (255, 190, 40)
BAD = (255, 80, 80)

DEC_FULL = 150.0    # tok/s floor of the decode history scale, and the focus bar's scale until a peak is learned
PRE_FULL = 3000.0   # the focus bar's prefill scale until a peak is learned
RATE_BAR_W = 60     # the focus view's decode and prefill bars
ROWS_BAR_W = 88     # rows: GPU and memory bars, leaving the right edge for watts and CPU
FOCUS_BAR_W = 64    # focus: the same, leaving room for the GPU, CPU and memory percentages
HIST = 36           # samples a sparkline shows
MEM_WARN = 90       # memory turns red when the figure on the panel is above this
BAR_X, BAR_W = 34, 8    # spark: the GPU and memory bars beside their numbers
SUMMARY_X = (1, 22, 43, 64, 85)   # the cluster bar's first five figures, 21 px apart; prefill ends the row at 126

LIVE, IDLE, STALE, ABSENT = "live", "idle", "stale", "absent"


@dataclass
class Node:
    name: str
    state: str = ABSENT
    gpu: Optional[float] = None
    mem: Optional[float] = None          # percent
    dec: Optional[float] = None
    pre: Optional[float] = None
    dec_last: Optional[float] = None
    pre_last: Optional[float] = None
    age: int = 0
    hist: List = field(default_factory=list)   # [(dec, gpu, pre), ...] oldest first
    tp: Optional[str] = None   # a tensor-parallel worker: the node whose rates it shows
    temp: Optional[float] = None   # GPU degrees C, from the node's agent
    watts: Optional[float] = None   # whole-machine power draw in watts (SMC PD0R)
    cpu: Optional[float] = None   # CPU busy percent, 0 to 100
    dec_peak: Optional[float] = None   # the usual peak of each rate, learned by the board
    pre_peak: Optional[float] = None

    @property
    def tag(self):
        digits = "".join(ch for ch in self.name if ch.isdigit())
        return "S" + digits if digits else self.name[:2].upper()

    @property
    def fresh(self):
        return self.state in (LIVE, IDLE)

    @property
    def activity(self):
        return (self.dec or 0) + (self.pre or 0) * 0.1 if self.fresh else -1.0


def rate(v):
    """At most four characters, capped at 999K."""
    if v is None:
        return "--"
    v = min(v, 999_000)
    if v < 10:
        return f"{v:.1f}"
    if v < 1000:
        return f"{v:.0f}"
    if round(v / 1000, 1) < 10:
        return f"{v / 1000:.1f}K"
    return f"{v / 1000:.0f}K"


def pct(v):
    """Two digits and a sign, shown as 99% at most."""
    return "--" if v is None else f"{min(v, 99):02.0f}%"


def dim(color, k=0.35):
    return tuple(int(c * k) for c in color)


def shown(node, key, color):
    """(text, colour) for a rate."""
    if not node.fresh:
        return "--", DIM
    live, last = getattr(node, key), getattr(node, key + "_last")
    if live:
        return rate(live), color
    if node.state != LIVE and last:
        return rate(last), dim(color, 0.6)
    return ("--", DIM) if live is None else ("0", dim(color, 0.6))


def temp_text(temp):
    if temp is None:
        return None
    return f"{temp:.0f}C", MEM_HOT if temp >= TEMP_HOT_C else TEMP_WARM if temp >= TEMP_WARN_C else FG


def watts_text(watts):
    return None if watts is None else (f"{min(watts, 999):.0f}W", WATT_C)


def cpu_text(cpu):
    return None if cpu is None else ("C" + pct(cpu), CPU_C)


STAT_W = 5 * font.ADVANCE


def stats_width(parts):
    return len(parts) * STAT_W


def draw_stats(c, x, y, parts):
    for part in parts:
        if part:
            c.text_right(x + STAT_W, y, *part)
        x += STAT_W
    return x


def mem_colour(mem):
    return MEM_HOT if mem is not None and round(mem) > MEM_WARN else MEM_C


def bar_colors(node):
    if not node.fresh:
        return DIM, DIM
    return GPU_C, mem_colour(node.mem)


def loads(node):
    gc, mc = bar_colors(node)
    return [(f"G{pct(node.gpu)}", gc), cpu_text(node.cpu), (f"M{pct(node.mem)}", mc)]


def hardware(node):
    return [temp_text(node.temp), watts_text(node.watts)]


def status_text(node):
    if node.state == STALE:
        return f"STALE {node.age}s" if node.age < 100 else "STALE"
    return "--" if node.state == ABSENT else ""


def frac(v):
    return (v or 0) / 100.0


def rows(nodes):
    c = Canvas()
    for i, n in enumerate(nodes[:4]):
        y = i * 16
        gc, mc = bar_colors(n)
        c.text(1, y + 1, n.tag, FG if n.fresh else DIM)
        if n.fresh:
            draw_stats(c, 12, y + 1, loads(n))
            dt, dc = shown(n, "dec", DEC_C)
            pt, pc = shown(n, "pre", PRE_C)
            c.text_right(94, y + 1, "D" + dt, dc)
            c.text_right(126, y + 1, "P" + pt, pc)
        else:
            c.text(14, y + 1, status_text(n), BAD if n.state == STALE else DIM)
        c.hbar(1, y + 8, ROWS_BAR_W, 3, frac(n.gpu) if n.fresh else 0, gc)
        c.hbar(1, y + 12, ROWS_BAR_W, 3, frac(n.mem) if n.fresh else 0, mc)
        if n.fresh:
            parts = hardware(n)
            draw_stats(c, 126 - stats_width(parts), y + 9, parts)
    return c


def cols(nodes):
    c = Canvas()
    draw_summary(c, nodes)
    for i, n in enumerate(nodes[:4]):
        x = i * 32
        gc, mc = bar_colors(n)
        c.text_center(x + 16, 9, n.tag, FG if n.fresh else DIM)
        c.vbar(x + 4, 16, 10, 19, frac(n.gpu) if n.fresh else 0, gc)
        c.vbar(x + 18, 16, 10, 19, frac(n.mem) if n.fresh else 0, mc)
        if i:
            c.rect(x - 1, 8, 1, H - 8, RULE)
        if not n.fresh:
            word = status_text(n).split()
            for k, part in enumerate(word):
                c.text_center(x + 16, 44 + k * 7, part, BAD if n.state == STALE else DIM)
            continue
        dt, dc = shown(n, "dec", DEC_C)
        pt, pc = shown(n, "pre", PRE_C)
        c.text(x + 3, 37, f"G{pct(n.gpu)}", gc)
        c.text(x + 3, 44, f"M{pct(n.mem)}", mc)
        c.text(x + 3, 51, "D" + dt, dc)
        c.text(x + 3, 58, "P" + pt, pc)
    return c


def quad(nodes):
    c = Canvas()
    draw_summary(c, nodes)
    c.rect(63, 8, 1, H - 8, RULE)
    c.rect(0, 35, W, 1, RULE)
    for i, n in enumerate(nodes[:4]):
        x, y = (i % 2) * 64, 8 + (i // 2) * 28
        gc, mc = bar_colors(n)
        c.text(x + 3, y + 1, n.tag, FG if n.fresh else DIM)
        if not n.fresh:
            c.text(x + 16, y + 1, status_text(n), BAD if n.state == STALE else DIM)
            continue
        draw_stats(c, x + 13, y + 1, hardware(n))
        dt, dc = shown(n, "dec", DEC_C)
        pt, pc = shown(n, "pre", PRE_C)
        c.big(x + 3, y + 8, dt, dc, scale=2)
        if len(dt) <= 4:
            c.text(x + 5 + len(dt) * 2 * font.ADVANCE, y + 8, "D", dim(dc, 0.6))
        c.text_right(x + 62, y + 8, "P" + pt, pc)
        draw_stats(c, x + 3, y + 21, loads(n))
        c.vbar(x, y, 1, 27, frac(n.gpu), gc)
        c.vbar(x + 1, y, 1, 27, frac(n.mem), mc)
    return c


def totals(nodes):
    live = [n for n in nodes[:4] if n.fresh and n.tp is None]
    return sum(n.dec or 0 for n in live), sum(n.pre or 0 for n in live)


def total_text(value, color):
    return ("D" if color == DEC_C else "P") + (rate(value) if value else "0"), color if value else dim(color, 0.6)


def average(nodes, key):
    values = [getattr(n, key) for n in nodes[:4] if n.fresh and getattr(n, key) is not None]
    return sum(values) / len(values) if values else None


def watts_total(nodes):
    readings = [n.watts for n in nodes[:4] if n.fresh and n.watts is not None]
    if not readings:
        return None
    watts = sum(readings)
    return (f"{watts:.0f}W" if round(watts) < 1000 else f"{min(watts / 1000, 9.9):.1f}KW"), WATT_C


def summary_parts(nodes):
    live = any(n.fresh for n in nodes[:4])
    gpu, cpu, mem = (average(nodes, key) for key in ("gpu", "cpu", "mem"))
    cpu_part = None if cpu is None else ("C" + pct(cpu), CPU_C)
    colours = (GPU_C, mem_colour(mem)) if live else (DIM, DIM)
    dec_all, pre_all = totals(nodes)
    return [("G" + pct(gpu), colours[0]), cpu_part, ("M" + pct(mem), colours[1]), watts_total(nodes),
            total_text(dec_all, DEC_C), total_text(pre_all, PRE_C)]


def draw_summary(c, nodes):
    *left, prefill = summary_parts(nodes)
    for x, part in zip(SUMMARY_X, left):
        if part:
            c.text(x, 1, *part)
    c.text_right(126, 1, *prefill)
    c.rect(0, 7, W, 1, RULE)


def area(c, x, y, w, h, samples, peak, color):
    c.rect(x, y, w, h, (10, 10, 14))
    for k, value in enumerate(samples[-w:]):
        bar = round((h - 1) * min(1.0, (value or 0) / peak))
        if bar:
            c.rect(x + w - len(samples[-w:]) + k, y + h - bar, 1, bar, dim(color, 0.6))


def spark(nodes):
    c = Canvas()
    x0, wid = 43, HIST
    draw_summary(c, nodes)
    shared = max([DEC_FULL / 2] + [s[0] or 0 for n in nodes[:4] for s in n.hist])
    for i, n in enumerate(nodes[:4]):
        y = 8 + i * 14
        gc, mc = bar_colors(n)
        c.text(1, y + 4, n.tag, FG if n.fresh else DIM)
        if not n.fresh:
            c.text(14, y + 4, status_text(n), BAD if n.state == STALE else DIM)
            continue
        c.text(14, y + 1, f"G{pct(n.gpu)}", gc)
        c.text(14, y + 7, f"M{pct(n.mem)}", mc)
        c.hbar(BAR_X, y + 2, BAR_W, 3, frac(n.gpu), gc)
        c.hbar(BAR_X, y + 8, BAR_W, 3, frac(n.mem), mc)
        pt, pc = shown(n, "pre", PRE_C)
        dt, dc = shown(n, "dec", DEC_C)
        samples = n.hist[-wid:]
        area(c, x0, y + 1, wid, 12, [s[0] for s in samples], shared, DEC_C)
        for k, (_, gpu, pre, *_) in enumerate(samples):
            col = x0 + wid - len(samples) + k
            c.d.point((col, y + 12 - round(11 * frac(gpu))), fill=gc)
            if pre:
                c.rect(col, y + 11, 1, 2, PRE_C)
        draw_stats(c, x0 + wid + 3, y + 1, [watts_text(n.watts)])
        draw_stats(c, x0 + wid + 3, y + 7, [cpu_text(n.cpu)])
        c.text_right(126, y + 1, "D" + dt, dc)
        c.text_right(126, y + 7, "P" + pt, pc)
    return c


def focus(nodes):
    c = Canvas()
    draw_summary(c, nodes)
    live = [n for n in nodes[:4] if n.fresh]
    top = max(live, key=lambda n: n.activity) if live else nodes[0]
    gc, mc = bar_colors(top)
    c.text(1, 30, top.tag, FG if top.fresh else DIM)
    if top.fresh:
        dt, dc = shown(top, "dec", DEC_C)
        pt, pc = shown(top, "pre", PRE_C)
        c.big(1, 10, dt, dc, scale=3)
        c.text(13, 30, "DECODE TOK/S", DIM)
        c.big(66, 10, pt, pc, scale=3)
        c.text(66, 30, "PREFILL TOK/S", DIM)
        live_dec, live_pre = top.dec or 0, top.pre or 0
        c.hbar(1, 37, RATE_BAR_W, 2, live_dec / (top.dec_peak or DEC_FULL), DEC_C)
        c.hbar(66, 37, RATE_BAR_W, 2, live_pre / (top.pre_peak or PRE_FULL), PRE_C)
        c.hbar(1, 40, FOCUS_BAR_W, 2, frac(top.gpu), gc)
        c.hbar(1, 43, FOCUS_BAR_W, 2, frac(top.mem), mc)
        parts = loads(top)
        draw_stats(c, 126 - stats_width(parts), 39, parts)
    else:
        c.text(13, 30, status_text(top), BAD if top.state == STALE else DIM)
    c.rect(0, 45, W, 1, RULE)
    for i, n in enumerate(nodes[:4]):
        x = i * 32
        gcn, mcn = bar_colors(n)
        c.text(x + 2, 48, n.tag, FG if n.fresh else DIM)
        if n.fresh:
            dt, dc = shown(n, "dec", DEC_C)
            c.text_right(x + 30, 48, dt, dc)
        c.hbar(x + 2, 56, 28, 2, frac(n.gpu) if n.fresh else 0, gcn)
        c.hbar(x + 2, 60, 28, 2, frac(n.mem) if n.fresh else 0, mcn)
    return c


LAYOUTS = {"rows": rows, "cols": cols, "quad": quad, "spark": spark, "focus": focus}


def render(name, nodes):
    return LAYOUTS[name](nodes)
