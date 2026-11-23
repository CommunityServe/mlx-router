"""Pure-Python 128x64 RGB888 framebuffer matching Pillow's Canvas API."""
from __future__ import annotations

from typing import Tuple

from mlx_router.display import font46 as font

W, H = 128, 64
BG = (0, 0, 0)
FG = (235, 235, 235)
TRACK = (24, 24, 30)


class Canvas:
    """128x64 RGB888 framebuffer exposing the exact Canvas API of pixoticker/board/layouts.py."""

    def __init__(self, width: int = W, height: int = H, bg: Tuple[int, int, int] = BG):
        self.width = width
        self.height = height
        if bg == (0, 0, 0):
            self.buf = bytearray(width * height * 3)
        else:
            self.buf = bytearray(bytes(bg) * (width * height))
        self.d = self

    def px(self, x: int, y: int, color: Tuple[int, int, int]) -> None:
        """Set a single pixel, clipping silently outside bounds."""
        ix, iy = int(x), int(y)
        if 0 <= ix < self.width and 0 <= iy < self.height:
            off = (iy * self.width + ix) * 3
            self.buf[off] = color[0]
            self.buf[off + 1] = color[1]
            self.buf[off + 2] = color[2]

    def point(self, xy: Tuple[int, int], fill: Tuple[int, int, int] = FG) -> None:
        """Pillow ImageDraw.point compatible method."""
        self.px(xy[0], xy[1], fill)

    def rectangle(self, box, fill: Tuple[int, int, int] = FG) -> None:
        """Pillow ImageDraw.rectangle compatible method (inclusive [x0, y0, x1, y1])."""
        x0, y0, x1, y1 = int(box[0]), int(box[1]), int(box[2]), int(box[3])
        if x1 < x0 or y1 < y0:
            return
        x0 = max(0, x0)
        y0 = max(0, y0)
        x1 = min(self.width - 1, x1)
        y1 = min(self.height - 1, y1)
        if x1 < x0 or y1 < y0:
            return
        span = x1 - x0 + 1
        row_bytes = bytes(fill) * span
        stride = self.width * 3
        span_bytes = span * 3
        for y in range(y0, y1 + 1):
            start = y * stride + x0 * 3
            self.buf[start:start + span_bytes] = row_bytes

    def text(self, x: int, y: int, s: str, color: Tuple[int, int, int] = FG) -> int:
        return font.draw(self.d, (x, y), s, color)

    def text_right(self, x_right: int, y: int, s: str, color: Tuple[int, int, int] = FG) -> int:
        return self.text(x_right - font.width(s), y, s, color)

    def text_center(self, x_mid: int, y: int, s: str, color: Tuple[int, int, int] = FG) -> int:
        return self.text(x_mid - font.width(s) // 2, y, s, color)

    def big(self, x: int, y: int, s: str, color: Tuple[int, int, int], scale: int = 2) -> int:
        """The 4x6 font with every pixel grown to scale x scale."""
        for i, ch in enumerate(s):
            for row, bits in enumerate(font.glyph(ch)):
                for col, bit in enumerate(bits):
                    if bit == "1":
                        px = x + (i * font.ADVANCE + col) * scale
                        py = y + row * scale
                        self.rectangle((px, py, px + scale - 1, py + scale - 1), fill=color)
        return x + len(s) * font.ADVANCE * scale

    def rect(self, x: int, y: int, w: int, h: int, color: Tuple[int, int, int]) -> None:
        if w > 0 and h > 0:
            self.rectangle((x, y, x + w - 1, y + h - 1), fill=color)

    def hbar(self, x: int, y: int, w: int, h: int, frac: float, color: Tuple[int, int, int]) -> None:
        self.rect(x, y, w, h, TRACK)
        self.rect(x, y, round(w * min(1.0, max(0.0, frac))), h, color)

    def vbar(self, x: int, y: int, w: int, h: int, frac: float, color: Tuple[int, int, int]) -> None:
        self.rect(x, y, w, h, TRACK)
        fill = round(h * min(1.0, max(0.0, frac)))
        self.rect(x, y + h - fill, w, fill, color)

    def tobytes(self) -> bytes:
        return bytes(self.buf)

    def copy(self) -> "Canvas":
        out = Canvas(self.width, self.height)
        out.buf = bytearray(self.buf)
        return out
