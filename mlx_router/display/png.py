"""Pure-Python stdlib PNG encoder for RGB888 frames."""
from __future__ import annotations

import struct
import zlib

_PNG_SIG = b"\x89PNG\r\n\x1a\n"


def _chunk(tag: bytes, payload: bytes) -> bytes:
    crc = zlib.crc32(tag + payload) & 0xFFFFFFFF
    return struct.pack(">I", len(payload)) + tag + payload + struct.pack(">I", crc)


def encode_rgb(rgb: bytes, width: int = 128, height: int = 64) -> bytes:
    """Encode raw RGB888 bytes (width * height * 3) as an 8-bit truecolor PNG."""
    expected = width * height * 3
    if len(rgb) != expected:
        raise ValueError(f"expected {expected} RGB888 bytes for {width}x{height}, got {len(rgb)}")
    stride = width * 3
    raw = bytearray(height * (stride + 1))
    mv = memoryview(rgb)
    for y in range(height):
        dst = y * (stride + 1)
        raw[dst] = 0
        raw[dst + 1:dst + 1 + stride] = mv[y * stride:(y + 1) * stride]
    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    idat = zlib.compress(bytes(raw), 6)
    return _PNG_SIG + _chunk(b"IHDR", ihdr) + _chunk(b"IDAT", idat) + _chunk(b"IEND", b"")
