"""Tests for pure-Python Canvas, PNG encoder, and golden Pillow parity."""
from __future__ import annotations

import os
import struct
import sys
import unittest
import zlib

from tests.fixtures.display.make_golden import CASES, LAYOUT_NAMES, build_nodes

FIXTURES_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures", "display")


def _decode_png_chunks(data: bytes):
    assert data[:8] == b"\x89PNG\r\n\x1a\n", "bad PNG signature"
    pos = 8
    chunks = []
    while pos < len(data):
        length = struct.unpack(">I", data[pos:pos + 4])[0]
        tag = data[pos + 4:pos + 8]
        payload = data[pos + 8:pos + 8 + length]
        crc = struct.unpack(">I", data[pos + 8 + length:pos + 12 + length])[0]
        expected_crc = zlib.crc32(tag + payload) & 0xFFFFFFFF
        assert crc == expected_crc, f"CRC mismatch on chunk {tag!r}"
        chunks.append((tag, payload))
        pos += 12 + length
    assert pos == len(data)
    return chunks


class TestCanvasAndPng(unittest.TestCase):
    def test_zero_pillow_dependency(self):
        import mlx_router.display.canvas  # noqa: F401
        import mlx_router.display.font46  # noqa: F401
        import mlx_router.display.layouts  # noqa: F401
        import mlx_router.display.png  # noqa: F401
        import mlx_router.display.board  # noqa: F401
        import mlx_router.display.sink  # noqa: F401
        import mlx_router.display.service  # noqa: F401

        self.assertNotIn("PIL", sys.modules)

    def test_canvas_primitives_and_clipping(self):
        from mlx_router.display.canvas import Canvas

        c = Canvas()
        self.assertEqual(len(c.tobytes()), 128 * 64 * 3)
        c.px(-5, -5, (255, 0, 0))
        c.px(200, 100, (255, 0, 0))
        self.assertEqual(c.tobytes(), b"\x00" * (128 * 64 * 3))

        c.px(1, 2, (10, 20, 30))
        raw = c.tobytes()
        off = (2 * 128 + 1) * 3
        self.assertEqual(tuple(raw[off:off + 3]), (10, 20, 30))

        c.rect(126, 62, 10, 10, (1, 2, 3))
        raw = c.tobytes()
        for y in (62, 63):
            for x in (126, 127):
                p = (y * 128 + x) * 3
                self.assertEqual(tuple(raw[p:p + 3]), (1, 2, 3))

    def test_png_encoder_roundtrip(self):
        from mlx_router.display.png import encode_rgb

        rgb = bytes((i * 37) % 256 for i in range(128 * 64 * 3))
        png_bytes = encode_rgb(rgb, 128, 64)
        chunks = _decode_png_chunks(png_bytes)
        tags = [t for t, _ in chunks]
        self.assertEqual(tags[0], b"IHDR")
        self.assertEqual(tags[-1], b"IEND")
        ihdr = chunks[0][1]
        w, h, depth, ctype, comp, flt, inter = struct.unpack(">IIBBBBB", ihdr)
        self.assertEqual((w, h, depth, ctype, comp, flt, inter), (128, 64, 8, 2, 0, 0, 0))

        idat = b"".join(p for t, p in chunks if t == b"IDAT")
        scanlines = zlib.decompress(idat)
        stride = 128 * 3
        self.assertEqual(len(scanlines), 64 * (1 + stride))
        reconstructed = bytearray()
        for y in range(64):
            row = scanlines[y * (1 + stride):(y + 1) * (1 + stride)]
            self.assertEqual(row[0], 0)
            reconstructed.extend(row[1:])
        self.assertEqual(bytes(reconstructed), rgb)

        with self.assertRaises(ValueError):
            encode_rgb(b"\x00" * 10, 128, 64)


class TestGoldenParity(unittest.TestCase):
    def test_layout_order(self):
        from mlx_router.display.layouts import LAYOUTS

        self.assertEqual(list(LAYOUTS.keys()), ["rows", "cols", "quad", "spark", "focus"])

    def test_all_60_golden_fixtures_byte_for_byte(self):
        from mlx_router.display import layouts

        self.assertEqual(len(CASES), 12)
        for case_name, specs in CASES:
            nodes = build_nodes(layouts.Node, specs)
            for layout_name in LAYOUT_NAMES:
                with self.subTest(case=case_name, layout=layout_name):
                    fixture_path = os.path.join(FIXTURES_DIR, f"{case_name}_{layout_name}.rgb")
                    with open(fixture_path, "rb") as f:
                        expected = f.read()
                    self.assertEqual(len(expected), 128 * 64 * 3)
                    actual = layouts.render(layout_name, nodes).tobytes()
                    self.assertEqual(actual, expected)


if __name__ == "__main__":
    unittest.main()
