//! 128x64 RGB888 framebuffer matching mlx_router/display/canvas.py.

use crate::display::font46;

pub const W: usize = 128;
pub const H: usize = 64;
pub const FRAME_BYTES: usize = W * H * 3;

pub type Color = (u8, u8, u8);

pub const BG: Color = (0, 0, 0);
pub const FG: Color = (235, 235, 235);
pub const TRACK: Color = (24, 24, 30);

/// RGB888 framebuffer exposing the exact Canvas API of pixoticker/board/layouts.py.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Canvas {
    pub width: usize,
    pub height: usize,
    buf: Vec<u8>,
}

impl Default for Canvas {
    fn default() -> Self {
        Self::new()
    }
}

impl Canvas {
    /// Create a black 128x64 RGB888 canvas.
    pub fn new() -> Self {
        Self::with_size(W, H, BG)
    }

    /// Create a canvas of given dimensions filled with `bg`.
    pub fn with_size(width: usize, height: usize, bg: Color) -> Self {
        let len = width * height * 3;
        let mut buf = vec![0u8; len];
        if bg != (0, 0, 0) {
            for px in buf.as_chunks_mut::<3>().0 {
                px[0] = bg.0;
                px[1] = bg.1;
                px[2] = bg.2;
            }
        }
        Self { width, height, buf }
    }

    /// Set a single pixel, clipping silently outside bounds.
    #[inline]
    pub fn px(&mut self, x: i32, y: i32, color: Color) {
        if x >= 0 && (x as usize) < self.width && y >= 0 && (y as usize) < self.height {
            let off = ((y as usize) * self.width + (x as usize)) * 3;
            self.buf[off] = color.0;
            self.buf[off + 1] = color.1;
            self.buf[off + 2] = color.2;
        }
    }

    /// Inclusive rectangle fill `[x0, y0, x1, y1]` matching Pillow `ImageDraw.rectangle`.
    pub fn rectangle(&mut self, x0: i32, y0: i32, x1: i32, y1: i32, color: Color) {
        if x1 < x0 || y1 < y0 || self.width == 0 || self.height == 0 {
            return;
        }
        let cx0 = x0.max(0);
        let cy0 = y0.max(0);
        let cx1 = x1.min(self.width as i32 - 1);
        let cy1 = y1.min(self.height as i32 - 1);
        if cx1 < cx0 || cy1 < cy0 {
            return;
        }
        let stride = self.width * 3;
        for y in cy0..=cy1 {
            let row_start = (y as usize) * stride + (cx0 as usize) * 3;
            let row_end = (y as usize) * stride + (cx1 as usize + 1) * 3;
            for px in self.buf[row_start..row_end].as_chunks_mut::<3>().0 {
                px[0] = color.0;
                px[1] = color.1;
                px[2] = color.2;
            }
        }
    }

    /// Fill a rectangle of size `w x h` at `(x, y)`.
    #[inline]
    pub fn rect(&mut self, x: i32, y: i32, w: i32, h: i32, color: Color) {
        if w > 0 && h > 0 {
            self.rectangle(x, y, x + w - 1, y + h - 1, color);
        }
    }

    /// Draw 4x6 text at `(x, y)` and return the ending x coordinate.
    pub fn text(&mut self, x: i32, y: i32, s: &str, color: Color) -> i32 {
        let mut count = 0i32;
        for (i, ch) in s.chars().enumerate() {
            let rows = font46::glyph(ch);
            let gx = x + (i as i32) * font46::ADVANCE;
            for (row, bits) in rows.iter().enumerate() {
                for col in 0..4 {
                    if (bits & (0b1000 >> col)) != 0 {
                        self.px(gx + col, y + row as i32, color);
                    }
                }
            }
            count += 1;
        }
        x + count * font46::ADVANCE
    }

    /// Draw 4x6 text right-aligned at `x_right`.
    #[inline]
    pub fn text_right(&mut self, x_right: i32, y: i32, s: &str, color: Color) -> i32 {
        self.text(x_right - font46::width(s), y, s, color)
    }

    /// Draw 4x6 text centered on `x_mid`.
    #[inline]
    pub fn text_center(&mut self, x_mid: i32, y: i32, s: &str, color: Color) -> i32 {
        self.text(x_mid - font46::width(s).div_euclid(2), y, s, color)
    }

    /// Draw 4x6 text scaled by `scale x scale` per pixel.
    pub fn big(&mut self, x: i32, y: i32, s: &str, color: Color, scale: i32) -> i32 {
        let mut count = 0i32;
        for (i, ch) in s.chars().enumerate() {
            let rows = font46::glyph(ch);
            for (row, bits) in rows.iter().enumerate() {
                for col in 0..4 {
                    if (bits & (0b1000 >> col)) != 0 {
                        let px = x + ((i as i32) * font46::ADVANCE + col) * scale;
                        let py = y + (row as i32) * scale;
                        self.rectangle(px, py, px + scale - 1, py + scale - 1, color);
                    }
                }
            }
            count += 1;
        }
        x + count * font46::ADVANCE * scale
    }

    /// Draw a horizontal progress bar using Python round-half-to-even semantics.
    pub fn hbar(&mut self, x: i32, y: i32, w: i32, h: i32, frac: f64, color: Color) {
        self.rect(x, y, w, h, TRACK);
        let f = if frac.is_nan() {
            0.0
        } else {
            frac.clamp(0.0, 1.0)
        };
        let fill = ((w as f64) * f).round_ties_even() as i32;
        self.rect(x, y, fill, h, color);
    }

    /// Draw a bottom-aligned vertical progress bar using Python round-half-to-even semantics.
    pub fn vbar(&mut self, x: i32, y: i32, w: i32, h: i32, frac: f64, color: Color) {
        self.rect(x, y, w, h, TRACK);
        let f = if frac.is_nan() {
            0.0
        } else {
            frac.clamp(0.0, 1.0)
        };
        let fill = ((h as f64) * f).round_ties_even() as i32;
        self.rect(x, y + h - fill, w, fill, color);
    }

    /// Raw RGB888 slice (length `width * height * 3`).
    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.buf
    }

    /// Consume the canvas and return the underlying RGB888 buffer.
    #[inline]
    pub fn into_bytes(self) -> Vec<u8> {
        self.buf
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canvas_primitives_and_clipping() {
        let mut c = Canvas::new();
        assert_eq!(c.as_bytes().len(), FRAME_BYTES);

        c.px(-5, -5, (255, 0, 0));
        c.px(200, 100, (255, 0, 0));
        assert!(c.as_bytes().iter().all(|&b| b == 0));

        c.px(1, 2, (10, 20, 30));
        let off = (2 * W + 1) * 3;
        assert_eq!(&c.as_bytes()[off..off + 3], &[10, 20, 30]);

        c.rect(126, 62, 10, 10, (1, 2, 3));
        for y in 62..=63 {
            for x in 126..=127 {
                let p = (y * W + x) * 3;
                assert_eq!(&c.as_bytes()[p..p + 3], &[1, 2, 3]);
            }
        }
    }
}
