//! Pure-Rust PNG encoder for RGB888 frames using miniz_oxide + crc32fast.

use crc32fast::Hasher;
use miniz_oxide::deflate::compress_to_vec_zlib;

const PNG_SIG: &[u8; 8] = b"\x89PNG\r\n\x1a\n";

fn push_chunk(out: &mut Vec<u8>, tag: &[u8; 4], payload: &[u8]) {
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(tag);
    out.extend_from_slice(payload);
    let mut hasher = Hasher::new();
    hasher.update(tag);
    hasher.update(payload);
    out.extend_from_slice(&hasher.finalize().to_be_bytes());
}

/// Encode raw RGB888 bytes (`width * height * 3`) as an 8-bit truecolor PNG.
pub fn encode_rgb(rgb: &[u8], width: u32, height: u32) -> Result<Vec<u8>, String> {
    let stride = (width as usize)
        .checked_mul(3)
        .ok_or_else(|| "image width overflow".to_string())?;
    let expected = stride
        .checked_mul(height as usize)
        .ok_or_else(|| "image size overflow".to_string())?;
    if rgb.len() != expected {
        return Err(format!(
            "expected {} RGB888 bytes for {}x{}, got {}",
            expected,
            width,
            height,
            rgb.len()
        ));
    }

    let mut raw = Vec::with_capacity((height as usize) * (stride + 1));
    for y in 0..(height as usize) {
        raw.push(0); // filter type None
        let start = y * stride;
        raw.extend_from_slice(&rgb[start..start + stride]);
    }

    let idat = compress_to_vec_zlib(&raw, 6);

    let mut ihdr = [0u8; 13];
    ihdr[0..4].copy_from_slice(&width.to_be_bytes());
    ihdr[4..8].copy_from_slice(&height.to_be_bytes());
    ihdr[8] = 8; // bit depth
    ihdr[9] = 2; // color type: truecolor RGB
    ihdr[10] = 0; // compression method
    ihdr[11] = 0; // filter method
    ihdr[12] = 0; // interlace method

    let mut out = Vec::with_capacity(PNG_SIG.len() + 25 + 12 + idat.len() + 12);
    out.extend_from_slice(PNG_SIG);
    push_chunk(&mut out, b"IHDR", &ihdr);
    push_chunk(&mut out, b"IDAT", &idat);
    push_chunk(&mut out, b"IEND", &[]);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use miniz_oxide::inflate::decompress_to_vec_zlib;

    #[test]
    fn png_header_crc_and_zlib_roundtrip() {
        let mut rgb = vec![0u8; 128 * 64 * 3];
        for (i, b) in rgb.iter_mut().enumerate() {
            *b = ((i * 37) % 256) as u8;
        }
        let encoded = encode_rgb(&rgb, 128, 64).expect("encode_rgb");
        assert_eq!(&encoded[0..8], PNG_SIG);

        let mut pos = 8usize;
        let mut tags = Vec::new();
        let mut ihdr_payload = Vec::new();
        let mut idat_payload = Vec::new();

        while pos < encoded.len() {
            let len = u32::from_be_bytes(encoded[pos..pos + 4].try_into().unwrap()) as usize;
            let tag = &encoded[pos + 4..pos + 8];
            let payload = &encoded[pos + 8..pos + 8 + len];
            let crc = u32::from_be_bytes(
                encoded[pos + 8 + len..pos + 12 + len]
                    .try_into()
                    .unwrap(),
            );
            let mut h = Hasher::new();
            h.update(tag);
            h.update(payload);
            assert_eq!(crc, h.finalize(), "CRC mismatch on {:?}", tag);
            tags.push(tag.to_vec());
            if tag == b"IHDR" {
                ihdr_payload = payload.to_vec();
            } else if tag == b"IDAT" {
                idat_payload.extend_from_slice(payload);
            }
            pos += 12 + len;
        }
        assert_eq!(pos, encoded.len());
        assert_eq!(tags.first().map(|v| v.as_slice()), Some(b"IHDR".as_slice()));
        assert_eq!(tags.last().map(|v| v.as_slice()), Some(b"IEND".as_slice()));

        assert_eq!(u32::from_be_bytes(ihdr_payload[0..4].try_into().unwrap()), 128);
        assert_eq!(u32::from_be_bytes(ihdr_payload[4..8].try_into().unwrap()), 64);
        assert_eq!(&ihdr_payload[8..13], &[8, 2, 0, 0, 0]);

        let scanlines = decompress_to_vec_zlib(&idat_payload).expect("zlib decompress");
        let stride = 128 * 3;
        assert_eq!(scanlines.len(), 64 * (1 + stride));
        let mut reconstructed = Vec::with_capacity(128 * 64 * 3);
        for y in 0..64 {
            let row = &scanlines[y * (1 + stride)..(y + 1) * (1 + stride)];
            assert_eq!(row[0], 0);
            reconstructed.extend_from_slice(&row[1..]);
        }
        assert_eq!(reconstructed, rgb);

        assert!(encode_rgb(&[0u8; 10], 128, 64).is_err());
    }
}
