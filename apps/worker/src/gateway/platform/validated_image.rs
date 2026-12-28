use patina_tools::ToolImage;

const MAX_DECODED_BYTES: usize = 1_572_864;
const MAX_BASE64_BYTES: usize = MAX_DECODED_BYTES.div_ceil(3) * 4;
const MAX_DIMENSION: u32 = 4096;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ImageMime {
    Jpeg,
    Png,
    Webp,
}

impl ImageMime {
    fn parse(raw: &str) -> Option<Self> {
        match raw.to_ascii_lowercase().as_str() {
            "image/jpeg" => Some(Self::Jpeg),
            "image/png" => Some(Self::Png),
            "image/webp" => Some(Self::Webp),
            _ => None,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Jpeg => "image/jpeg",
            Self::Png => "image/png",
            Self::Webp => "image/webp",
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum ImageRejection {
    InvalidDataUri,
    UnsupportedMime,
    InvalidBase64,
    SizeOutOfBounds,
    MimeMismatch,
    InvalidHeader,
    DimensionsOutOfBounds,
}

impl ImageRejection {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::InvalidDataUri => "invalid_data_uri",
            Self::UnsupportedMime => "unsupported_mime",
            Self::InvalidBase64 => "invalid_base64",
            Self::SizeOutOfBounds => "image_too_large",
            Self::MimeMismatch => "mime_magic_mismatch",
            Self::InvalidHeader => "invalid_image_header",
            Self::DimensionsOutOfBounds => "image_dimensions_out_of_bounds",
        }
    }
}

pub(super) struct ValidatedImage {
    mime: ImageMime,
    base64_data: String,
}

impl ValidatedImage {
    pub(super) fn parse(raw: &str) -> Result<Self, ImageRejection> {
        let rest = raw
            .strip_prefix("data:")
            .ok_or(ImageRejection::InvalidDataUri)?;
        let (header, b64) = rest.split_once(',').ok_or(ImageRejection::InvalidDataUri)?;
        let (mime_part, encoding) = header
            .split_once(';')
            .ok_or(ImageRejection::InvalidDataUri)?;
        if !encoding.eq_ignore_ascii_case("base64") {
            return Err(ImageRejection::InvalidDataUri);
        }
        let declared_mime = ImageMime::parse(mime_part).ok_or(ImageRejection::UnsupportedMime)?;
        if b64.is_empty() {
            return Err(ImageRejection::InvalidBase64);
        }
        if b64.len() > MAX_BASE64_BYTES {
            return Err(ImageRejection::SizeOutOfBounds);
        }
        let decoded = decode_standard_base64(b64)?;
        if sniff_mime(&decoded) != Some(declared_mime) {
            return Err(ImageRejection::MimeMismatch);
        }
        let (width, height) =
            parse_dimensions(&decoded, declared_mime).ok_or(ImageRejection::InvalidHeader)?;
        if width == 0 || height == 0 || width > MAX_DIMENSION || height > MAX_DIMENSION {
            return Err(ImageRejection::DimensionsOutOfBounds);
        }
        // The STANDARD engine rejects whitespace, other alphabets and non-canonical
        // trailing bits, so `b64` is the canonical encoding of the checked bytes.
        Ok(Self {
            mime: declared_mime,
            base64_data: b64.to_owned(),
        })
    }

    pub(super) fn into_tool_image(self) -> ToolImage {
        ToolImage {
            data: self.base64_data,
            mime_type: self.mime.as_str().to_owned(),
        }
    }
}

fn decode_standard_base64(input: &str) -> Result<Vec<u8>, ImageRejection> {
    use base64::{Engine as _, engine::general_purpose::STANDARD};

    let decoded = STANDARD
        .decode(input)
        .map_err(|_| ImageRejection::InvalidBase64)?;
    if decoded.is_empty() || decoded.len() > MAX_DECODED_BYTES {
        return Err(ImageRejection::SizeOutOfBounds);
    }
    Ok(decoded)
}

fn sniff_mime(bytes: &[u8]) -> Option<ImageMime> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some(ImageMime::Png)
    } else if bytes.starts_with(b"\xff\xd8\xff") {
        Some(ImageMime::Jpeg)
    } else if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        Some(ImageMime::Webp)
    } else {
        None
    }
}

fn parse_dimensions(bytes: &[u8], mime: ImageMime) -> Option<(u32, u32)> {
    match mime {
        ImageMime::Png => parse_png_dimensions(bytes),
        ImageMime::Jpeg => parse_jpeg_dimensions(bytes),
        ImageMime::Webp => parse_webp_dimensions(bytes),
    }
}

fn parse_png_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    if bytes.len() < 24 || !bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        return None;
    }
    if &bytes[8..16] != b"\x00\x00\x00\x0dIHDR" {
        return None;
    }
    let width = u32::from_be_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]);
    let height = u32::from_be_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]);
    Some((width, height))
}

fn parse_jpeg_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    if bytes.len() < 4 || bytes[0] != 0xff || bytes[1] != 0xd8 {
        return None;
    }
    let mut pos = 2;
    while pos < bytes.len() {
        if bytes[pos] != 0xff {
            return None;
        }
        while pos < bytes.len() && bytes[pos] == 0xff {
            pos += 1;
        }
        let marker = *bytes.get(pos)?;
        pos += 1;
        match marker {
            0x00 | 0xd9 | 0xda => return None,
            0x01 | 0xd0..=0xd8 => continue,
            _ => {}
        }
        let len_hi = *bytes.get(pos)?;
        let len_lo = *bytes.get(pos + 1)?;
        let segment_len = usize::from(u16::from_be_bytes([len_hi, len_lo]));
        let next_pos = pos.checked_add(segment_len)?;
        if segment_len < 2 || next_pos > bytes.len() {
            return None;
        }
        if matches!(marker, 0xc0..=0xc2) {
            if segment_len < 7 {
                return None;
            }
            let height = u32::from(u16::from_be_bytes([bytes[pos + 3], bytes[pos + 4]]));
            let width = u32::from(u16::from_be_bytes([bytes[pos + 5], bytes[pos + 6]]));
            return Some((width, height));
        }
        pos = next_pos;
    }
    None
}

fn parse_webp_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    if bytes.len() < 20 || &bytes[0..4] != b"RIFF" || &bytes[8..12] != b"WEBP" {
        return None;
    }
    let chunk_size = usize::try_from(u32::from_le_bytes([
        bytes[16], bytes[17], bytes[18], bytes[19],
    ]))
    .ok()?;
    match &bytes[12..16] {
        b"VP8 " => {
            if chunk_size < 10 || bytes.len() < 30 {
                return None;
            }
            if (bytes[20] & 0x01) != 0 || &bytes[23..26] != b"\x9d\x01\x2a" {
                return None;
            }
            let width = u32::from(u16::from_le_bytes([bytes[26], bytes[27]]) & 0x3fff);
            let height = u32::from(u16::from_le_bytes([bytes[28], bytes[29]]) & 0x3fff);
            Some((width, height))
        }
        b"VP8L" => {
            if chunk_size < 5 || bytes.len() < 25 || bytes[20] != 0x2f {
                return None;
            }
            let bits = u32::from_le_bytes([bytes[21], bytes[22], bytes[23], bytes[24]]);
            let width = (bits & 0x3fff) + 1;
            let height = ((bits >> 14) & 0x3fff) + 1;
            Some((width, height))
        }
        b"VP8X" => {
            if chunk_size < 10 || bytes.len() < 30 {
                return None;
            }
            let width =
                (u32::from(bytes[24]) | (u32::from(bytes[25]) << 8) | (u32::from(bytes[26]) << 16))
                    + 1;
            let height =
                (u32::from(bytes[27]) | (u32::from(bytes[28]) << 8) | (u32::from(bytes[29]) << 16))
                    + 1;
            Some((width, height))
        }
        _ => None,
    }
}
