// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Go `codec.go`: the memcomparable byte encoding used by placement-rule key
//! ranges, plus the small Go standard-library encoders this package relies on
//! (`url.QueryEscape` and `encoding/hex`).

use crate::util::strconv::quote;
use crate::{Error, Result};

const ENC_GROUP_SIZE: usize = 8;
const ENC_MARKER: u8 = 0xFF;
const ENC_PAD: u8 = 0x0;

/// Go `encodeBytes`: the encoded value is in ascending order for comparison,
/// encoding with the following rule:
///
/// ```text
/// [group1][marker1]...[groupN][markerN]
/// group is 8 bytes slice which is padding with 0.
/// marker is `0xFF - padding 0 count`
/// ```
///
/// For example:
///
/// ```text
/// [] -> [0, 0, 0, 0, 0, 0, 0, 0, 247]
/// [1, 2, 3] -> [1, 2, 3, 0, 0, 0, 0, 0, 250]
/// [1, 2, 3, 0] -> [1, 2, 3, 0, 0, 0, 0, 0, 251]
/// [1, 2, 3, 4, 5, 6, 7, 8] -> [1, 2, 3, 4, 5, 6, 7, 8, 255, 0, 0, 0, 0, 0, 0, 0, 0, 247]
/// ```
///
/// Refer: <https://github.com/facebook/mysql-5.6/wiki/MyRocks-record-format#memcomparable-format>
pub(super) fn encode_bytes(data: &[u8]) -> Vec<u8> {
    // Allocate more space to avoid unnecessary slice growing.
    let d_len = data.len();
    let mut result = Vec::with_capacity((d_len / ENC_GROUP_SIZE + 1) * (ENC_GROUP_SIZE + 1));
    let mut idx = 0;
    while idx <= d_len {
        let remain = d_len - idx;
        let mut pad_count = 0;
        if remain >= ENC_GROUP_SIZE {
            result.extend_from_slice(&data[idx..idx + ENC_GROUP_SIZE]);
        } else {
            pad_count = ENC_GROUP_SIZE - remain;
            result.extend_from_slice(&data[idx..]);
            result.extend(std::iter::repeat_n(ENC_PAD, pad_count));
        }
        result.push(ENC_MARKER - pad_count as u8);
        idx += ENC_GROUP_SIZE;
    }
    result
}

/// Go `decodeBytes`.
pub(super) fn decode_bytes(mut b: &[u8]) -> Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(b.len());
    loop {
        if b.len() < ENC_GROUP_SIZE + 1 {
            return Err(Error::StringError(
                "insufficient bytes to decode value".to_owned(),
            ));
        }

        let group_bytes = &b[..ENC_GROUP_SIZE + 1];
        let group = &group_bytes[..ENC_GROUP_SIZE];
        let marker = group_bytes[ENC_GROUP_SIZE];

        let pad_count = (ENC_MARKER - marker) as usize;
        if pad_count > ENC_GROUP_SIZE {
            return Err(Error::StringError(format!(
                "invalid marker byte, group bytes {}",
                quote(group_bytes)
            )));
        }

        let real_group_size = ENC_GROUP_SIZE - pad_count;
        buf.extend_from_slice(&group[..real_group_size]);
        b = &b[ENC_GROUP_SIZE + 1..];

        if pad_count != 0 {
            // Check validity of padding bytes.
            if group[real_group_size..].iter().any(|&v| v != ENC_PAD) {
                return Err(Error::StringError(format!(
                    "invalid padding byte, group bytes {}",
                    quote(group_bytes)
                )));
            }
            break;
        }
    }
    Ok(buf)
}

/// Go `rawKeyToKeyHexStr`: converts a raw key to a hex string after encoding.
pub(super) fn raw_key_to_key_hex_str(key: &[u8]) -> String {
    if key.is_empty() {
        return String::new();
    }
    hex_encode(&encode_bytes(key))
}

/// Go `keyHexStrToRawKey`: converts a hex string to a raw key after decoding.
pub(super) fn key_hex_str_to_raw_key(hex_key: &str) -> Result<Vec<u8>> {
    if hex_key.is_empty() {
        return Ok(Vec::new());
    }
    let key = hex_decode(hex_key)?;
    decode_bytes(&key)
}

const LOWER_HEX: &[u8; 16] = b"0123456789abcdef";
const UPPER_HEX: &[u8; 16] = b"0123456789ABCDEF";

/// Go `hex.EncodeToString` (lower case).
pub(super) fn hex_encode(src: &[u8]) -> String {
    let mut out = String::with_capacity(src.len() * 2);
    for &b in src {
        out.push(LOWER_HEX[(b >> 4) as usize] as char);
        out.push(LOWER_HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn from_hex_char(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

// Go `hex.InvalidByteError.Error`: "encoding/hex: invalid byte: %#U".
fn hex_invalid_byte(c: u8) -> Error {
    let rune = c as char;
    let shown = if (0x20..0x7f).contains(&c) {
        format!("U+{:04X} '{}'", c, rune)
    } else {
        format!("U+{:04X}", c)
    };
    Error::StringError(format!("encoding/hex: invalid byte: {shown}"))
}

/// Go `hex.DecodeString`, including its error precedence: an invalid byte in
/// a complete pair is reported before an odd length.
pub(super) fn hex_decode(s: &str) -> Result<Vec<u8>> {
    let src = s.as_bytes();
    let mut out = Vec::with_capacity(src.len() / 2);
    let mut i = 0;
    while i + 1 < src.len() {
        let a = from_hex_char(src[i]).ok_or_else(|| hex_invalid_byte(src[i]))?;
        let b = from_hex_char(src[i + 1]).ok_or_else(|| hex_invalid_byte(src[i + 1]))?;
        out.push((a << 4) | b);
        i += 2;
    }
    if src.len() % 2 == 1 {
        let last = src[src.len() - 1];
        if from_hex_char(last).is_none() {
            return Err(hex_invalid_byte(last));
        }
        return Err(Error::StringError(
            "encoding/hex: odd length hex string".to_owned(),
        ));
    }
    Ok(out)
}

/// Go `url.QueryEscape` over raw bytes (Go converts `[]byte` with `string()`
/// without validating UTF-8, so escaping is byte-wise).
pub(super) fn query_escape(s: &[u8]) -> String {
    let mut out = String::with_capacity(s.len());
    for &c in s {
        match c {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(c as char)
            }
            b' ' => out.push('+'),
            _ => {
                out.push('%');
                out.push(UPPER_HEX[(c >> 4) as usize] as char);
                out.push(UPPER_HEX[(c & 0x0f) as usize] as char);
            }
        }
    }
    out
}

/// Go `url.PathEscape`: escapes a path segment, keeping the unreserved
/// characters and the sub-delimiters Go's `encodePathSegment` keeps.
pub(super) fn path_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for &c in s.as_bytes() {
        match c {
            b'a'..=b'z'
            | b'A'..=b'Z'
            | b'0'..=b'9'
            | b'-'
            | b'_'
            | b'.'
            | b'~'
            | b'$'
            | b'&'
            | b'+'
            | b':'
            | b'='
            | b'@' => out.push(c as char),
            _ => {
                out.push('%');
                out.push(UPPER_HEX[(c >> 4) as usize] as char);
                out.push(UPPER_HEX[(c & 0x0f) as usize] as char);
            }
        }
    }
    out
}

#[cfg(test)]
#[path = "codec_tests.rs"]
mod tests;
