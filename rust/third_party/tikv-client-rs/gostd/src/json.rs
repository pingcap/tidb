// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! How Go `encoding/json` writes a string.

use crate::utf8::{utf8_with_incomplete_tail, MIN_SIMD_UTF8_LEN};

/// Go `json.Marshal` of a string.
#[must_use]
pub fn go_json_literal(text: impl AsRef<[u8]>) -> String {
    let bytes = text.as_ref();
    let mut output = String::with_capacity(bytes.len() + 2);
    append_go_json_string(&mut output, bytes);
    output
}

/// Appends one quoted string with Go's HTML escaping and per-byte UTF-8 replacement.
pub fn append_go_json_string(output: &mut String, bytes: &[u8]) {
    output.push('"');
    if bytes.len() >= MIN_SIMD_UTF8_LEN {
        if let Some((valid, incomplete)) = utf8_with_incomplete_tail(bytes) {
            append_go_json_valid_utf8(output, valid);
            for _ in 0..incomplete {
                output.push_str("\\ufffd");
            }
            output.push('"');
            return;
        }
    }
    for chunk in bytes.utf8_chunks() {
        append_go_json_valid_utf8(output, chunk.valid());
        for _ in chunk.invalid() {
            output.push_str("\\ufffd");
        }
    }
    output.push('"');
}

const JSON_CONTROL_ESCAPES: [&str; 32] = [
    "\\u0000", "\\u0001", "\\u0002", "\\u0003", "\\u0004", "\\u0005", "\\u0006", "\\u0007",
    "\\b", "\\t", "\\n", "\\u000b", "\\f", "\\r", "\\u000e", "\\u000f",
    "\\u0010", "\\u0011", "\\u0012", "\\u0013", "\\u0014", "\\u0015", "\\u0016", "\\u0017",
    "\\u0018", "\\u0019", "\\u001a", "\\u001b", "\\u001c", "\\u001d", "\\u001e", "\\u001f",
];

fn append_go_json_valid_utf8(output: &mut String, valid: &str) {
    let bytes = valid.as_bytes();
    let mut start = 0;
    let chunks = bytes.chunks_exact(8);
    let tail = chunks.remainder();
    for (block, chunk) in chunks.enumerate() {
        let stops = json_word_stops(u64::from_le_bytes(chunk.try_into().unwrap()));
        if stops == 0 {
            continue;
        }
        if stops == 0x8080_8080_8080_8080 && chunk.is_ascii() {
            let offset = block * 8;
            output.push_str(&valid[start..offset]);
            for &byte in chunk {
                // Constant-length writes for the common short and HTML escapes.
                match byte {
                    b'<' => output.push_str("\\u003c"),
                    b'>' => output.push_str("\\u003e"),
                    b'&' => output.push_str("\\u0026"),
                    b'"' => output.push_str("\\\""),
                    b'\\' => output.push_str("\\\\"),
                    0..=31 => output.push_str(JSON_CONTROL_ESCAPES[byte as usize]),
                    // The word filter can include a neighboring ordinary byte.
                    _ => output.push(char::from(byte)),
                }
            }
            start = offset + 8;
        } else {
            append_go_json_escapes(output, valid, &mut start, block * 8, stops);
        }
    }
    if !tail.is_empty() {
        let mut padded = [b' '; 8];
        padded[..tail.len()].copy_from_slice(tail);
        let stops = json_word_stops(u64::from_le_bytes(padded));
        append_go_json_escapes(output, valid, &mut start, bytes.len() - tail.len(), stops);
    }
    output.push_str(&valid[start..]);
}

// A stop is ASCII or a UTF-8 lead byte, so it lies on a character boundary.
fn append_go_json_escapes(
    output: &mut String,
    valid: &str,
    start: &mut usize,
    offset: usize,
    mut stops: u64,
) {
    let bytes = valid.as_bytes();
    while stops != 0 {
        let index = offset + stops.trailing_zeros() as usize / 8;
        stops &= stops - 1;
        let (escape, width) = if bytes[index] == 0xe2 {
            match bytes.get(index + 1..index + 3) {
                Some([0x80, 0xa8]) => ("\\u2028", 3),
                Some([0x80, 0xa9]) => ("\\u2029", 3),
                _ => continue,
            }
        } else {
            let Some(escape) = json_ascii_escape(bytes[index]) else {
                continue;
            };
            (escape, 1)
        };
        if *start != index {
            output.push_str(&valid[*start..index]);
        }
        output.push_str(escape);
        *start = index + width;
    }
}

fn json_ascii_escape(byte: u8) -> Option<&'static str> {
    Some(match byte {
        0..=31 => JSON_CONTROL_ESCAPES[byte as usize],
        b'"' => "\\\"",
        b'\\' => "\\\\",
        b'<' => "\\u003c",
        b'>' => "\\u003e",
        b'&' => "\\u0026",
        _ => return None,
    })
}

fn json_word_stops(word: u64) -> u64 {
    const HIGH: u64 = 0x8080_8080_8080_8080;
    const LOW: u64 = 0x0101_0101_0101_0101;
    const COMPLETE_SEPARATOR: u64 = 0x0000_ffff_ffff_ffff;
    // Set each byte's high bit before subtracting to isolate the borrow.
    let at_least_space = (word | HIGH).wrapping_sub(0x2020_2020_2020_2020);
    let controls = !(at_least_space | word) & HIGH;
    // A borrow can also flag a neighboring byte. The writer checks each
    // candidate before emitting an escape.
    let zero_bytes = |difference: u64| difference.wrapping_sub(LOW) & !difference & HIGH;
    let ascii_stops = controls
        | zero_bytes((word & !(LOW * 4)) ^ (LOW * u64::from(b'"')))
        | zero_bytes((word & !(LOW * 2)) ^ (LOW * u64::from(b'<')))
        | zero_bytes(word ^ (LOW * u64::from(b'\\')));
    // U+2028 and U+2029 differ only in the last bit. A lead byte in the
    // final two positions may complete the match in the next word.
    let separator_tail = ((word >> 8) ^ (LOW * 0x80))
        | (((word >> 16) & !LOW) ^ (LOW * 0xa8));
    let separators = zero_bytes((word ^ (LOW * 0xe2)) | (separator_tail & COMPLETE_SEPARATOR));
    ascii_stops | separators
}

#[cfg(test)]
mod tests {
    #[test]
    fn go_json_appends_tokens_without_overwriting_existing_bytes() {
        let mut out = String::from("[");
        super::append_go_json_string(&mut out, b"<<<<&&&>");
        out.push(',');
        super::append_go_json_string(&mut out, b"\xe2\x82x\xe2\x80\xa8");
        out.push(']');
        assert_eq!(out, r#"["\u003c\u003c\u003c\u003c\u0026\u0026\u0026\u003e","\ufffd\ufffdx\u2028"]"#);
    }

    #[test]
    fn json_span_scan_finds_escape_bytes_at_every_word_offset() {
        for offset in 0..8 {
            for byte in 0..=u8::MAX {
                let mut word = [b'x'; 8];
                word[offset] = byte;
                let must_stop = byte < b' '
                    || matches!(byte, b'"' | b'\\' | b'<' | b'>' | b'&')
                    || (byte == 0xe2 && offset >= 6);
                assert_eq!(
                    super::json_word_stops(u64::from_le_bytes(word)),
                    if must_stop { 0x80 << (offset * 8) } else { 0 }
                );
            }
        }
        for offset in 0..8 {
            let prefix = "x".repeat(32 + offset);
            let token = format!("{prefix}—\u{2028}→\u{2029}");
            assert_eq!(
                super::go_json_literal(token),
                format!(r#""{prefix}—\u2028→\u2029""#)
            );
        }
        let token = "01234567\"#<= >?";
        assert_eq!(
            super::go_json_literal(token),
            r##""01234567\"#\u003c= \u003e?""##
        );
        let token = b"leading plain text\xe2\x82";
        assert_eq!(super::go_json_literal(token), r#""leading plain text\ufffd\ufffd""#);
    }
}
