// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `string` bytes carried inside a Rust `str`.
//!
//! A Go `string` is an arbitrary byte sequence: TiDB scans COM_QUERY bytes
//! as-is (`hack.String`), so a `latin1`/`binary`/`utf8mb4` client's SQL text
//! and its string literals may hold bytes that are not UTF-8, and those bytes
//! reach storage unchanged. This crate's SQL text is a `str`, so every byte
//! that is not part of valid UTF-8 travels as one ESCAPE character from the
//! last 128 code points of Unicode (U+10FF80..=U+10FFFF, private use and
//! noncharacters): escape `U+10FF00 + b` stands for the raw byte `b`
//! (`0x80..=0xFF`; a byte below `0x80` is always valid UTF-8).
//!
//! The mapping is lossless in both directions. A VALID character inside the
//! escape range is itself escaped byte by byte by [`bytes_to_str`], so
//! [`str_to_bytes`] restores exactly the bytes that came in. Text that is
//! valid UTF-8 and holds no escape-range character -- every ordinary
//! statement -- is borrowed unchanged by both functions.
//!
//! The consequence for the rest of the stack: inside SQL text and string
//! literal values, an escape character MEANS its raw byte. Code that turns a
//! literal into datum bytes, or SQL-derived text into wire bytes, converts
//! with [`str_to_bytes`].

use std::borrow::Cow;

/// The code point whose low byte is the escaped raw byte.
const ESCAPE_BASE: u32 = 0x10_FF00;
/// The first escape character, standing for raw byte `0x80`.
const FIRST_ESCAPE: u32 = ESCAPE_BASE + 0x80;

/// Whether `c` is an escape character, which stands for one raw byte.
#[must_use]
pub const fn is_escape(c: char) -> bool {
    c as u32 >= FIRST_ESCAPE
}

/// Whether `text` holds any escape character. Every escape is encoded as
/// `F4 8F BE xx` or `F4 8F BF xx`, so a byte scan decides it.
#[must_use]
pub fn contains_escapes(text: &str) -> bool {
    first_escape(text.as_bytes()).is_some()
}

// The unread bytes come from a valid str. Every F4 starts a four-byte scalar.
fn first_escape(bytes: &[u8]) -> Option<usize> {
    let first = memchr::memchr(0xF4, bytes)?;
    if bytes[first + 1] == 0x8F && bytes[first + 2] >= 0xBE {
        return Some(first);
    }
    // Other plane-16 characters also start with F4. Match the full prefix
    // when this occurs, avoiding a separate search per character.
    let start = first + 4;
    bytes[start..]
        .windows(3)
        .position(|w| matches!(w, [0xF4, 0x8F, 0xBE | 0xBF]))
        .map(|offset| start + offset)
}

/// The first `limit` original bytes, still carried in a Rust string, and
/// the full byte length before the cut. A partial UTF-8 scalar at the cut
/// is represented by one escape per retained byte.
#[must_use]
pub fn byte_prefix(text: &str, limit: usize) -> (Cow<'_, str>, usize) {
    let bytes = text.as_bytes();
    let mut end = limit.min(bytes.len());
    let mut length = bytes.len();
    if let Some(first) = first_escape(bytes) {
        // Each four-byte escape contributes exactly one original byte.
        length -= 3 * count_escapes(&bytes[first..]);
        if limit >= length {
            return (Cow::Borrowed(text), length);
        }
        // Each escape starting before the cut extends the carrier prefix
        // by three bytes. Inspect only the newly included starts each time.
        let mut scanned = first;
        while scanned < end {
            let lookahead = end.saturating_add(2).min(bytes.len());
            let additional = 3 * count_escapes(&bytes[scanned..lookahead]);
            scanned = end;
            end += additional;
        }
    }
    let boundary = text.floor_char_boundary(end);
    if boundary == end {
        return (Cow::Borrowed(&text[..end]), length);
    }
    let mut prefix = text[..boundary].to_owned();
    prefix.extend(bytes[boundary..end].iter().copied().map(escape));
    (Cow::Owned(prefix), length)
}

fn count_escapes(mut bytes: &[u8]) -> usize {
    fn matches_prefix(w: &[u8]) -> u8 {
        u8::from((w[0] == 0xF4) & (w[1] == 0x8F) & (w[2] >= 0xBE))
    }

    // Accumulating 64 one-byte flags at a time lets the compiler use
    // byte-wide vector operations. Keep two lookahead bytes across blocks.
    let mut count = 0;
    while let Some(block) = bytes.first_chunk::<66>() {
        count += usize::from(block.windows(3).map(matches_prefix).sum::<u8>());
        bytes = &bytes[64..];
    }
    count + usize::from(bytes.windows(3).map(matches_prefix).sum::<u8>())
}

/// Carries Go string bytes in a `str`: valid UTF-8 is kept, and each byte of
/// an invalid sequence (or of an escape-range character) becomes its escape.
#[must_use]
pub fn bytes_to_str(bytes: &[u8]) -> Cow<'_, str> {
    if let Ok(text) = std::str::from_utf8(bytes) {
        if !contains_escapes(text) {
            return Cow::Borrowed(text);
        }
    }
    let mut out = String::with_capacity(bytes.len() + bytes.len() / 2);
    for chunk in bytes.utf8_chunks() {
        for c in chunk.valid().chars() {
            if is_escape(c) {
                let mut buffer = [0u8; 4];
                for byte in c.encode_utf8(&mut buffer).as_bytes() {
                    out.push(escape(*byte));
                }
            } else {
                out.push(c);
            }
        }
        for byte in chunk.invalid() {
            out.push(escape(*byte));
        }
    }
    Cow::Owned(out)
}

/// Carries Go string bytes in a `str` with EVERY byte at or above `0x80` as
/// its escape, valid UTF-8 or not, so each source byte is one character.
///
/// A multibyte client encoding (GBK, GB18030) has characters whose bytes may
/// happen to form valid UTF-8 across a character boundary; the scanner's
/// `skipRune` measures those characters in source bytes, which this form
/// keeps one to one. [`str_to_bytes`] restores the bytes as for
/// [`bytes_to_str`].
#[must_use]
pub fn bytes_to_escaped_str(bytes: &[u8]) -> Cow<'_, str> {
    if bytes.is_ascii() {
        return Cow::Borrowed(std::str::from_utf8(bytes).expect("ASCII is UTF-8"));
    }
    Cow::Owned(
        bytes
            .iter()
            .map(|byte| {
                if byte.is_ascii() {
                    char::from(*byte)
                } else {
                    escape(*byte)
                }
            })
            .collect(),
    )
}

/// The exact Go string bytes a `str` produced by [`bytes_to_str`] carries:
/// each escape character becomes its raw byte, everything else its UTF-8.
#[must_use]
pub fn str_to_bytes(text: &str) -> Cow<'_, [u8]> {
    let bytes = text.as_bytes();
    match first_escape(bytes) {
        None => Cow::Borrowed(bytes),
        Some(first) => Cow::Owned(decode_escapes(bytes.to_vec(), first)),
    }
}

/// Takes ownership of SQL text and returns its original Go string bytes
/// in the same allocation.
#[must_use]
pub fn string_into_bytes(text: String) -> Vec<u8> {
    let bytes = text.into_bytes();
    match first_escape(&bytes) {
        None => bytes,
        Some(first) => decode_escapes(bytes, first),
    }
}

fn decode_escapes(mut bytes: Vec<u8>, first: usize) -> Vec<u8> {
    let mut read = first;
    let mut write = first;
    while let Some(word) = bytes[read..].first_chunk::<4>().copied() {
        let literal_len = match word {
            [0xF4, 0x8F, third @ (0xBE | 0xBF), fourth] => {
                // The last seven bits distinguish the 128 escape characters.
                bytes[write] = 0x80 | ((third & 1) << 6) | (fourth & 0x3F);
                read += 4;
                write += 1;
                continue;
            }
            // Recheck nearby F4 bytes before scanning a longer literal run.
            [_, 0xF4, _, _] => 1,
            [_, _, 0xF4, _] => 2,
            [_, _, _, 0xF4] => 3,
            _ => first_escape(&bytes[read + 4..]).map_or(bytes.len() - read, |i| 4 + i),
        };
        bytes.copy_within(read..read + literal_len, write);
        read += literal_len;
        write += literal_len;
    }
    bytes.copy_within(read.., write);
    bytes.truncate(write + (bytes.len() - read));
    bytes
}

/// The escape character for a raw byte `0x80..=0xFF`.
fn escape(byte: u8) -> char {
    debug_assert!(byte >= 0x80, "an ASCII byte is valid UTF-8");
    char::from_u32(ESCAPE_BASE + u32::from(byte)).expect("U+10FF80..=U+10FFFF are scalar values")
}

#[cfg(test)]
mod tests {
    use super::{
        bytes_to_escaped_str, bytes_to_str, contains_escapes, is_escape, str_to_bytes,
        string_into_bytes,
    };
    use std::borrow::Cow;

    #[test]
    fn valid_utf8_without_escapes_is_borrowed_both_ways() {
        let text = "SELECT HEX('└─é')";
        assert!(matches!(bytes_to_str(text.as_bytes()), Cow::Borrowed(t) if t == text));
        assert!(matches!(str_to_bytes(text), Cow::Borrowed(b) if b == text.as_bytes()));
    }

    #[test]
    fn owned_sql_reuses_its_buffer_when_there_are_no_escapes() {
        let text = String::from("SELECT 'é中🙂\u{100000}\u{10ff7f}'");
        let address = text.as_ptr();
        let bytes = string_into_bytes(text);
        assert_eq!(bytes.as_ptr(), address);
        assert_eq!(bytes, "SELECT 'é中🙂\u{100000}\u{10ff7f}'".as_bytes());
    }

    #[test]
    fn byte_prefix_preserves_every_cut_across_counting_blocks() {
        let mut raw = Vec::new();
        for padding in 0..16 {
            raw.extend(std::iter::repeat_n(b'x', padding));
            raw.extend_from_slice(b"\xff\x81");
            raw.extend_from_slice("🙂\u{10ff80}\u{10ff7f}".as_bytes());
        }
        for text in [bytes_to_str(&raw), bytes_to_escaped_str(&raw)] {
            for limit in 0..=raw.len() + 1 {
                let (prefix, total) = super::byte_prefix(&text, limit);
                assert_eq!(total, raw.len());
                assert_eq!(str_to_bytes(&prefix).as_ref(), &raw[..limit.min(total)]);
            }
        }
    }

    #[test]
    fn every_escape_byte_is_decoded_between_ordinary_runs() {
        let mut encoded = String::new();
        let mut expected = Vec::new();
        for byte in 0x80..=0xff {
            // A four-byte character just below
            // the escape boundary, plus a variable-length ordinary span.
            let ordinary = format!("\u{10ff7f}{}", "x".repeat(usize::from(byte % 32)));
            encoded.push_str(&ordinary);
            expected.extend_from_slice(ordinary.as_bytes());
            encoded.push(super::escape(byte));
            expected.push(byte);
        }
        assert_eq!(str_to_bytes(&encoded).as_ref(), expected);
        let address = encoded.as_ptr();
        let bytes = string_into_bytes(encoded);
        assert_eq!(bytes.as_ptr(), address);
        assert_eq!(bytes, expected);
    }

    #[test]
    fn invalid_bytes_round_trip_exactly() {
        for bytes in [
            &b"SELECT '\xe9'"[..],
            b"a\xe9b\xff\x80",
            b"\xc3",
            b"\xe2\x94",
            b"\xf4\x8f\xbe\x85",
            b"\xf4\x8f\xbf\xbf\xe9\xf4\x8f",
            "é\u{10ff80}\u{10ffff}x".as_bytes(),
        ] {
            let text = bytes_to_str(bytes);
            assert_eq!(str_to_bytes(&text).as_ref(), bytes, "{bytes:?}");
        }
    }

    #[test]
    fn escaped_form_has_one_character_per_byte_and_round_trips() {
        // GBK `D6D0` happens to be valid UTF-8 (U+05D0); it is escaped too.
        let bytes = b"SELECT '\xd6\xd0\x95\x5c'";
        let text = bytes_to_escaped_str(bytes);
        assert_eq!(text.chars().count(), bytes.len());
        assert!(text.chars().filter(|c| !c.is_ascii()).all(is_escape));
        assert_eq!(str_to_bytes(&text).as_ref(), bytes);
        assert!(matches!(
            bytes_to_escaped_str(b"SELECT 1"),
            Cow::Borrowed("SELECT 1")
        ));
    }

    #[test]
    fn each_invalid_byte_is_one_escape_character() {
        let text = bytes_to_str(b"a\xe9b");
        let chars: Vec<char> = text.chars().collect();
        assert_eq!(chars.len(), 3);
        assert_eq!(chars[0], 'a');
        assert!(is_escape(chars[1]));
        assert_eq!(chars[2], 'b');
        assert!(contains_escapes(&text));
        assert!(!contains_escapes("é\u{10ff7f}"));
    }
}
