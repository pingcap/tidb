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

//! Go `encoding/hex`.

// Lowercase ASCII digit pairs indexed by the input byte.
const LOWER_PAIRS: &str = {
    const PAIRS: [u8; 512] = {
        let hex = b"0123456789abcdef";
        let mut pairs = [0; 512];
        let mut byte = 0;
        while byte < 256 {
            pairs[byte * 2] = hex[byte >> 4];
            pairs[byte * 2 + 1] = hex[byte & 15];
            byte += 1;
        }
        pairs
    };
    match std::str::from_utf8(&PAIRS) {
        Ok(pairs) => pairs,
        Err(_) => panic!("hex digits are ASCII"),
    }
};

/// Go `hex.EncodeToString`.
#[inline]
pub fn encode_to_string(bytes: &[u8]) -> String {
    let pair = |byte: u8| {
        let start = usize::from(byte) * 2;
        &LOWER_PAIRS[start..start + 2]
    };
    match bytes {
        [] => return String::new(),
        [byte] => return pair(*byte).to_owned(),
        _ if bytes.len() <= 32 => {
            // Short keys can append known UTF-8 pairs directly to the result.
            let mut text = String::with_capacity(bytes.len() * 2);
            for &byte in bytes {
                text.push_str(pair(byte));
            }
            return text;
        }
        _ => {}
    }
    let mut encoded = Vec::new();
    append_hex(&mut encoded, bytes, b'a');
    String::from_utf8(encoded).expect("hex digits are ASCII")
}

/// Encodes bytes as uppercase hexadecimal, retaining leading zeroes.
pub fn encode_uppercase_to_string(bytes: &[u8]) -> String {
    let mut encoded = Vec::new();
    append_uppercase(&mut encoded, bytes);
    String::from_utf8(encoded).expect("hex digits are ASCII")
}

/// Appends two uppercase hexadecimal digits per byte.
pub fn append_uppercase(dst: &mut Vec<u8>, bytes: &[u8]) {
    append_hex(dst, bytes, b'A');
}

/// Go `hex.Encode`. Writes two lowercase hexadecimal digits per input byte.
///
/// # Panics
/// Panics if the destination is too short.
#[inline]
pub fn encode(dst: &mut [u8], bytes: &[u8]) -> usize {
    let len = bytes.len() * 2;
    encode_hex(&mut dst[..len], bytes, b'a');
    len
}

fn append_hex(dst: &mut Vec<u8>, bytes: &[u8], first_letter: u8) {
    let start = dst.len();
    let end = start
        .checked_add(bytes.len() * 2)
        .expect("hex length overflow");
    dst.resize(end, 0);
    encode_hex(&mut dst[start..], bytes, first_letter);
}

fn encode_hex(dst: &mut [u8], bytes: &[u8], first_letter: u8) {
    let (pairs, _) = dst.as_chunks_mut::<2>();
    let digit = |nibble| {
        b'0' + nibble
            + if nibble > 9 {
                first_letter - b'0' - 10
            } else {
                0
            }
    };
    for (&byte, pair) in bytes.iter().zip(pairs) {
        *pair = [digit(byte >> 4), digit(byte & 15)];
    }
}

const INVALID: u8 = 255;
const DIGITS: [u8; 256] = {
    let mut digits = [INVALID; 256];
    let mut i = 0;
    while i < 16 {
        if i < 10 {
            digits[b'0' as usize + i] = i as u8;
        } else {
            digits[b'a' as usize + i - 10] = i as u8;
            digits[b'A' as usize + i - 10] = i as u8;
        }
        i += 1;
    }
    digits
};

/// Decodes complete hex digit pairs and reports the first invalid input byte.
///
/// # Panics
/// Panics if the destination has fewer bytes than there are pairs.
#[inline]
pub fn decode_pairs(dst: &mut [u8], pairs: &[[u8; 2]]) -> Result<(), u8> {
    for (out, &[a, b]) in dst[..pairs.len()].iter_mut().zip(pairs) {
        let hi = DIGITS[a as usize];
        let lo = DIGITS[b as usize];
        if hi | lo == INVALID {
            return Err(if hi == INVALID { a } else { b });
        }
        *out = hi << 4 | lo;
    }
    Ok(())
}

/// Go `hex.Decode` for a caller that drops the error: decodes the pairs
/// before the first invalid one, as far as `dst` holds them, and returns how
/// many bytes it wrote.
#[inline]
pub fn decode_prefix(dst: &mut [u8], text: impl AsRef<[u8]>) -> usize {
    let (pairs, _) = text.as_ref().as_chunks::<2>();
    let mut len = 0;
    for (out, &[a, b]) in dst.iter_mut().zip(pairs) {
        let (hi, lo) = (DIGITS[a as usize], DIGITS[b as usize]);
        if hi | lo == INVALID {
            break;
        }
        *out = hi << 4 | lo;
        len += 1;
    }
    len
}

/// Go `hex.DecodeString`, with its errors' text.
pub fn decode_string(text: impl AsRef<[u8]>) -> Result<Vec<u8>, String> {
    let input = text.as_ref();
    if let Some(&first) = input.first() {
        if !first.is_ascii_hexdigit() {
            return Err(invalid_byte_message(first));
        }
    }
    let (pairs, tail) = input.as_chunks::<2>();
    if !tail.is_empty() {
        // Go reports the first invalid byte before its odd-length error.
        // Check blocks without writing a prefix that will be discarded.
        let (blocks, tail) = input.as_chunks::<16>();
        let invalid_block = blocks.iter().find(|block| {
            !block
                .iter()
                .fold(true, |valid, byte| valid & byte.is_ascii_hexdigit())
        });
        let rest = invalid_block.map_or(tail, |block| block.as_slice());
        if let Some(&byte) = rest.iter().find(|byte| !byte.is_ascii_hexdigit()) {
            return Err(invalid_byte_message(byte));
        }
        return Err("encoding/hex: odd length hex string".to_owned());
    }
    let mut out = vec![0; pairs.len()];
    decode_pairs(&mut out, pairs).map_err(invalid_byte_message)?;
    Ok(out)
}

/// Go `hex.InvalidByteError.Error` formats a byte as a Unicode code point.
pub fn invalid_byte_message(byte: u8) -> String {
    const PREFIX: &str = "encoding/hex: invalid byte: U+00";
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut message = String::with_capacity(PREFIX.len() + 7);
    message.push_str(PREFIX);
    message.push(char::from(HEX[usize::from(byte >> 4)]));
    message.push(char::from(HEX[usize::from(byte & 15)]));
    // strconv.IsPrint's Latin-1 ranges for the optional quoted character.
    if matches!(byte, 0x20..=0x7e | 0xa1..=0xac | 0xae..=0xff) {
        message.push_str(" '");
        message.push(char::from(byte));
        message.push('\'');
    }
    message
}

#[cfg(test)]
mod tests {
    use super::decode_string;

    #[test]
    fn invalid_byte_message_uses_go_printability_and_first_error() {
        for (text, message) in [
            ("雪", "encoding/hex: invalid byte: U+00E9 'é'"),
            ("00é0", "encoding/hex: invalid byte: U+00C3 'Ã'"),
            ("a\n0", "encoding/hex: invalid byte: U+000A"),
            ("af0", "encoding/hex: odd length hex string"),
            ("g0?", "encoding/hex: invalid byte: U+0067 'g'"),
            ("a?", "encoding/hex: invalid byte: U+003F '?'"),
        ] {
            assert_eq!(decode_string(text).unwrap_err(), message);
        }
        for pos in 0..65 {
            let mut hex = "a".repeat(65);
            hex.replace_range(pos..=pos, "g");
            if pos < 64 {
                hex.replace_range(pos + 1..=pos + 1, "?");
            }
            assert_eq!(
                decode_string(&hex).unwrap_err(),
                "encoding/hex: invalid byte: U+0067 'g'",
                "first invalid byte at {pos}"
            );
        }
    }
}
