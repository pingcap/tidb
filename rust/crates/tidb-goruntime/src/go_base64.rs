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

//! Go `encoding/base64.StdEncoding`, which `encoding/json` uses for `[]byte`.

use std::fmt;

use base64_simd::{AsOut as _, STANDARD};

/// Go `base64.CorruptInputError`: the offset of the byte that is not base64.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CorruptInputError(pub usize);

impl fmt::Display for CorruptInputError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "illegal base64 data at input byte {}", self.0)
    }
}

impl std::error::Error for CorruptInputError {}

/// Go `StdEncoding.EncodeToString`.
#[must_use]
pub fn encode_to_string(bytes: &[u8]) -> String {
    STANDARD.encode_to_string(bytes)
}

/// Go `StdEncoding.DecodeString`: padding is required, CR and LF are skipped,
/// and the unused low bits of the last symbol are ignored.
///
/// # Errors
/// The first byte Go refuses.
pub fn decode_string(input: &[u8]) -> Result<Vec<u8>, CorruptInputError> {
    match STANDARD.decode_to_vec(input) {
        Ok(bytes) => Ok(bytes),
        Err(_) => decode_with_go_rules(input),
    }
}

// A value outside the sextet range marks a non-alphabet byte.
const BASE64_DIGITS: [u8; 256] = {
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut digits = [u8::MAX; 256];
    let mut i = 0;
    while i < alphabet.len() {
        digits[alphabet[i] as usize] = i as u8;
        i += 1;
    }
    digits
};

/// Decodes a short block into `dst`, including the unused low bits that Go ignores.
pub fn decode_tail(input: &[u8], dst: &mut [u8]) -> Result<usize, CorruptInputError> {
    let mut word = 0u32;
    let mut count = 0;
    let mut len = 0;
    for (index, &byte) in input.iter().enumerate() {
        let digit = BASE64_DIGITS[usize::from(byte)];
        if digit < 64 {
            word = (word << 6) | u32::from(digit);
            count += 1;
            if count == 4 {
                dst[len..len + 3].copy_from_slice(&word.to_be_bytes()[1..]);
                len += 3;
                count = 0;
            }
        } else if byte == b'=' {
            check_padding(input, index, count)?;
            let final_bytes = (word << (6 * (4 - count))).to_be_bytes();
            dst[len..len + count - 1].copy_from_slice(&final_bytes[1..count]);
            return Ok(len + count - 1);
        } else if !matches!(byte, b'\r' | b'\n') {
            return Err(CorruptInputError(index));
        }
    }
    if count == 0 {
        Ok(len)
    } else {
        Err(CorruptInputError(input.len() - count))
    }
}

// Go's decodeQuantum reports offsets against the original input, including
// the byte immediately before an incorrect second '=' after skipped CR/LF.
fn check_padding(input: &[u8], pad: usize, count: usize) -> Result<(), CorruptInputError> {
    if count < 2 {
        return Err(CorruptInputError(pad));
    }
    let mut cursor = pad + 1;
    if count == 2 {
        cursor += leading_line_breaks(&input[cursor..]);
        match input.get(cursor) {
            Some(b'=') => cursor += 1,
            Some(_) => return Err(CorruptInputError(cursor - 1)),
            None => return Err(CorruptInputError(cursor)),
        }
    }
    cursor += leading_line_breaks(&input[cursor..]);
    if cursor < input.len() {
        return Err(CorruptInputError(cursor));
    }
    Ok(())
}

/// Go's StdEncoding skips CR/LF and ignores unused low bits in the last symbol.
#[cold]
fn decode_with_go_rules(input: &[u8]) -> Result<Vec<u8>, CorruptInputError> {
    const CHUNK: usize = 256;
    // Leave room for a carried quartet whose padding crosses a block boundary.
    let mut symbols = [0; CHUNK + 4];
    let mut decoded = [0; CHUNK / 4 * 3 + 2];
    let mut pending = 0;
    let mut result = Vec::new();
    let start = if matches!(input.first(), Some(b'\r' | b'\n')) {
        leading_line_breaks(input)
    } else {
        0
    };
    let rest = &input[start..];
    let (head, rest) = rest.split_at(rest.len().min(16));
    let mut offset = start;
    for data in std::iter::once(head).chain(rest.chunks(CHUNK)) {
        let used = pending + copy_symbols(data, &mut symbols[pending..]);
        let whole = used & !3;
        let tail = &symbols[whole..used];
        let bytes =
            base64_simd::STANDARD_NO_PAD.decode(&symbols[..whole], decoded.as_mut_slice().as_out());
        match bytes {
            Ok(bytes) if tail.iter().all(|b| BASE64_DIGITS[usize::from(*b)] < 64) => {
                if !bytes.is_empty() {
                    if result.is_empty() {
                        result.reserve((input.len() - start) / 4 * 3);
                    }
                    result.extend_from_slice(bytes);
                }
                pending = used - whole;
                symbols.copy_within(whole..used, 0);
                offset += data.len();
            }
            _ => {
                let bad = symbols[..used]
                    .iter()
                    .position(|&b| BASE64_DIGITS[usize::from(b)] == u8::MAX)
                    .expect("an invalid symbol or padding ended the block");
                let byte = symbols[bad];
                // The carry contains only alphabet bytes, so the first raw
                // occurrence of this byte is the one flagged in this block.
                let at = offset + memchr::memchr(byte, data).unwrap();
                if byte != b'=' {
                    return Err(CorruptInputError(at));
                }
                check_padding(input, at, bad % 4)?;
                let end = (bad | 3) + 1;
                symbols[bad..end].fill(b'=');
                let n = decode_tail(&symbols[..end], &mut decoded)?;
                result.extend_from_slice(&decoded[..n]);
                return Ok(result);
            }
        }
    }
    if pending == 0 {
        Ok(result)
    } else {
        Err(CorruptInputError(input.len() - pending))
    }
}

/// Copies a block without CR/LF. Long symbol runs are copied together; when
/// line breaks cluster, compacting bytes avoids a search and copy per symbol.
pub fn copy_symbols(data: &[u8], symbols: &mut [u8]) -> usize {
    let mut breaks = memchr::memchr2_iter(b'\r', b'\n', data);
    let first = breaks.next().unwrap_or(data.len());
    symbols[..first].copy_from_slice(&data[..first]);
    let mut used = first;
    if first < data.len() {
        let rest = &data[first + 1..];
        let sample = &rest[..rest.len().min(32)];
        if sample.iter().filter(|b| matches!(b, b'\r' | b'\n')).count() > 2 {
            for &byte in rest {
                symbols[used] = byte;
                used += usize::from(!matches!(byte, b'\r' | b'\n'));
            }
        } else {
            let mut start = first + 1;
            for end in breaks.chain(std::iter::once(data.len())) {
                let run = &data[start..end];
                symbols[used..used + run.len()].copy_from_slice(run);
                used += run.len();
                start = end + 1;
            }
        }
    }

    used
}

/// The CR and LF at the start of a text.
pub fn leading_line_breaks(bytes: &[u8]) -> usize {
    let mut i = 0;
    for block in bytes.as_chunks::<16>().0 {
        if block.map(|b| matches!(b, b'\r' | b'\n')) != [true; 16] {
            break;
        }
        i += 16;
    }
    i + bytes[i..]
        .iter()
        .take_while(|b| matches!(b, b'\r' | b'\n'))
        .count()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Answers of Go's `base64.StdEncoding.DecodeString`.
    #[test]
    fn decode_string_as_go() {
        for (text, answer) in GO_ANSWERS {
            let got = decode_string(text.as_bytes()).map_err(|error| error.0);
            assert_eq!(got.as_deref(), answer.as_ref().map(|bytes| *bytes), "{text:?}");
        }
    }

    #[rustfmt::skip]
    const GO_ANSWERS: &[(&str, Result<&[u8], usize>)] = &[
        ("", Ok(&[])),
        ("QQ==", Ok(&[65])),
        ("QUJD", Ok(&[65, 66, 67])),
        ("QUJDRA==", Ok(&[65, 66, 67, 68])),
        ("QUJD\nRA==", Ok(&[65, 66, 67, 68])),
        ("\r\nQU\nJD\r\n", Ok(&[65, 66, 67])),
        ("QQ==QQ==", Err(4)),
        ("QQ=B", Err(2)),
        ("QQ=", Err(3)),
        ("QQ", Err(0)),
        ("Q", Err(0)),
        ("Q===", Err(1)),
        ("====", Err(0)),
        ("=", Err(0)),
        ("QR==", Ok(&[65])),
        ("QUK=", Ok(&[65, 66])),
        ("QUJ", Err(0)),
        ("QQ=\n=", Ok(&[65])),
        ("QQ=\n", Err(4)),
        ("QQ==\n", Ok(&[65])),
        ("QQ==\nA", Err(5)),
        ("QU*D", Err(2)),
        ("QUJDQ*==", Err(5)),
        ("QUJDQUJDQUJDQUJDQUJD*A==", Err(20)),
        ("QUJD RA==", Err(4)),
        (" QUJD", Err(0)),
        ("é", Err(0)),
        ("QUJDRA=\nX", Err(7)),
        ("QUJDR\n", Err(5)),
        ("QUJDRA\r=\r=\r", Ok(&[65, 66, 67, 68])),
        ("90AA=a", Err(4)),
        ("A+++/9B/9b", Err(8)),
        ("0A0B9b9a09+", Err(8)),
        ("/+BA9A+B/0a0+90bb", Err(16)),
        ("b/09B9+aa09+BAb+A09B9AbB/A0+bb0a9bB", Err(32)),
        ("b/+A/b++bB", Err(8)),
        ("+9a9AbaBB+B99B+a+B//9AAb0aAb", Ok(&[251, 214, 189, 1, 182, 129, 7, 224, 125, 244, 31, 154, 248, 31, 255, 244, 0, 27, 209, 160, 27])),
        ("//A=/0/AbaBa0b", Err(4)),
        ("/bbAA", Err(4)),
        ("909/BBa/9a9Aa/0AA/A0A09bB=/a+/", Err(25)),
        ("A9Bb9/A9a+0b//bbA09/+aAA9AB/90//9AaA", Ok(&[3, 208, 91, 247, 240, 61, 107, 237, 27, 255, 246, 219, 3, 79, 127, 249, 160, 0, 244, 0, 127, 247, 79, 255, 244, 6, 128])),
        ("Abb/bbB/0\n00b99a0++", Err(17)),
        ("/B/*b+099AB09/BAbb+90=b+bA", Err(3)),
        ("a/0/+b+ab/AA90a0BA0b/ab\n+++Ba+A99", Ok(&[107, 253, 63, 249, 191, 154, 111, 240, 0, 247, 70, 180, 4, 13, 27, 253, 166, 254, 251, 224, 90, 248, 15, 125])),
        ("9b+000bb0Ba9+9++9Ba++/=0900/BB/BbA+999", Err(22)),
        ("A", Err(0)),
        ("/aAab9aa*00Aaabb/+B/a/09/9baB/9Ab+0", Err(8)),
        ("b+A/0B/+9Aa", Err(8)),
        ("bB0B++A9A/a9B/+B++abAB+/", Ok(&[108, 29, 1, 251, 224, 61, 3, 246, 189, 7, 255, 129, 251, 230, 155, 0, 31, 191])),
        ("b+\rbaaA0baA++B90/a0b+AaAa0+", Err(25)),
        ("+a", Err(0)),
        ("0+/+BaaAB0+B9b++Aa0BaA+BBbaB+/9*ab/A", Err(31)),
        ("bbaAa//b+9b0abaA+AAA+Aa+/B9B09bBa", Err(32)),
        ("+09A///a9bbB=9A09AB9", Err(12)),
        ("9bB", Err(0)),
        ("9//A9b99*/9/aBABa99bAA9/0/+abBbbB00", Err(8)),
        ("A+09", Ok(&[3, 237, 61])),
        ("9aA", Err(0)),
        ("+A///99a9a009a0/Aaa0a//b", Ok(&[248, 15, 255, 255, 223, 90, 245, 173, 52, 245, 173, 63, 1, 166, 180, 107, 255, 219])),
        ("0AbA009=9a0Ba", Err(8)),
        ("\r/aa+/\rBA9B9baAb990/b0+B/9BA99b0+", Err(30)),
        ("b+baBabb/", Err(8)),
        ("+009/bAA/9a++\rb0A\rBAB09bbB+/a", Err(26)),
        ("/A=b+a9aa0AaaA", Err(2)),
        ("+0bbA+9B0Aba9BAbb+B9", Ok(&[251, 70, 219, 3, 239, 65, 208, 6, 218, 244, 16, 27, 111, 224, 125])),
        ("/b9BbBB9a/aaB+B/+/a*0Aa0a9+bba", Err(19)),
        ("/++", Err(0)),
        ("aa/0b0aAAa+b0A0/0+bA+aBAB90B90B", Err(28)),
        ("bBaAaB0B9a", Err(8)),
        ("/BA/99bbA/B/aB/aA90aAbBBabbA/++bBb9A9A", Err(36)),
        ("9Ab0Aa/990/+B0A9+a/A++9baABb9", Err(28)),
        ("aB0", Err(0)),
        ("/90a/9bAa0/9b+9/A=0b/B9*+/B", Err(17)),
        ("+9900a+\nbB+9/aBB9b99b9A", Err(21)),
        ("b9A/999b*+AB9A/A0+", Err(8)),
        ("B0A9+", Err(4)),
        ("/90+aB+B++a0/0+bAb+/9bbAAb9A+BBAB9//09B", Err(36)),
        ("B0++9Ba90Bb/+AB*+b99+a0B/b9b0", Err(15)),
        ("a/B90/ABaBa+B/=+B9/0\n", Err(14)),
        ("bA+A/Aa/+0b09BBB09///", Err(20)),
        ("Aba09\r*9AaA0A\nB9+999b*+9", Err(6)),
        ("0bAAaa", Err(4)),
        ("00a+bb/0/+++b//a9+a+0A9aBBbaAA", Err(28)),
        ("+0a0b/B9Ab/A\r9+BA/", Err(17)),
        ("/B\nabb+99B/9+bB/9", Ok(&[252, 22, 155, 111, 239, 125, 7, 255, 126, 108, 31, 253])),
        ("09bbBBB0+abba0Bb//b/b9ab=0A+Aa9B/", Err(24)),
        ("a*Ab/", Err(1)),
        ("/0/b", Ok(&[255, 79, 219])),
        ("AB=900abaaA/a+b9+9a0AA+bA", Err(2)),
        ("AAaa+AB9", Ok(&[0, 6, 154, 248, 0, 125])),
    ];
}
