// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Go `encoding/base64.StdEncoding`, which `encoding/json` uses for `[]byte`.

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Go `base64.CorruptInputError`: the offset of the byte that is not base64.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("illegal base64 data at input byte {0}")]
pub(crate) struct CorruptInputError(pub(crate) usize);

/// Go `StdEncoding.EncodeToString`.
pub(crate) fn encode_to_string(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let mut word = [0; 4];
        word[1..=chunk.len()].copy_from_slice(chunk);
        let word = u32::from_be_bytes(word);
        for index in 0..4 {
            out.push(if index <= chunk.len() {
                ALPHABET[(word >> (18 - 6 * index)) as usize & 63] as char
            } else {
                '='
            });
        }
    }
    out
}

/// Go `StdEncoding.DecodeString`: padding is required and CR and LF are
/// skipped.
pub(crate) fn decode_string(text: &str) -> Result<Vec<u8>, CorruptInputError> {
    let mut out = vec![0; text.len() / 4 * 3 + 2];
    let len = decode(text.as_bytes(), &mut out)?;
    out.truncate(len);
    Ok(out)
}

// A value outside the sextet range marks a non-alphabet byte.
const BASE64_DIGITS: [u8; 256] = {
    let mut digits = [u8::MAX; 256];
    let mut i = 0;
    while i < ALPHABET.len() {
        digits[ALPHABET[i] as usize] = i as u8;
        i += 1;
    }
    digits
};

// Go `Encoding.Decode`; the unused low bits of the last symbol are ignored.
fn decode(input: &[u8], dst: &mut [u8]) -> Result<usize, CorruptInputError> {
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

fn leading_line_breaks(bytes: &[u8]) -> usize {
    bytes.iter().take_while(|byte| matches!(byte, b'\r' | b'\n')).count()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Answers of Go's `base64.StdEncoding`.
    #[test]
    fn standard_encoding_as_go() {
        for raw in [&b""[..], b"f", b"fo", b"foo", b"foob", &[0, 0xff, 0x10, 0x80]] {
            assert_eq!(decode_string(&encode_to_string(raw)).unwrap(), raw);
        }
        assert_eq!(encode_to_string(b"fo"), "Zm8=");
        for (text, answer) in [
            ("QUJD\nRA==", Ok(&b"ABCD"[..])),
            ("QQ=\n=", Ok(b"A")),
            ("QR==", Ok(b"A")),
            ("Zm8", Err(0)),
            ("QQ==QQ==", Err(4)),
            ("QQ=B", Err(2)),
            ("====", Err(0)),
            ("QU*D", Err(2)),
        ] {
            assert_eq!(decode_string(text).map_err(|error| error.0).as_deref(), answer.as_ref().map(|bytes| *bytes), "{text:?}");
        }
    }
}
