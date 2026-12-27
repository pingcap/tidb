// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Go `unicode/utf8`, whose decoder replaces each invalid byte by itself.

/// From this length on, checking the whole text with SIMD first pays off.
pub const MIN_SIMD_UTF8_LEN: usize = 64;

/// The text and the number of bytes of an incomplete last character, `None`
/// for bytes that are invalid elsewhere.
#[must_use]
pub fn utf8_with_incomplete_tail(bytes: &[u8]) -> Option<(&str, usize)> {
    match simdutf8::compat::from_utf8(bytes) {
        Ok(valid) => Some((valid, 0)),
        Err(error) if error.error_len().is_none() => {
            // Go consumes each byte of an incomplete final character separately.
            let (prefix, incomplete) = bytes.split_at(error.valid_up_to());
            simdutf8::basic::from_utf8(prefix)
                .ok()
                .map(|valid| (valid, incomplete.len()))
        }
        Err(_) => None,
    }
}
