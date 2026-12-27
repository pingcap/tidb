// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Go `net/url`.

/// Go `validUserinfo` (RFC 3986 section 3.2.1, plus Go's tolerated `@`).
/// Go ranges over runes, so a non-ASCII byte is rejected like any other.
#[must_use]
pub fn valid_userinfo(s: &[u8]) -> bool {
    s.iter().all(|&c| {
        c.is_ascii_alphanumeric()
            || matches!(
                c,
                b'-' | b'.'
                    | b'_'
                    | b':'
                    | b'~'
                    | b'!'
                    | b'$'
                    | b'&'
                    | b'\''
                    | b'('
                    | b')'
                    | b'*'
                    | b'+'
                    | b','
                    | b';'
                    | b'='
                    | b'%'
                    | b'@'
            )
    })
}
