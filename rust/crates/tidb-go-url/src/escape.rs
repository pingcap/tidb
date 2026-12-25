//! Go `net/url`'s escaping: `shouldEscape`, `unescape`, `escape` and their
//! exported wrappers.

use std::borrow::Cow;

use crate::Error;

/// Go `url.encoding`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Encoding {
    Path,
    PathSegment,
    Host,
    Zone,
    UserPassword,
    QueryComponent,
    Fragment,
}

const UPPERHEX: &[u8; 16] = b"0123456789ABCDEF";

/// Go `ishex`.
pub(crate) fn ishex(c: u8) -> bool {
    c.is_ascii_hexdigit()
}

/// Go `unhex`; the caller has checked [`ishex`].
pub(crate) fn unhex(c: u8) -> u8 {
    // ASCII digits hold 0..9 in the low nibble. A..F and a..f hold
    // 1..6 and have bit 6 set, so add nine for those letters.
    (c & 0x0f) + 9 * (c >> 6)
}

/// Go `shouldEscape`: whether `c` is escaped in the URL section `mode`.
pub(crate) fn should_escape(c: u8, mode: Encoding) -> bool {
    ESCAPE[mode as usize][usize::from(c)]
}

// Generate each row from the Go rules, so escaping and host validation
// classify bytes without repeating the character tests.
const ESCAPE: [[bool; 256]; 7] = {
    use Encoding::*;
    let modes = [
        Path,
        PathSegment,
        Host,
        Zone,
        UserPassword,
        QueryComponent,
        Fragment,
    ];
    let mut table = [[false; 256]; 7];
    let mut i = 0;
    while i < modes.len() {
        let mut c = 0;
        while c < 256 {
            table[modes[i] as usize][c] = escape_rule(c as u8, modes[i]);
            c += 1;
        }
        i += 1;
    }
    table
};

const fn escape_rule(c: u8, mode: Encoding) -> bool {
    use Encoding as E;
    if c.is_ascii_alphanumeric() {
        return false;
    }
    if matches!(mode, E::Host | E::Zone)
        && matches!(
            c,
            b'!' | b'$'
                | b'&'
                | b'\''
                | b'('
                | b')'
                | b'*'
                | b'+'
                | b','
                | b';'
                | b'='
                | b':'
                | b'['
                | b']'
                | b'<'
                | b'>'
                | b'"'
        )
    {
        return false;
    }
    match c {
        b'-' | b'_' | b'.' | b'~' => return false,
        b'$' | b'&' | b'+' | b',' | b'/' | b':' | b';' | b'=' | b'?' | b'@' => match mode {
            E::Path => return c == b'?',
            E::PathSegment => return matches!(c, b'/' | b';' | b',' | b'?'),
            E::UserPassword => return matches!(c, b'@' | b'/' | b'?' | b':'),
            E::QueryComponent => return true,
            E::Fragment => return false,
            E::Host | E::Zone => {}
        },
        _ => {}
    }
    if matches!(mode, E::Fragment) && matches!(c, b'!' | b'(' | b')' | b'*') {
        return false;
    }
    true
}

/// Go `unescape`.
pub(crate) fn unescape(s: &[u8], mode: Encoding) -> Result<Vec<u8>, Error> {
    if mode == Encoding::QueryComponent {
        return query_unescape(s);
    }
    let first = if s.first() == Some(&b'%') {
        Some(0)
    } else if matches!(mode, Encoding::Host | Encoding::Zone) {
        s.iter()
            .position(|&c| c == b'%' || c.is_ascii() && should_escape(c, mode))
    } else {
        memchr::memchr(b'%', s)
    };
    match first {
        Some(start) => unescape_from(s, mode, start),
        None => Ok(s.to_vec()),
    }
}

fn unescape_from(s: &[u8], mode: Encoding, start: usize) -> Result<Vec<u8>, Error> {
    let count = count_valid_escapes(&s[start..], mode)?;
    // As in Go, allocate only after validation has found the decoded length.
    let mut out = Vec::with_capacity(s.len() - 2 * count);
    out.extend_from_slice(&s[..start]);
    let mut rest = &s[start..];
    // Long literal runs can be copied in bulk. For short runs a byte loop
    // avoids a search and a slice copy between adjacent escapes.
    let sparse = count < rest.len() / 16;
    while let Some((&c, tail)) = rest.split_first() {
        if c == b'%' {
            out.push(unhex(tail[0]) << 4 | unhex(tail[1]));
            rest = &tail[2..];
        } else if sparse {
            let n = 1 + memchr::memchr(b'%', tail).unwrap_or(tail.len());
            let begin = out.len();
            out.extend_from_slice(&rest[..n]);
            if mode == Encoding::QueryComponent {
                replace_pluses(&mut out[begin..]);
            }
            rest = &rest[n..];
        } else {
            out.push(if mode == Encoding::QueryComponent && c == b'+' {
                b' '
            } else {
                c
            });
            rest = tail;
        }
    }
    Ok(out)
}

// Validate before allocating. Two lookahead bytes allow all sixteen positions
// in a block to be checked independently, including triplets crossing blocks.
fn count_valid_escapes(mut rest: &[u8], mode: Encoding) -> Result<usize, Error> {
    let host = matches!(mode, Encoding::Host | Encoding::Zone);
    let mut count = 0;
    if !host {
        while let Some(block) = rest.first_chunk::<18>() {
            let mut escapes = 0u8;
            let mut invalid = false;
            for i in 0..16 {
                let percent = block[i] == b'%';
                escapes += u8::from(percent);
                invalid |= percent & !(ishex(block[i + 1]) & ishex(block[i + 2]));
            }
            if invalid {
                break; // The scalar loop reports the first invalid triplet.
            }
            count += usize::from(escapes);
            rest = &rest[16..];
            if escapes == 0 {
                let Some(next) = memchr::memchr(b'%', rest) else {
                    return Ok(count);
                };
                rest = &rest[next..];
            }
        }
    }
    while let Some((&c, tail)) = rest.split_first() {
        if c == b'%' {
            let Some((&[hi, lo], suffix)) = tail.split_first_chunk::<2>() else {
                return Err(Error::Escape(rest.to_vec()));
            };
            if !ishex(hi) || !ishex(lo) {
                return Err(Error::Escape(rest[..3].to_vec()));
            }
            let value = unhex(hi) << 4 | unhex(lo);
            if mode == Encoding::Host && value < 128 && value != b'%'
                || mode == Encoding::Zone
                    && value != b'%'
                    && value != b' '
                    && should_escape(value, Encoding::Host)
            {
                return Err(Error::Escape(rest[..3].to_vec()));
            }
            count += 1;
            rest = suffix;
        } else {
            if host && c.is_ascii() && should_escape(c, mode) {
                return Err(Error::InvalidHost(vec![c]));
            }
            rest = tail;
        }
    }
    Ok(count)
}

fn replace_pluses(bytes: &mut [u8]) {
    for b in bytes {
        if *b == b'+' {
            *b = b' ';
        }
    }
}

/// Go `escape`.
pub(crate) fn escape(s: &[u8], mode: Encoding) -> Vec<u8> {
    escape_cow(s, mode).into_owned()
}

pub(crate) fn escape_cow(s: &[u8], mode: Encoding) -> Cow<'_, [u8]> {
    let row = &ESCAPE[mode as usize];
    let Some(first) = s.iter().position(|&c| row[usize::from(c)]) else {
        return Cow::Borrowed(s);
    };
    // A short component can expand to three bytes per escaped byte.
    // Reserve that space once without tripling long, mostly plain components.
    let mut out = Vec::with_capacity(s.len() + 2 * (s.len() - first).min(32));
    append_from_escape(&mut out, s, mode, first);
    Cow::Owned(out)
}

/// Append an escaped component when the caller is already building a URL.
pub(crate) fn append_escaped(t: &mut Vec<u8>, s: &[u8], mode: Encoding) {
    let row = &ESCAPE[mode as usize];
    let Some(first) = s.iter().position(|&c| row[usize::from(c)]) else {
        t.extend_from_slice(s);
        return;
    };
    t.reserve(s.len() + 2);
    append_from_escape(t, s, mode, first);
}

fn append_from_escape(t: &mut Vec<u8>, s: &[u8], mode: Encoding, first: usize) {
    let row = &ESCAPE[mode as usize];
    t.extend_from_slice(&s[..first]);
    for &c in &s[first..] {
        if !row[usize::from(c)] {
            t.push(c);
        } else if c == b' ' && mode == Encoding::QueryComponent {
            t.push(b'+');
        } else {
            t.extend_from_slice(&[
                b'%',
                UPPERHEX[usize::from(c >> 4)],
                UPPERHEX[usize::from(c & 15)],
            ]);
        }
    }
}

/// Checks a path or fragment hint against the decoded bytes without allocating.
pub(crate) fn unescape_matches(mut raw: &[u8], mut decoded: &[u8]) -> bool {
    while let Some((&first, tail)) = raw.split_first() {
        let byte = if first == b'%' {
            let Some(([upper, lower], rest)) = tail.split_first_chunk::<2>() else {
                return false;
            };
            if !ishex(*upper) || !ishex(*lower) {
                return false;
            }
            raw = rest;
            (unhex(*upper) << 4) | unhex(*lower)
        } else {
            raw = tail;
            first
        };
        let Some(rest) = decoded.strip_prefix(&[byte]) else {
            return false;
        };
        decoded = rest;
    }
    decoded.is_empty()
}

/// Go `url.QueryUnescape`.
#[inline]
pub fn query_unescape(s: &[u8]) -> Result<Vec<u8>, Error> {
    if s.is_empty() {
        return Ok(Vec::new());
    }
    query_unescape_cow(s).map(Cow::into_owned)
}

/// Borrows an unchanged component and skips its plain prefix when decoding.
pub(crate) fn query_unescape_cow(s: &[u8]) -> Result<Cow<'_, [u8]>, Error> {
    if s.first() == Some(&b'%') {
        return unescape_from(s, Encoding::QueryComponent, 0).map(Cow::Owned);
    }
    let Some(first) = memchr::memchr2(b'%', b'+', s) else {
        return Ok(Cow::Borrowed(s));
    };
    if s[first] == b'+' && memchr::memchr(b'%', &s[first + 1..]).is_none() {
        let mut out = s.to_vec();
        replace_pluses(&mut out[first..]);
        return Ok(Cow::Owned(out));
    }
    unescape_from(s, Encoding::QueryComponent, first).map(Cow::Owned)
}

/// Go `url.PathUnescape`.
#[inline]
pub fn path_unescape(s: &[u8]) -> Result<Vec<u8>, Error> {
    unescape(s, Encoding::PathSegment)
}

/// Go `url.QueryEscape`.
pub fn query_escape(s: &[u8]) -> Vec<u8> {
    escape(s, Encoding::QueryComponent)
}

/// Go `url.QueryEscape` as text: the escaped form is ASCII.
#[must_use]
pub fn query_escape_string(s: impl AsRef<[u8]>) -> String {
    String::from_utf8(query_escape(s.as_ref())).expect("an escaped query component is ASCII")
}

/// Go `url.PathEscape` as text: the escaped form is ASCII.
#[must_use]
pub fn path_escape_string(s: impl AsRef<[u8]>) -> String {
    String::from_utf8(path_escape(s.as_ref())).expect("an escaped path segment is ASCII")
}

/// Go `url.PathEscape`.
pub fn path_escape(s: &[u8]) -> Vec<u8> {
    escape(s, Encoding::PathSegment)
}
