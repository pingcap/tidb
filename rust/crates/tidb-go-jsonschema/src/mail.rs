//! Go `net/mail.ParseAddress` (Go 1.27), reduced to whether it succeeds.

use std::net::{IpAddr, Ipv6Addr};

/// Whether Go `mail.ParseAddress(address)` gives no error.
pub(crate) fn is_address(address: &str) -> bool {
    let mut parser = Parser(address);
    parser.address(true) == Some(1) && parser.skip_cfws().is_some() && parser.0.is_empty()
}

/// Go `addrParser`: the text left to read. Every method is the Go one of its
/// name; `None` is Go's error.
struct Parser<'a>(&'a str);

/// Go `decodeRFC2047Word`.
enum Word {
    /// Not an encoded word, or a malformed one.
    Plain,
    Encoded { is_empty: bool },
}

impl<'a> Parser<'a> {
    /// The number of addresses read.
    fn address(&mut self, handle_group: bool) -> Option<usize> {
        self.skip_space();
        if self.0.is_empty() {
            return None;
        }
        // addr-spec has a more restricted grammar than name-addr, so it is
        // tried first.
        if self.addr_spec().is_some() {
            self.skip_space();
            if self.0.starts_with('(') {
                self.display_name_comment()?;
            }
            return Some(1);
        }
        if !self.0.starts_with('<') {
            self.phrase()?;
        }
        self.skip_space();
        if handle_group && self.consume(':') {
            return self.group_list();
        }
        if !self.consume('<') {
            return None;
        }
        self.addr_spec()?;
        self.consume('>').then_some(1)
    }

    fn group_list(&mut self) -> Option<usize> {
        self.skip_space();
        if self.consume(';') {
            self.skip_cfws()?;
            return Some(0);
        }
        let mut count = 0;
        loop {
            self.skip_space();
            count += self.address(false)?;
            self.skip_cfws()?;
            if self.consume(';') {
                self.skip_cfws()?;
                return Some(count);
            }
            if !self.consume(',') {
                return None;
            }
        }
    }

    /// Leaves the text as it was on an error.
    fn addr_spec(&mut self) -> Option<()> {
        let mut parser = Parser(self.0);
        parser.skip_space();
        if parser.0.starts_with('"') {
            if parser.quoted_string()? == 0 {
                return None;
            }
        } else {
            parser.atom(false)?;
        }
        if !parser.consume('@') {
            return None;
        }
        parser.skip_space();
        if parser.0.starts_with('[') {
            parser.domain_literal()?;
        } else {
            parser.atom(false)?;
        }
        *self = parser;
        Some(())
    }

    fn phrase(&mut self) -> Option<()> {
        let mut words = 0;
        // Encoded words are joined to one until another word follows.
        let mut encoded = false;
        let mut failed = false;
        loop {
            if words > 0 {
                self.skip_cfws()?;
            }
            self.skip_space();
            if self.0.is_empty() {
                break;
            }
            let word = if self.0.starts_with('"') {
                self.quoted_string().map(|_| Word::Plain)
            } else {
                self.atom(true).and_then(decode_word)
            };
            match word {
                None => {
                    failed = true;
                    break;
                }
                Some(Word::Encoded { is_empty }) => encoded |= !is_empty,
                Some(Word::Plain) => {
                    words += 1 + usize::from(encoded);
                    encoded = false;
                }
            }
        }
        // An error after the first word only ends the phrase.
        (!failed || words > 0 || encoded).then_some(())
    }

    /// The number of characters between the quotes.
    fn quoted_string(&mut self) -> Option<usize> {
        let mut length = 0;
        let mut escaped = false;
        for (index, c) in self.0.char_indices().skip(1) {
            if !escaped && c == '"' {
                self.0 = &self.0[index + 1..];
                return Some(length);
            }
            if !escaped && c == '\\' {
                escaped = true;
                continue;
            }
            if !is_vchar(c) && !is_wsp(c) {
                return None;
            }
            escaped = false;
            length += 1;
        }
        None
    }

    /// Go `consumeAtom(true, permissive)`.
    fn atom(&mut self, permissive: bool) -> Option<&'a str> {
        let end = self.0.find(|c| !is_atext_or_dot(c)).unwrap_or(self.0.len());
        let (atom, rest) = self.0.split_at(end);
        if atom.is_empty() {
            return None;
        }
        self.0 = rest;
        let misplaced = atom.starts_with('.') || atom.contains("..") || atom.ends_with('.');
        (permissive || !misplaced).then_some(atom)
    }

    fn domain_literal(&mut self) -> Option<()> {
        let (text, rest) = self.0.strip_prefix('[')?.split_once(']')?;
        if text.contains(|c| c == '[' || c == '\\' || !is_vchar(c)) {
            return None;
        }
        self.0 = rest;
        let is_ip = match text.strip_prefix("IPv6:") {
            Some(text) => text.parse::<IpAddr>().is_ok(),
            // Go `IP.To4` sees through an IPv4-mapped address.
            None => match text.parse() {
                Ok(IpAddr::V4(_)) => true,
                Ok(IpAddr::V6(address)) => Ipv6Addr::to_ipv4_mapped(&address).is_some(),
                Err(_) => false,
            },
        };
        is_ip.then_some(())
    }

    fn display_name_comment(&mut self) -> Option<()> {
        self.consume('(');
        let comment = self.comment()?;
        for word in comment.split([' ', '\t']).filter(|word| !word.is_empty()) {
            decode_word(word)?;
        }
        Some(())
    }

    fn consume(&mut self, c: char) -> bool {
        let rest = self.0.strip_prefix(c);
        self.0 = rest.unwrap_or(self.0);
        rest.is_some()
    }

    fn skip_space(&mut self) {
        self.0 = self.0.trim_start_matches(is_wsp);
    }

    fn skip_cfws(&mut self) -> Option<()> {
        self.skip_space();
        while self.consume('(') {
            self.comment()?;
            self.skip_space();
        }
        Some(())
    }

    /// The comment's text; its `(` is already read.
    fn comment(&mut self) -> Option<String> {
        let mut depth = 1;
        let mut comment = String::new();
        let mut chars = self.0.char_indices().peekable();
        while let Some((index, mut c)) = chars.next() {
            match c {
                '\\' if chars.peek().is_some() => c = chars.next()?.1,
                '(' => depth += 1,
                ')' => depth -= 1,
                _ => {}
            }
            if depth == 0 {
                self.0 = &self.0[index + 1..];
                return Some(comment);
            }
            comment.push(c);
        }
        self.0 = "";
        None
    }
}

/// `None` is an encoded word in a charset Go has no reader for.
fn decode_word(word: &str) -> Option<Word> {
    Some(match encoded_word(word) {
        Some((charset, is_empty)) => {
            if !["utf-8", "iso-8859-1", "us-ascii"]
                .iter()
                .any(|known| charset.eq_ignore_ascii_case(known))
            {
                return None;
            }
            Word::Encoded { is_empty }
        }
        None => Word::Plain,
    })
}

/// Go `mime.WordDecoder.Decode` up to the charset: `=?charset?encoding?text?=`
/// gives the charset and whether the decoded text is empty.
fn encoded_word(word: &str) -> Option<(&str, bool)> {
    if word.len() < 8 || word.matches('?').count() != 4 {
        return None;
    }
    let word = word.strip_prefix("=?")?.strip_suffix("?=")?;
    let (charset, rest) = word.split_once('?')?;
    let (encoding, text) = rest.split_once('?')?;
    let is_valid = match encoding {
        "B" | "b" => is_base64(text),
        "Q" | "q" => is_quoted_printable(text.as_bytes()),
        _ => false,
    };
    (!charset.is_empty() && is_valid).then_some((charset, text.is_empty()))
}

/// Whether Go `base64.StdEncoding` decodes the text; the caller's words hold
/// no line breaks.
fn is_base64(text: &str) -> bool {
    let body = text.strip_suffix("==").or_else(|| text.strip_suffix('=')).unwrap_or(text);
    text.len() % 4 == 0
        && body.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/'))
}

/// Whether Go `qDecode` decodes the text.
fn is_quoted_printable(mut text: &[u8]) -> bool {
    loop {
        text = match text {
            [] => return true,
            [b'=', high, low, rest @ ..]
                if high.is_ascii_hexdigit() && low.is_ascii_hexdigit() =>
            {
                rest
            }
            [b'=', ..] => return false,
            [b' '..=b'~' | b'\n' | b'\r' | b'\t', rest @ ..] => rest,
            _ => return false,
        };
    }
}

/// Go `isAtext(r, true)`.
fn is_atext_or_dot(c: char) -> bool {
    is_vchar(c)
        && !matches!(c, '(' | ')' | '<' | '>' | '[' | ']' | ':' | ';' | '@' | '\\' | ',' | '"')
}

fn is_vchar(c: char) -> bool {
    ('!'..='~').contains(&c) || !c.is_ascii()
}

fn is_wsp(c: char) -> bool {
    c == ' ' || c == '\t'
}
