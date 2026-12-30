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

//! Reads a pattern as Go's `regexp/syntax/parse.go` does and writes it in the
//! syntax of the `regex` crate.
//!
//! The two agree on alternation, repetition and grouping, which are copied.
//! They differ in escapes (`\<` is a word boundary to the crate), in character
//! classes (the crate has nested classes and set operators) and in the flags
//! after `(?`, so those are read by Go's rules and refused with Go's messages.
//!
//! One form stays refused: a repetition right after a flag group (`a(?i)*`),
//! which Go applies to the expression before the flags.

use std::borrow::Cow;

use regex_syntax::is_meta_character;

/// Go `posixGroup`, without the colons.
const POSIX_GROUPS: [&str; 14] = [
    "alnum", "alpha", "ascii", "blank", "cntrl", "digit", "graph", "lower", "print", "punct",
    "space", "upper", "word", "xdigit",
];

pub(crate) fn normalize_pattern(pattern: &str) -> Result<Cow<'_, str>, String> {
    if !pattern.bytes().any(|byte| matches!(byte, b'\\' | b'[' | b'{' | b'?')) {
        return Ok(Cow::Borrowed(pattern));
    }
    let mut parser = Parser {
        rest: pattern,
        output: String::with_capacity(pattern.len()),
    };
    while let Some(ch) = parser.peek() {
        match ch {
            '\\' => parser.escape()?,
            '[' => parser.class()?,
            '(' if parser.rest.starts_with("(?") => parser.perl_flags()?,
            _ => {
                parser.next();
                // Go `parseRepeat`: a `{` that does not open a valid `{n}`,
                // `{n,}` or `{n,m}` is an ordinary character.
                if ch == '{' && !is_counted_repeat(parser.rest.chars().peekable()) {
                    parser.output.push('\\');
                }
                parser.output.push(ch);
            }
        }
    }
    Ok(Cow::Owned(parser.output))
}

struct Parser<'a> {
    rest: &'a str,
    output: String,
}

impl<'a> Parser<'a> {
    fn peek(&self) -> Option<char> {
        self.rest.chars().next()
    }

    fn next(&mut self) -> Option<char> {
        let ch = self.peek()?;
        self.rest = &self.rest[ch.len_utf8()..];
        Some(ch)
    }

    /// The part of `start` that has been read.
    fn read_since(&self, start: &'a str) -> &'a str {
        &start[..start.len() - self.rest.len()]
    }

    /// Copies the first `len` bytes of the rest.
    fn copy(&mut self, len: usize) {
        let (head, tail) = self.rest.split_at(len);
        self.output.push_str(head);
        self.rest = tail;
    }

    fn push_literal(&mut self, ch: char) {
        if is_meta_character(ch) {
            self.output.push('\\');
        }
        self.output.push(ch);
    }

    /// The backslash cases of Go `parse`.
    fn escape(&mut self) -> Result<(), String> {
        if let Some(quoted) = self.rest.strip_prefix("\\Q") {
            let (literal, rest) = quoted.split_once("\\E").unwrap_or((quoted, ""));
            literal.chars().for_each(|ch| self.push_literal(ch));
            self.rest = rest;
            return Ok(());
        }
        match self.rest.as_bytes().get(1) {
            Some(b'A' | b'b' | b'B' | b'z') => self.copy(2),
            _ if self.class_escape()? => {}
            _ => {
                let ch = self.escaped_char()?;
                self.push_literal(ch);
            }
        }
        Ok(())
    }

    /// Go `parseUnicodeClass` and `parsePerlClassEscape`: whether the rest
    /// began with one of their escapes, which is then copied.
    fn class_escape(&mut self) -> Result<bool, String> {
        let bytes = self.rest.as_bytes();
        if bytes.first() != Some(&b'\\') {
            return Ok(false);
        }
        let negated = match bytes.get(1) {
            Some(b'd' | b's' | b'w' | b'D' | b'S' | b'W') => {
                self.copy(2);
                return Ok(true);
            }
            Some(b'p') => false,
            Some(b'P') => true,
            _ => return Ok(false),
        };
        let Some(name) = self.rest[2..].strip_prefix('{') else {
            let name = self.rest[2..].chars().next().map_or(0, char::len_utf8);
            self.copy(2 + name);
            return Ok(true);
        };
        let Some((name, rest)) = name.split_once('}') else {
            return Err(invalid_range(self.rest));
        };
        // `\p{^Han}` is `\P{Han}`, which the crate does not read.
        let (name, inverted) = match name.strip_prefix('^') {
            Some(name) => (name, true),
            None => (name, false),
        };
        self.output.push_str(if negated != inverted { "\\P{" } else { "\\p{" });
        self.output.push_str(name);
        self.output.push('}');
        self.rest = rest;
        Ok(true)
    }

    /// Go `parseEscape`. A surrogate, which Go accepts and never matches, is
    /// refused.
    fn escaped_char(&mut self) -> Result<char, String> {
        let start = self.rest;
        self.next();
        let ch = self.next().ok_or_else(|| "trailing backslash".to_owned())?;
        let octal = |parser: &Self| parser.peek().and_then(|ch| ch.to_digit(8));
        let value = match ch {
            'a' => Some(7),
            'f' => Some(12),
            'n' => Some(10),
            'r' => Some(13),
            't' => Some(9),
            'v' => Some(11),
            // A single digit other than zero would be a backreference.
            '1'..='7' if octal(self).is_none() => None,
            '0'..='7' => {
                let mut value = ch as u32 - '0' as u32;
                for _ in 0..2 {
                    let Some(digit) = octal(self) else { break };
                    value = value * 8 + digit;
                    self.next();
                }
                Some(value)
            }
            'x' => self.hexadecimal(),
            _ if ch.is_ascii() && !ch.is_ascii_alphanumeric() => Some(ch as u32),
            _ => None,
        };
        value
            .and_then(char::from_u32)
            .ok_or_else(|| format!("invalid escape sequence: `{}`", self.read_since(start)))
    }

    fn hexadecimal(&mut self) -> Option<u32> {
        let digit = |parser: &mut Self| parser.next()?.to_digit(16);
        if self.peek() != Some('{') {
            let high = self.next()?.to_digit(16);
            let low = digit(self)?;
            return Some(high? * 16 + low);
        }
        self.next();
        let mut value = digit(self)?;
        while self.peek() != Some('}') {
            value = value * 16 + digit(self)?;
            if value > char::MAX as u32 {
                return None;
            }
        }
        self.next();
        Some(value)
    }

    /// Go `parseClass`.
    fn class(&mut self) -> Result<(), String> {
        let class = self.rest;
        self.copy(1);
        if self.peek() == Some('^') {
            self.copy(1);
        }
        let mut first = true;
        while first || self.peek() != Some(']') {
            first = false;
            if self.named_class()? || self.class_escape()? {
                continue;
            }
            let range = self.rest;
            let low = self.class_char(class)?;
            self.push_literal(low);
            // `[a-]` means `a` or `-`.
            if self.rest.starts_with('-') && !self.rest.starts_with("-]") && self.rest.len() > 1 {
                self.copy(1);
                let high = self.class_char(class)?;
                if high < low {
                    return Err(invalid_range(self.read_since(range)));
                }
                self.push_literal(high);
            }
        }
        self.copy(1);
        Ok(())
    }

    /// Go `parseClassChar`.
    fn class_char(&mut self, class: &str) -> Result<char, String> {
        if self.peek() == Some('\\') {
            return self.escaped_char();
        }
        self.next()
            .ok_or_else(|| format!("missing closing ]: `{class}`"))
    }

    /// Go `parseNamedClass`: `[:` without a later `:]` is ordinary text.
    fn named_class(&mut self) -> Result<bool, String> {
        let Some((name, _)) = self
            .rest
            .strip_prefix("[:")
            .and_then(|name| name.split_once(":]"))
        else {
            return Ok(false);
        };
        let len = name.len() + 4;
        if !POSIX_GROUPS.contains(&name.strip_prefix('^').unwrap_or(name)) {
            return Err(invalid_range(&self.rest[..len]));
        }
        self.copy(len);
        Ok(true)
    }

    /// Go `parsePerlFlags`. No caller reads a capture by its name, so a named
    /// group is written as a plain one.
    fn perl_flags(&mut self) -> Result<(), String> {
        let start = self.rest;
        let named = start.strip_prefix("(?P<").or_else(|| start.strip_prefix("(?<"));
        if let Some(named) = named.filter(|named| !named.is_empty()) {
            let (name, rest) = named
                .split_once('>')
                .ok_or_else(|| format!("invalid named capture: `{start}`"))?;
            self.rest = rest;
            if name.is_empty() || !name.bytes().all(|b| b == b'_' || b.is_ascii_alphanumeric()) {
                return Err(format!("invalid named capture: `{}`", self.read_since(start)));
            }
            self.output.push('(');
            return Ok(());
        }
        self.rest = &start[2..];
        // The flags to set and to clear. The crate refuses one that is given
        // twice, where Go lets the last one win.
        let (mut set, mut clear) = (String::new(), String::new());
        let mut negated = false;
        while let Some(ch) = self.next() {
            match ch {
                'i' | 'm' | 's' | 'U' => {
                    set.retain(|flag| flag != ch);
                    clear.retain(|flag| flag != ch);
                    if negated { &mut clear } else { &mut set }.push(ch);
                }
                '-' if !negated => negated = true,
                ':' | ')' if !negated || !clear.is_empty() => {
                    if ch == ':' || !(set.is_empty() && clear.is_empty()) {
                        self.output.push_str("(?");
                        self.output.push_str(&set);
                        if !clear.is_empty() {
                            self.output.push('-');
                            self.output.push_str(&clear);
                        }
                        self.output.push(ch);
                    }
                    return Ok(());
                }
                _ => break,
            }
        }
        Err(format!(
            "invalid or unsupported Perl syntax: `{}`",
            self.read_since(start)
        ))
    }
}

pub(crate) fn invalid_range(text: &str) -> String {
    format!("invalid character class range: `{text}`")
}

/// Whether the text after a `{` is `digits [, [digits]] }`, the only shape
/// Go reads as a counted repetition.
fn is_counted_repeat(mut rest: std::iter::Peekable<std::str::Chars<'_>>) -> bool {
    let take_digits = |rest: &mut std::iter::Peekable<std::str::Chars<'_>>| {
        let leading_zero = rest.peek() == Some(&'0');
        let mut digits = 0;
        while rest.peek().is_some_and(char::is_ascii_digit) {
            rest.next();
            digits += 1;
        }
        (!leading_zero || digits == 1).then_some(digits)
    };
    if !take_digits(&mut rest).is_some_and(|digits| digits != 0) {
        return false;
    }
    if rest.peek() == Some(&',') {
        rest.next();
        if take_digits(&mut rest).is_none() {
            return false;
        }
    }
    rest.next() == Some('}')
}

#[cfg(test)]
mod tests {
    /// The expected values are what Go's `regexp` answers.
    #[test]
    fn escapes_classes_and_flags_are_read_as_go_reads_them() {
        let matches = |text, pattern| crate::is_match_with_flags(text, pattern, false, false, false);
        for (text, pattern, expected) in [
            ("a", r"\<a", false),
            ("<a", r"\<a", true),
            ("a", r"a\>", false),
            ("a", "[[:alpha]]", false),
            (":]", "[[:alpha]]", true),
            ("foo-x@a.com", r"^[\w-.]+@", true),
            ("a-b", r"^[\d\w-x]+$", true),
            ("&", "[a&&b]", true),
            ("~", "[a~~b]", true),
            ("[x]", "[[a]x]", true),
            ("x", "[[a]x]", false),
            ("a", "[[:^alpha:]]", false),
            ("H", r"\p{^Greek}", true),
            ("A", r"\101", true),
            ("a", "(?)a", true),
            ("A", "(?ii)a", true),
            ("A", "(?i-i)a", false),
            ("a", "(?P<1>a)", true),
        ] {
            assert_eq!(matches(text, pattern), Ok(expected), "{text:?} {pattern:?}");
        }
        for (pattern, error) in [
            (r"[a-\d]", r"invalid escape sequence: `\d`"),
            (r"\8", r"invalid escape sequence: `\8`"),
            (r"\x{}", r"invalid escape sequence: `\x{}`"),
            ("[[:foo:]]", "invalid character class range: `[:foo:]`"),
            ("[[:ALPHA:]]", "invalid character class range: `[:ALPHA:]`"),
            ("[b-a]", "invalid character class range: `b-a`"),
            ("x[a", "missing closing ]: `[a`"),
            ("(?P<n.x>a)", "invalid named capture: `(?P<n.x>`"),
            ("(?i-)a", "invalid or unsupported Perl syntax: `(?i-)`"),
            ("(?=a)", "invalid or unsupported Perl syntax: `(?=`"),
        ] {
            assert_eq!(matches("a", pattern), Err(error.to_owned()), "{pattern:?}");
        }
    }
}
