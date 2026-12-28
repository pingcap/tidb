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
// See the License for the specific language governing permissions and
// limitations under the License.

//! A faithful Rust port of the TiDB SQL scanner.
//!
//! This mirrors `pkg/parser/lexer.go` and `pkg/parser/misc.go` from the Go tree:
//! the same character classes, the same operator greediness, the same numeric
//! literal classification (INT / FLOAT / DECIMAL / HEX / BIT with identifier
//! fall-backs), and the same keyword-recognition rule (`isTokenIdentifier`),
//! including the builtin-function-before-`(` and the `.`-adjacency cases.
//!
//! Correctness is proved by the `difftest` crate, which compares this lexer's
//! token stream against the production Go scanner over a corpus.
//!
//! Phase 0 of the rewrite is safe Rust end-to-end (`unsafe` is forbidden in the
//! workspace) and depends on no external crates.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

mod keyword_catalog;
mod keyword_ids;
// The source lists `keyword_ids` is generated from; only the tests read them.
#[cfg(test)]
mod keywords;
mod reader;
mod reserved;
mod token;

/// Canonicalizes a recognized charset name from the generated TiDB charset table.
use tidb_parser_util::append_unescaped_char;
pub use keyword_catalog::{Keyword, KEYWORDS};

/// Canonicalizes the legacy charset-introducer subset accepted by Go's
/// `charset.GetDefaultCollationLegacy`. The scanner intentionally recognizes
/// every name in TiDB's charset table so the parser can report the same
/// unsupported-introducer error boundary; only these five canonical names
/// (plus the `utf8mb3` alias normalized by [`tidb_charset::known_charset_name`]) may carry an
/// underscore introducer through the expression grammar.
pub fn canonical_legacy_charset(name: &str) -> Option<&'static str> {
    let canonical = tidb_charset::known_charset_name(name)?;
    match canonical {
        "utf8" | "utf8mb4" | "ascii" | "latin1" | "binary" => Some(canonical),
        _ => None,
    }
}
pub use keyword_ids::kw;
pub use reserved::is_reserved;
pub use token::{BorrowedToken, Token, TokenKind};

/// The converted value returned by [`Lexer::next_literal`], preserving the
/// dynamic value classes exposed by Go's `Scanner.LexLiteral`.
#[derive(Debug, Clone, PartialEq)]
pub enum LiteralValue {
    /// A non-negative integer fitting in `i64`.
    Int(i64),
    /// A non-negative integer requiring the full `u64` range.
    UInt(u64),
    /// An IEEE-754 floating-point literal.
    Float(f64),
    /// A fixed-point decimal spelling, normalized with a leading zero.
    Decimal(String),
    /// A Go string value represented as bytes so non-UTF-8 payloads remain
    /// representable at the scanner boundary.
    String(Vec<u8>),
    /// A hexadecimal or bit literal decoded to its byte representation.
    Bytes(Vec<u8>),
}

use reader::Reader;
use std::borrow::Cow;
use tidb_charset::Encoding;
use tidb_hack::raw_bytes;

/// SQL mode flags that change tokenization. Mirrors the subset of
/// `mysql.SQLMode` the scanner consults. The all-`false` default matches
/// TiDB's default SQL mode (escapes on, no ANSI quotes).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SqlMode {
    /// `REAL_AS_FLOAT`: REAL is parsed as FLOAT instead of DOUBLE.
    pub real_as_float: bool,
    /// `NO_BACKSLASH_ESCAPES`: backslash is an ordinary character in strings.
    pub no_backslash_escapes: bool,
    /// `ANSI_QUOTES`: double-quoted values are identifiers, not strings.
    pub ansi_quotes: bool,
    /// `HIGH_NOT_PRECEDENCE`: keyword `NOT` binds like unary `!`.
    pub high_not_precedence: bool,
    /// `IGNORE_SPACE`: spaces before `(` do not stop builtin recognition.
    pub ignore_space: bool,
    /// `PIPES_AS_CONCAT`: `||` is string concatenation rather than `OR`.
    ///
    /// Go's scanner (`pkg/parser/lexer.go:248`) rewrites the `pipes` token
    /// to `pipesAsOr` when this is UNSET, so the flag reaches the grammar as
    /// a token identity; this lexer has one `||` operator token and the
    /// parser reads the flag directly instead.
    pub pipes_as_concat: bool,
    /// Go `SQLMode.HasStrictMode` (`STRICT_TRANS_TABLES` or
    /// `STRICT_ALL_TABLES`): `Scanner.convert2Connection` refuses a string
    /// literal the client encoding cannot decode, instead of warning, when
    /// the client and connection encodings are the same.
    pub strict_mode: bool,
}

/// The scanner. Construct with [`Lexer::new`], then pull tokens with
/// [`Lexer::next_token`] until [`TokenKind::Eof`].
#[derive(Debug)]
pub struct Lexer<'a> {
    r: Reader<'a>,
    sql_mode: SqlMode,
    /// Preserve every optimizer-hint comment while normalizing SQL, matching
    /// `Scanner.setKeepHint` in the Go parser.
    keep_hint: bool,
    /// Whether window-function keywords (OVER, ROWS, ...) are recognized.
    support_window_func: bool,
    /// True when a `.` immediately follows the identifier just scanned; used to
    /// keep qualified names (`t.count`) from being read as keywords.
    identifier_dot: bool,
    /// Go's digester calls `scan`, not `Lex`, which alone notes a name before
    /// a dot: `db.1t` reads as `db`, a number and `t`.
    scan_only: bool,
    /// True inside a `/*! ... */` executable comment, so the closing `*/` is
    /// consumed rather than lexed as two operators.
    in_bang_comment: bool,
    /// Uppercased keyword text of the three most recently returned tokens
    /// (`[0]` = most recent), `None` where a token was not a keyword. Mirrors
    /// the scanner's `lastKeyword`/`lastKeyword2`/`lastKeyword3`, which gate
    /// optimizer-hint recognition.
    kw_hist: [KeywordId; 3],
    warnings: Vec<String>,
    /// Go `Scanner.client`: the encoding the SQL bytes are in, whose
    /// multibyte characters `reader.skipRune` steps over inside quoted
    /// strings and identifiers.
    client: Encoding,
}

/// Go `reader.skipRune(enc)`: the length in `rest` of one multibyte
/// character of the client encoding at its start, or 0 when there is none
/// (`rest` starts with ASCII, or `enc.MbLen` refuses). The scanner steps over
/// such a character inside quoted strings and identifiers, so a GBK/GB18030
/// trail byte in the ASCII range (`0x5C` backslash, `0x60` backtick) is not
/// read as an escape or a delimiter.
///
/// The client's bytes are [`raw_bytes`] escapes in `rest`, so the width is
/// measured over the raw bytes they stand for and the result spans the
/// characters that carry them; a character holding several raw bytes ends
/// where its last one does.
pub fn skip_rune_len(enc: Encoding, rest: &str) -> usize {
    if rest.as_bytes().first().is_none_or(|byte| *byte <= 0x7F) {
        return 0;
    }
    let mut raw = [0u8; 4];
    let mut ends = [0usize; 4];
    let mut get_raw_length = 0;
    'chars: for (index, character) in rest.char_indices() {
        let mut buffer = [0u8; 4];
        for byte in raw_bytes::str_to_bytes(character.encode_utf8(&mut buffer)).iter() {
            if get_raw_length == raw.len() {
                break 'chars;
            }
            raw[get_raw_length] = *byte;
            ends[get_raw_length] = index + character.len_utf8();
            get_raw_length += 1;
        }
    }
    // A tail shorter than four bytes stays padded with NUL, which no encoding
    // takes as a trail byte: the width is Go's wherever Go's `MbLen` returns,
    // and 0 where it panics (GB18030 reads `bs[2]` and `bs[3]` unchecked, at
    // an unterminated `'\x81\x30`).
    match enc.mb_len(&raw) {
        0 => 0,
        width => ends[width - 1],
    }
}

/// Keywords after which a `/*+ ... */` hint comment is recognized
/// (`hintedTokens` in pkg/parser/misc.go).
fn is_hinted_keyword(keyword: KeywordId) -> bool {
    matches!(keyword, kw::CREATE | kw::DELETE | kw::INSERT | kw::PARTITION | kw::REPLACE | kw::SELECT | kw::UPDATE)
}

impl<'a> Lexer<'a> {
    /// Creates a scanner over `sql` with the default SQL mode and window
    /// functions enabled (matching `parser.New()` defaults).
    pub fn new(sql: &'a str) -> Self {
        Lexer {
            r: Reader::new(sql),
            sql_mode: SqlMode::default(),
            keep_hint: false,
            support_window_func: true,
            identifier_dot: false,
            scan_only: false,
            in_bang_comment: false,
            kw_hist: [KeywordId::NONE; 3],
            warnings: Vec::new(),
            client: tidb_charset::find_encoding(tidb_mysql::DefaultCharset),
        }
    }

    /// Go `parser.CharsetClient`: the encoding the SQL bytes are in. The
    /// text carries the client's bytes as [`raw_bytes`] escapes; for a
    /// multibyte client every byte at or above `0x80` must be an escape (see
    /// [`raw_bytes::bytes_to_escaped_str`]), so each source byte is one
    /// character for `skipRune`.
    pub fn with_client(mut self, client: Encoding) -> Self {
        self.client = client;
        self
    }

    /// Overrides the SQL mode.
    pub fn with_sql_mode(mut self, mode: SqlMode) -> Self {
        self.sql_mode = mode;
        self
    }

    /// Reads the text of an optimizer hint after its `/*+`, as Go's
    /// `hintScanner` does: raw tokens, and a `*/` that ends the comment.
    pub fn with_hint_mode(mut self) -> Self {
        self.scan_only = true;
        self.in_bang_comment = true;
        self
    }

    /// Preserves `/*+ ... */` comments regardless of their statement position.
    pub fn with_keep_hint(mut self) -> Self {
        self.keep_hint = true;
        self
    }

    /// Reads tokens as Go's `Scanner.scan` does for the digester.
    pub fn with_scan_only(mut self) -> Self {
        self.scan_only = true;
        self
    }

    /// Enables or disables window-function keyword recognition.
    pub fn set_support_window_func(&mut self, v: bool) {
        self.support_window_func = v;
    }

    /// Collects the entire token stream (including the terminal `Eof`).
    pub fn tokenize(self) -> Vec<Token> {
        self.tokenize_with_warnings().0
    }

    /// Collects tokens and recoverable scanner warnings.
    pub fn tokenize_with_warnings(mut self) -> (Vec<Token>, Vec<String>) {
        let mut out = Vec::new();
        loop {
            self.stop_after_invalid(out.last().map(|token: &Token| token.kind));
            let t = self.next_token();
            let is_eof = t.kind == TokenKind::Eof;
            out.push(t);
            if is_eof {
                break;
            }
        }
        (out, self.warnings)
    }

    /// Collects the entire borrowed token stream (including the terminal `Eof`).
    pub fn tokenize_borrowed(self) -> Vec<BorrowedToken<'a>> {
        self.tokenize_borrowed_with_warnings().0
    }

    /// Collects borrowed tokens and recoverable scanner warnings without
    /// allocating for unchanged source spans.
    pub fn tokenize_borrowed_with_warnings(self) -> (Vec<BorrowedToken<'a>>, Vec<String>) {
        self.tokenize_borrowed_into(Vec::new())
    }

    /// [`Lexer::tokenize_borrowed_with_warnings`] into `out`, which is cleared
    /// first: a caller that keeps one buffer reuses its allocation.
    pub fn tokenize_borrowed_into(
        mut self,
        mut out: Vec<BorrowedToken<'a>>,
    ) -> (Vec<BorrowedToken<'a>>, Vec<String>) {
        out.clear();
        out.reserve((self.r.src().len() / 4 + 2).min(4096));
        loop {
            self.stop_after_invalid(out.last().map(|token: &BorrowedToken<'a>| token.kind));
            let t = self.next_token_borrowed();
            let is_eof = t.kind == TokenKind::Eof;
            out.push(t);
            if is_eof {
                break;
            }
        }
        (out, self.warnings)
    }

    /// No grammar rule takes an invalid token, so Go's parser, which asks for
    /// one token at a time, never scans past one; the token may be empty
    /// (`.1e`), and scanning on would return it forever.
    fn stop_after_invalid(&mut self, last: Option<TokenKind>) {
        if last == Some(TokenKind::Invalid) {
            self.r.set_offset(self.r.src().len());
        }
    }

    /// Returns the next token, applying keyword recognition and the scanner's
    /// two-word keyword merges (`AS OF`, `MEMBER OF`).
    pub fn next_token(&mut self) -> Token {
        let token = self.next_token_borrowed();
        Token {
            kind: token.kind,
            offset: token.offset,
            end_offset: token.end_offset,
            text: token.text.into_owned(),
        }
    }

    /// Scans the next token without allocating for unchanged source text.
    pub fn next_token_borrowed(&mut self) -> BorrowedToken<'a> {
        let (mut kind, mut start, mut end, mut text, mut keyword) = self.scan_token();
        // Go `toHex`, which `Scanner.Lex` runs and `Scanner.scan` does not.
        if kind == TokenKind::HexLit && !self.scan_only && malformed_hex(&text).is_some() {
            kind = TokenKind::Invalid;
        }

        // `AS`/`MEMBER` followed by `OF` merges into a single keyword token
        // whose offset is the `OF` position (matching Scanner.Lex).
        let merges = !self.scan_only && (keyword == kw::AS || keyword == kw::MEMBER);
        if kind == TokenKind::Keyword && merges {
            let saved = (self.r.offset(), self.identifier_dot, self.in_bang_comment);
            let (k2, s2, e2, t2, keyword2) = self.scan_token();
            if k2 == TokenKind::Keyword && keyword2 == kw::OF {
                keyword = if keyword == kw::AS { kw::AS_OF } else { kw::MEMBER_OF };
                text = Cow::Owned(format!("{text} {t2}"));
                start = s2;
                end = e2;
            } else {
                self.r.set_offset(saved.0);
                self.identifier_dot = saved.1;
                self.in_bang_comment = saved.2;
            }
        }

        // Shift the keyword history (mirrors Scanner.Lex's lastKeyword shift);
        // a non-keyword token records `NONE`.
        self.kw_hist = [keyword, self.kw_hist[0], self.kw_hist[1]];

        BorrowedToken {
            kind,
            offset: start,
            end_offset: end,
            text,
            keyword,
        }
    }

    /// Scans and converts one literal using Go `Scanner.LexLiteral` semantics.
    ///
    /// Unlike [`next_token`](Self::next_token), this returns the token's
    /// dynamic value: numeric literals become numbers/decimal spellings,
    /// quoted strings are unescaped, hex and bit literals become bytes, and
    /// all other tokens return their literal text as a byte string.
    pub fn next_literal(&mut self) -> LiteralValue {
        let token = self.next_token();
        let raw = &self.r.src().as_bytes()[token.offset..token.end_offset];
        match token.kind {
            TokenKind::IntLit => {
                let value = token
                    .text
                    .parse::<u64>()
                    .expect("IntLit is validated while scanning");
                i64::try_from(value).map_or(LiteralValue::UInt(value), LiteralValue::Int)
            }
            TokenKind::FloatLit => token
                .text
                .parse::<f64>()
                .map_or_else(|_| LiteralValue::String(Vec::new()), LiteralValue::Float),
            TokenKind::DecLit => LiteralValue::Decimal(if token.text.starts_with('.') {
                format!("0{}", token.text)
            } else {
                token.text
            }),
            TokenKind::HexLit => LiteralValue::Bytes(decode_hex_literal(raw)),
            TokenKind::BitLit => LiteralValue::Bytes(decode_bit_literal(raw)),
            TokenKind::Str => LiteralValue::String(decode_quoted_string(
                &self.r.src()[token.offset..token.end_offset],
                self.sql_mode.no_backslash_escapes,
                self.client,
            )),
            TokenKind::Keyword if raw == b"\\N" => LiteralValue::String(raw.to_vec()),
            TokenKind::Invalid => LiteralValue::String(Vec::new()),
            TokenKind::CharsetIntroducer => LiteralValue::String(token.text.into_bytes()),
            _ => LiteralValue::String(token.text.into_bytes()),
        }
    }

    /// Scans one token with keyword recognition, ANSI-quote handling, and the
    /// unquoting of quoted identifiers, but without the two-word merges or the
    /// keyword-history shift (those live in `next_token`).
    fn scan_token(&mut self) -> (TokenKind, usize, usize, Cow<'a, str>, KeywordId) {
        let (kind, start, end) = self.scan();
        let mut keyword = KeywordId::NONE;
        let raw = &self.r.src()[start..end];

        let mut kind = kind;
        // A charset introducer (`_utf8mb4'x'`) becomes a `CharsetIntroducer`
        // token whose literal is the canonical charset name — a GENUINELY
        // DIFFERENT token class from a plain keyword in real TiDB's own
        // scanner (`underscoreCS`, confirmed via `pkg/parser/lexer.go`'s
        // `handleIdent`: this check is unconditional, NOT gated on a
        // following quote — `_latin1` alone, with nothing after it, is
        // STILL `underscoreCS`, a genuine `ParseError` at the GRAMMAR
        // level once the parser finds no string literal following, not a
        // silent identifier fallback). This precedes keyword lookup.
        let mut introducer: Option<&'static str> = None;
        if kind == TokenKind::Ident && !raw.starts_with('`') {
            if raw == "\\N" {
                // `\N` — a standalone shorthand for the `NULL` literal
                // (see `scan`'s own doc for why this arrives here as an
                // `Ident`-shaped 2-byte span) — promotes to a plain
                // `Keyword` token with canonical text `"NULL"`, reusing
                // the SAME `TokenKind::Keyword` dispatch (`parse_prefix`'s
                // `"NULL" => Ok(Expr::Null)` arm) real TiDB's own
                // `NULL` keyword already goes through — no new parser
                // code needed at all.
                kind = TokenKind::Keyword;
                keyword = kw::NULL;
                introducer = Some("NULL");
            } else if let Some(rest) = raw.strip_prefix('_') {
                if let Some(canon) = tidb_charset::known_charset_name(rest) {
                    kind = TokenKind::CharsetIntroducer;
                    introducer = Some(canon);
                }
            } else if (raw == "N" || raw == "n") && self.r.peek() == b'\'' {
                // `N'x'`/`n'x'` — the National Character Set shorthand,
                // equivalent to `_utf8'x'` (confirmed via
                // `pkg/parser/lexer.go`'s own `startWithNn`: `tok =
                // underscoreCS; lit = "utf8"` — NOT `"utf8mb4"`, a real,
                // easy-to-miss distinction confirmed via `godump restore`).
                kind = TokenKind::CharsetIntroducer;
                introducer = Some("utf8");
            }
            // Otherwise a bare identifier may still be a keyword.
            if introducer.is_none() {
                if let Some(found) = self.try_keyword(raw, start) {
                    (kind, keyword) = found;
                }
            }
        }

        // ANSI_QUOTES: a double-quoted string is a (quoted) identifier instead.
        if self.sql_mode.ansi_quotes && kind == TokenKind::Str && self.r.byte_at(start) == b'"' {
            kind = TokenKind::Ident;
        }

        if matches!(kind, TokenKind::Ident | TokenKind::Keyword | TokenKind::BuiltinFunc) {
            self.identifier_dot = !self.scan_only && self.r.peek() == b'.';
        }

        // The token's semantic text. Charset introducers use the canonical
        // name; quoted identifiers are unquoted so their label matches the Go
        // scanner's `Lit` (delimiters stripped, doubled delimiters collapsed).
        let text = match introducer {
            Some(canon) => Cow::Borrowed(canon),
            None => match kind {
                TokenKind::Ident if raw.starts_with('`') => unquote_backticks(raw, self.client),
                // ANSI_QUOTES flipped a double-quoted string into an
                // identifier: Go flips only `tok` and keeps `v.Lit` as the
                // scanString-DECODED buffer (`lexer.go:244-248`), so the
                // text resolves backslash escapes AND doubled quotes — not
                // just the raw-span doubled-delimiter collapse
                // (divergence item 9).
                TokenKind::Ident if raw.starts_with('"') => Cow::Owned(
                    String::from_utf8_lossy(&decode_quoted_string(
                        raw,
                        self.sql_mode.no_backslash_escapes,
                        self.client,
                    ))
                    .into_owned(),
                ),
                _ => Cow::Borrowed(raw),
            },
        };

        (kind, start, end, text, keyword)
    }

    /// Decides whether the bare identifier `text` (starting at `start`) is a
    /// keyword, mirroring `Scanner.isTokenIdentifier`.
    fn try_keyword(&mut self, text: &str, start: usize) -> Option<(TokenKind, KeywordId)> {
        // Followed immediately by '.': part of a qualified name.
        if self.r.peek() == b'.' {
            return None;
        }
        // Preceded (skipping spaces) by '.': part of a qualified name.
        let src = self.r.src().as_bytes();
        let mut idx = start as isize - 1;
        while idx >= 0 {
            let c = src[idx as usize];
            if c == b' ' {
                idx -= 1;
                continue;
            }
            if c == b'.' {
                return None;
            }
            break;
        }

        let found = keyword_lookup(text);
        let classes = found.entry().classes;
        if classes == 0 {
            return None;
        }

        // Builtin function keywords normally require an adjacent `(`. Under
        // IGNORE_SPACE, Go scans past whitespace for this one decision without
        // consuming it from the input stream.
        let check_bt_func = if self.sql_mode.ignore_space {
            let mut offset = self.r.offset();
            while is_space(self.r.byte_at(offset)) {
                offset += 1;
            }
            self.r.byte_at(offset) == b'('
        } else {
            self.r.peek() == b'('
        };
        if check_bt_func && classes & KEYWORD_BUILTIN != 0 {
            return Some((TokenKind::BuiltinFunc, found));
        }
        let keyword = classes & KEYWORD_GENERAL != 0
            || (self.support_window_func && classes & KEYWORD_WINDOW != 0);
        keyword.then_some((TokenKind::Keyword, found))
    }

    /// Scans one raw token, returning its kind and `[start, end)` byte span.
    /// Keyword recognition is applied later, in `next_token`.
    fn scan(&mut self) -> (TokenKind, usize, usize) {
        self.skip_whitespace();
        let start = self.r.offset();
        if self.r.eof() {
            return (TokenKind::Eof, start, start);
        }

        let ch0 = self.r.peek();

        // High bytes (>= 0x80) begin identifiers.
        if is_ident_extend(ch0) {
            return self.scan_identifier(start);
        }

        match ch0 {
            b'0'..=b'9' => self.scan_number(start),
            b'.' => self.scan_dot(start),
            b'\'' | b'"' => self.scan_string(start),
            b'`' => self.scan_quoted_ident(start),
            b'@' => self.scan_at(start),
            b'x' | b'X' => self.scan_x(start),
            b'b' | b'B' => self.scan_b(start),
            b'n' | b'N' => self.scan_n(start),
            // `\N` — the exact two-byte sequence, CASE-SENSITIVE (`\n`
            // lowercase is a genuine `ParseError`, confirmed via `godump
            // restore`) — is a standalone shorthand for the `NULL`
            // literal, registered as its own multi-char string token in
            // real TiDB's own scanner (`pkg/parser/misc.go`:
            // `initTokenString("\\N", null)`, producing the SAME `null`
            // token the `NULL` keyword itself lexes to) — surfaced here
            // as an `Ident`-shaped span for `scan_token` to promote to a
            // `Keyword` with canonical text `"NULL"`, matching how the
            // `_charset`/`N'...'` introducer cases already work.
            b'\\' if self.r.byte_at(start + 1) == b'N' => {
                self.r.inc_n(2);
                (TokenKind::Ident, start, self.r.offset())
            }
            b'_' | b'$' => self.scan_identifier(start),
            c if is_letter(c) => self.scan_identifier(start),
            b'#' => self.scan_line_comment(start),
            b'-' => self.scan_dash(start),
            b'/' => self.scan_slash(start),
            b'*' => self.scan_star(start),
            _ => self.scan_operator(start),
        }
    }

    fn skip_whitespace(&mut self) {
        self.r.inc_as_long_as(is_space);
    }

    fn scan_identifier(&mut self, start: usize) -> (TokenKind, usize, usize) {
        self.r.inc_as_long_as(is_ident_char);
        (TokenKind::Ident, start, self.r.offset())
    }

    fn scan_quoted_ident(&mut self, start: usize) -> (TokenKind, usize, usize) {
        self.r.inc(); // opening backtick
        if ascii_delimiters_are_single_bytes(self.client) {
            let bytes = self.r.src().as_bytes();
            while let Some(quote) = memchr::memchr(b'`', &bytes[self.r.offset()..]) {
                let end = self.r.offset() + quote + 1;
                self.r.set_offset(end);
                if self.r.peek() != b'`' {
                    return (TokenKind::Ident, start, end);
                }
                self.r.inc(); // doubled delimiter
            }
            self.r.set_offset(bytes.len());
            return (TokenKind::Invalid, start, self.r.offset());
        }
        loop {
            if self.r.eof() {
                return (TokenKind::Invalid, start, self.r.offset());
            }
            if self.skip_rune() {
                continue;
            }
            let ch = self.r.read_byte();
            if ch == b'`' {
                if self.r.peek() != b'`' {
                    // Quoted identifiers are never reinterpreted as keywords.
                    return (TokenKind::Ident, start, self.r.offset());
                }
                self.r.inc(); // doubled `` -> literal backtick
            }
        }
    }

    fn scan_string(&mut self, start: usize) -> (TokenKind, usize, usize) {
        let ending = self.r.read_byte();
        if ascii_delimiters_are_single_bytes(self.client) {
            let bytes = self.r.src().as_bytes();
            while let Some(special) = find_string_special(
                &bytes[self.r.offset()..],
                ending,
                self.sql_mode.no_backslash_escapes,
            ) {
                let offset = self.r.offset() + special;
                self.r.set_offset(offset + 1);
                if bytes[offset] == ending && self.r.peek() != ending {
                    return (TokenKind::Str, start, self.r.offset());
                }
                self.r.inc(); // doubled delimiter or the byte after a backslash
            }
            self.r.set_offset(bytes.len());
            return (TokenKind::Invalid, start, self.r.offset());
        }
        loop {
            if self.r.eof() {
                return (TokenKind::Invalid, start, self.r.offset());
            }
            if self.skip_rune() {
                continue;
            }
            let ch0 = self.r.read_byte();
            if ch0 == ending {
                if self.r.peek() != ending {
                    return (TokenKind::Str, start, self.r.offset());
                }
                self.r.inc(); // doubled quote -> literal quote
            } else if ch0 == b'\\' && !self.sql_mode.no_backslash_escapes {
                if self.r.eof() {
                    return (TokenKind::Invalid, start, self.r.offset());
                }
                self.r.inc(); // consume the escaped char
            }
        }
    }

    /// Go `reader.skipRune(s.client)` at the reader's position.
    fn skip_rune(&mut self) -> bool {
        // Past a raw byte `skipRune` refused, its carrier character's later
        // bytes are read one by one like Go's `readByte` of that one byte.
        let Some(rest) = self.r.src().get(self.r.offset()..) else {
            return false;
        };
        let width = skip_rune_len(self.client, rest);
        self.r.inc_n(width);
        width > 0
    }

    /// `@user`, `@@global.x`, `@@session.x`, `@@x`.
    fn scan_at(&mut self, start: usize) -> (TokenKind, usize, usize) {
        self.r.inc(); // '@'
        if self.r.peek() == b'@' {
            self.r.inc();
            // Optional global./session./local. prefix — Go's `startWithAt`
            // (lexer.go:671) matches exactly these three. `@@instance.` is
            // deliberately NOT a scanner prefix there: `.` is a user-var
            // char, so the identifier run folds it into the same single
            // token, and the grammar splits `@@instance.` from the literal
            // instead (parser.y SystemVariable/VariableAssignment actions).
            // A quoted body after `@@instance.` therefore lexes as separate
            // tokens in Go — mirror that here.
            for pfx in ["global.", "session.", "local."] {
                if self.r.starts_with_ci(pfx) {
                    self.r.inc_n(pfx.len());
                    break;
                }
            }
            let body = self.scan_var_body();
            if body == Some(false) && self.r.eof() {
                // Go's token is the byte that follows, and `peek` answers 0,
                // the parser's end of input, at the end of the text.
                return (TokenKind::Eof, start, self.r.offset());
            }
            if body.is_none() || !body.unwrap_or(false) {
                // `@@` and `@@global.` without a name fit no statement; a
                // malformed quoted body is Go's `invalid`.
                return (TokenKind::Invalid, start, self.r.offset());
            }
            return (TokenKind::UserVar, start, self.r.offset());
        }
        if self.scan_var_body().is_none() {
            return (TokenKind::Invalid, start, self.r.offset());
        }
        (TokenKind::UserVar, start, self.r.offset())
    }

    /// The name part of a user/system variable: a quoted string, a backtick
    /// identifier, or a run of user-variable characters.
    /// Returns `Some(has_body)` for a valid body, and `None` for an
    /// unterminated quoted identifier/string.  A punctuation/EOF body is
    /// represented as `Some(false)`: single-`@` variables accept it (the Go
    /// scanner returns the `@` token and leaves the punctuation), whereas
    /// system variables reject a missing name.
    fn scan_var_body(&mut self) -> Option<bool> {
        match self.r.peek() {
            b'\'' | b'"' => {
                let (kind, _, _) = self.scan_string(self.r.offset());
                (kind == TokenKind::Str).then_some(true)
            }
            b'`' => {
                let (kind, _, _) = self.scan_quoted_ident(self.r.offset());
                (kind == TokenKind::Ident).then_some(true)
            }
            c if is_user_var_char(c) => {
                self.r.inc_as_long_as(is_user_var_char);
                Some(true)
            }
            _ => Some(false),
        }
    }

    /// Go `startWithXx`: `x'..'` hex string literal, otherwise an identifier
    /// starting with x/X.
    fn scan_x(&mut self, start: usize) -> (TokenKind, usize, usize) {
        self.scan_prefixed_literal(start, is_hex_digit, TokenKind::HexLit)
    }

    /// Go `startWithBb`: `b'..'` bit string literal, otherwise an identifier
    /// starting with b/B.
    fn scan_b(&mut self, start: usize) -> (TokenKind, usize, usize) {
        self.scan_prefixed_literal(start, |c| c == b'0' || c == b'1', TokenKind::BitLit)
    }

    fn scan_prefixed_literal(
        &mut self,
        start: usize,
        is_digit: impl Fn(u8) -> bool,
        literal: TokenKind,
    ) -> (TokenKind, usize, usize) {
        self.r.inc(); // the prefix
        if self.r.peek() == b'\'' {
            self.r.inc();
            self.r.inc_as_long_as(is_digit);
            if self.r.peek() == b'\'' {
                self.r.inc();
                return (literal, start, self.r.offset());
            }
            return (TokenKind::Invalid, start, self.r.offset());
        }
        self.r.set_offset(start);
        self.scan_identifier(start)
    }

    /// Scans the `N`/`n` identifier span. The `N'..'` national charset
    /// introducer's OWN kind conversion (`TokenKind::Ident` ->
    /// `TokenKind::CharsetIntroducer`) happens later, in `scan_token`
    /// (alongside the `_charset` introducer check it shares its "is the
    /// next byte a quote" logic with) — this just scans the identifier
    /// span itself, same as any other identifier.
    fn scan_n(&mut self, start: usize) -> (TokenKind, usize, usize) {
        self.scan_identifier(start)
    }

    fn scan_number(&mut self, start: usize) -> (TokenKind, usize, usize) {
        if self.identifier_dot {
            return self.scan_identifier(start);
        }
        let ch0 = self.r.read_byte(); // first digit
                                      // Mirrors Go's `tok` variable in `startWithNumber`: the hex/bit arms
                                      // only SET the kind; control always reaches the shared tail below.
        let mut kind = TokenKind::IntLit;
        if ch0 == b'0' {
            match self.r.peek() {
                b'0'..=b'7' => {
                    self.r.inc();
                    self.r.inc_as_long_as(|c| (b'0'..=b'7').contains(&c));
                }
                // `0x`/`0X` are BOTH hex-literal prefixes — `pkg/parser/
                // lexer.go`'s `startWithNumber` tests `ch1 == 'x' || ch1 ==
                // 'X'` in one arm. This is deliberately NOT symmetric with
                // the `0b`/`0B` pair just below, where the same function
                // gives `'B'` its own identifier arm.
                b'x' | b'X' => {
                    self.r.inc();
                    let p1 = self.r.offset();
                    self.r.inc_as_long_as(is_hex_digit);
                    let p2 = self.r.offset();
                    if p1 == p2 || is_digit(self.r.peek()) {
                        self.r.inc_as_long_as(is_ident_char);
                        return (TokenKind::Ident, start, self.r.offset());
                    }
                    // Hex literal candidate. Go does NOT return here: the
                    // switch arm only sets `tok`, then control falls through
                    // to the shared scanDigits/float/ident-glue tail below
                    // (`0x7f.5` lexes `0`, `x7f`, ... in Go, not a hex lit).
                    kind = TokenKind::HexLit;
                }
                b'b' => {
                    self.r.inc();
                    let p1 = self.r.offset();
                    self.r.inc_as_long_as(|c| c == b'0' || c == b'1');
                    let p2 = self.r.offset();
                    if p1 == p2 || is_digit(self.r.peek()) {
                        self.r.inc_as_long_as(is_ident_char);
                        return (TokenKind::Ident, start, self.r.offset());
                    }
                    // Same fall-through as the hex arm (`0b101e5` -> `0`,
                    // `b101e5`).
                    kind = TokenKind::BitLit;
                }
                b'.' => return self.scan_float(start),
                b'B' => {
                    self.r.inc_as_long_as(is_ident_char);
                    return (TokenKind::Ident, start, self.r.offset());
                }
                _ => {}
            }
        }

        // Go's post-switch tail (lexer.go:886-898): scanDigits, then
        // '.'/'e'/'E' re-scan from the span start, then identifier glue, then
        // emit `kind`. Identifiers may begin with a digit but unless quoted
        // may not consist solely of digits.
        self.r.inc_as_long_as(is_digit);
        let ch = self.r.peek();
        if ch == b'.' || ch == b'e' || ch == b'E' {
            return self.scan_float(start);
        }
        if !self.r.eof() && is_ident_char(ch) {
            self.r.inc_as_long_as(is_ident_char);
            return (TokenKind::Ident, start, self.r.offset());
        }
        let end = self.r.offset();
        // An integer that overflows u64 is a DECIMAL literal, matching Go's
        // toInt -> toDecimal on strconv.ErrRange.
        if kind == TokenKind::IntLit && self.r.src()[start..end].parse::<u64>().is_err() {
            return (TokenKind::DecLit, start, end);
        }
        (kind, start, end)
    }

    fn scan_dot(&mut self, start: usize) -> (TokenKind, usize, usize) {
        self.r.inc(); // '.'
        if self.identifier_dot {
            return (TokenKind::Op, start, self.r.offset());
        }
        if is_digit(self.r.peek()) {
            let (tok, s, e) = self.scan_float(start);
            if tok == TokenKind::Ident {
                return (TokenKind::Invalid, s, e);
            }
            return (tok, s, e);
        }
        (TokenKind::Op, start, self.r.offset())
    }

    /// float = D1 '.' D2 ('e' ['+'|'-'] D3)?. Classifies DEC vs FLOAT, with the
    /// identifier fall-back for a bad exponent (`9e9e`, `9est`).
    fn scan_float(&mut self, start: usize) -> (TokenKind, usize, usize) {
        self.r.set_offset(start);
        self.r.inc_as_long_as(is_digit);
        if self.r.peek() == b'.' {
            self.r.inc();
            self.r.inc_as_long_as(is_digit);
        }
        let ch0 = self.r.peek();
        if ch0 == b'e' || ch0 == b'E' {
            self.r.inc();
            let sign = self.r.peek();
            if sign == b'-' || sign == b'+' {
                self.r.inc();
            }
            if is_digit(self.r.peek()) {
                self.r.inc_as_long_as(is_digit);
                (TokenKind::FloatLit, start, self.r.offset())
            } else {
                // Not a valid exponent: the whole run is an identifier.
                self.r.set_offset(start);
                self.r.inc_as_long_as(is_ident_char);
                (TokenKind::Ident, start, self.r.offset())
            }
        } else {
            (TokenKind::DecLit, start, self.r.offset())
        }
    }

    fn scan_line_comment(&mut self, _start: usize) -> (TokenKind, usize, usize) {
        self.r.inc_as_long_as(|c| c != b'\n');
        self.scan()
    }

    fn scan_dash(&mut self, start: usize) -> (TokenKind, usize, usize) {
        let rest = &self.r.src()[start..];
        if let Some(stripped) = rest.strip_prefix("--") {
            // `-- ` line comment: needs EOL or whitespace after the two dashes.
            if stripped.is_empty() || is_space(stripped.as_bytes()[0]) {
                self.r.inc_as_long_as(|c| c != b'\n');
                return self.scan();
            }
        }
        if rest.starts_with("->>") {
            self.r.inc_n(3);
            return (TokenKind::Op, start, self.r.offset());
        }
        if rest.starts_with("->") {
            self.r.inc_n(2);
            return (TokenKind::Op, start, self.r.offset());
        }
        self.r.inc();
        (TokenKind::Op, start, self.r.offset())
    }

    fn scan_slash(&mut self, start: usize) -> (TokenKind, usize, usize) {
        self.r.inc(); // '/'
        if self.r.peek() != b'*' {
            return (TokenKind::Op, start, self.r.offset());
        }
        self.r.inc(); // '*'
                      // `/*!` and `/*T![..]` executable comments: the marker is skipped and
                      // the enclosed SQL is scanned normally. A `/*+ ... */` becomes a hint
                      // token when recognized in position, otherwise it (and any plain
                      // `/* ... */`) is dropped.
        let mut is_hint = false;
        match self.r.peek() {
            b'!' => {
                self.r.inc();
                // MySQL executable comments carry exactly five version
                // digits in TiDB's scanner.  Keep the helper's min/max
                // contract even though this call site uses one fixed range;
                // the source unit test exercises both branches directly.
                let _ = self.scan_version_digits(5, 5);
                self.in_bang_comment = true;
                return self.scan(); // enter bang comment; body is live SQL
            }
            b'T' => {
                if self.r.byte_at(self.r.offset() + 1) == b'!' {
                    self.r.inc(); // T
                    self.r.inc(); // !
                                  // A TiDB feature comment is executable unless a
                                  // WELL-FORMED feature list names something this parser
                                  // does not support (`tidbfeature.CanParseFeature`).
                                  // Both a missing `[` (TiDB's empty feature id,
                                  // `FeatureIDTiDB = ""`, emits `/*T! ... */` bare) and a
                                  // MALFORMED list make Go's `scanFeatureIDs` rewind and
                                  // return a NIL slice, over which `CanParseFeature()` is
                                  // vacuously true — so both stay executable.
                    let executable = match self.scan_feature_ids() {
                        None => true,
                        Some(ids) => ids.iter().all(|id| supported_feature(id)),
                    };
                    if executable {
                        self.in_bang_comment = true;
                        return self.scan();
                    }
                }
            }
            b'+' => {
                if self.keep_hint {
                    is_hint = true;
                } else {
                    let hinted = is_hinted_keyword(self.kw_hist[0]);
                    if hinted
                        && self.kw_hist[1] == kw::FOR
                        && self.kw_hist[2] != kw::BINDING
                    {
                        let line = self.r.src().as_bytes()[..start]
                            .iter()
                            .filter(|byte| **byte == b'\n')
                            .count()
                            + 1;
                        self.warnings.push(format!("near '/*+' at line {line}"));
                    } else if hinted {
                        is_hint = true;
                    } else {
                        self.warnings.push("[parser:8066]Optimizer hint can only be followed by certain keywords like SELECT, INSERT, etc.".to_owned());
                    }
                }
            }
            _ => {}
        }
        // Consume through the closing `*/`.
        if !self.consume_block_comment_body() {
            return (TokenKind::Invalid, start, self.r.offset());
        }
        if is_hint {
            return (TokenKind::HintComment, start, self.r.offset());
        }
        // Plain comment or unrecognized hint: dropped; scan the next token.
        self.scan()
    }

    /// Consumes bytes up to and including the closing `*/` of a block comment
    /// (the opening `/*` is already consumed). Returns false on an unterminated
    /// comment.
    fn consume_block_comment_body(&mut self) -> bool {
        loop {
            self.r.inc_as_long_as(|c| c != b'*');
            if self.r.eof() {
                return false;
            }
            self.r.inc(); // '*'
            if self.r.peek() == b'/' {
                self.r.inc();
                return true;
            }
        }
    }

    /// Consumes between `min` and `max` decimal digits.  If fewer than
    /// `min` digits are present, the reader is restored to its original
    /// offset, matching `Scanner.scanVersionDigits` exactly.
    fn scan_version_digits(&mut self, min: usize, max: usize) -> bool {
        let start = self.r.offset();
        for i in 0..max {
            if is_digit(self.r.peek()) {
                self.r.inc();
            } else if i < min {
                self.r.set_offset(start);
                return false;
            } else {
                break;
            }
        }
        true
    }

    /// Parses `[feature1,feature2,...]` using the same three-state grammar as
    /// `Scanner.scanFeatureIDs`.  Invalid input rewinds to the opening `[`;
    /// callers can then consume the surrounding block as an ordinary comment.
    fn scan_feature_ids(&mut self) -> Option<Vec<String>> {
        let start = self.r.offset();
        if self.r.peek() != b'[' {
            return None;
        }
        self.r.inc();
        let mut ids = Vec::new();
        loop {
            if !is_ident_char(self.r.peek()) {
                self.r.set_offset(start);
                return None;
            }
            let item_start = self.r.offset();
            self.r.inc_as_long_as(is_ident_char);
            ids.push(self.r.src()[item_start..self.r.offset()].to_string());
            match self.r.peek() {
                b']' => {
                    self.r.inc();
                    return Some(ids);
                }
                b',' => {
                    self.r.inc();
                }
                _ => {
                    self.r.set_offset(start);
                    return None;
                }
            }
        }
    }

    /// `*`, which closes a `/*! ... */` executable comment when one is open,
    /// otherwise a plain operator.
    fn scan_star(&mut self, start: usize) -> (TokenKind, usize, usize) {
        self.r.inc(); // '*'
        if self.in_bang_comment && self.r.peek() == b'/' {
            self.in_bang_comment = false;
            self.r.inc();
            return self.scan();
        }
        self.identifier_dot = false;
        (TokenKind::Op, start, self.r.offset())
    }

    /// Multi-character operators (greedy) and single-character punctuation.
    fn scan_operator(&mut self, start: usize) -> (TokenKind, usize, usize) {
        let rest = &self.r.src()[start..];
        // Longest first.
        for op in [
            "<=>", "->>", "||", "&&", "&^", ":=", ">=", "<=", "!=", "<>", "<<", ">>", "->",
        ] {
            if rest.starts_with(op) {
                self.r.inc_n(op.len());
                return (TokenKind::Op, start, self.r.offset());
            }
        }
        // Go's `scan` does not step over a byte that starts no token.
        if !is_single_operator(self.r.peek()) {
            return (TokenKind::Invalid, start, start);
        }
        self.r.inc();
        (TokenKind::Op, start, self.r.offset())
    }
}

// ---- character classes (mirror pkg/parser/misc.go) ----

fn is_letter(ch: u8) -> bool {
    ch.is_ascii_lowercase() || ch.is_ascii_uppercase()
}
fn is_digit(ch: u8) -> bool {
    ch.is_ascii_digit()
}
fn is_ident_extend(ch: u8) -> bool {
    ch >= 0x80
}
fn is_ident_char(ch: u8) -> bool {
    /// `is_letter || is_digit || _ || $ || is_ident_extend`, one load per byte.
    const IDENT: [bool; 256] = {
        let mut table = [false; 256];
        let mut byte = 0;
        while byte < 256 {
            let ch = byte as u8;
            table[byte] = ch.is_ascii_alphanumeric() || ch == b'_' || ch == b'$' || ch >= 0x80;
            byte += 1;
        }
        table
    };
    IDENT[usize::from(ch)]
}
fn is_user_var_char(ch: u8) -> bool {
    is_letter(ch) || is_digit(ch) || ch == b'_' || ch == b'$' || ch == b'.' || is_ident_extend(ch)
}
fn is_hex_digit(ch: u8) -> bool {
    ch.is_ascii_hexdigit()
}
fn is_space(ch: u8) -> bool {
    // Go's unicode.IsSpace over a byte: ASCII whitespace set.
    matches!(ch, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c)
}

/// Single-byte punctuation registered by `pkg/parser/misc.go`'s token trie.
/// Keeping this explicit prevents arbitrary bytes (notably NUL) from being
/// silently accepted as operators.
fn is_single_operator(ch: u8) -> bool {
    matches!(
        ch,
        b'/' | b'+'
            | b'>'
            | b'<'
            | b'('
            | b')'
            | b'['
            | b']'
            | b';'
            | b','
            | b'&'
            | b'%'
            | b':'
            | b'|'
            | b'!'
            | b'^'
            | b'~'
            | b'?'
            | b'='
            | b'{'
            | b'}'
            | b'\\'
    )
}

/// Feature ids accepted by `pkg/parser/tidb/features.go`'s `featureIDs` map.
fn supported_feature(id: &str) -> bool {
    tidb_parser_tidb::can_parse_feature(&[id])
}

/// Longest keyword in the generated tables is 30 bytes, so any token past
/// this bound cannot be one; `keyword_classes` answers it without a probe.
const KEYWORD_UPPER_MAX: usize = 40;

/// A word's keyword classes: [`KEYWORD_GENERAL`], [`KEYWORD_BUILTIN`],
/// [`KEYWORD_WINDOW`] and [`KEYWORD_RESERVED`] bits, `0` for no keyword
/// (Go's `tokenMap` probe).
fn keyword_classes(word: &str) -> u8 {
    keyword_lookup(word).entry().classes
}

/// A keyword's lowercase spelling, shared by every caller (the digest
/// normalizer lowercases each keyword it emits): `None` for a word that is no
/// keyword.
pub fn keyword_lowercase(word: &str) -> Option<&'static str> {
    let keyword = keyword_lookup(word);
    (!keyword.is_none()).then(|| keyword.lower())
}

const KEYWORD_GENERAL: u8 = 1;
const KEYWORD_BUILTIN: u8 = 2;
const KEYWORD_WINDOW: u8 = 4;
/// Go's reserved words (`reserved::RESERVED_KEYWORDS`), which cannot be
/// bare identifiers.
const KEYWORD_RESERVED: u8 = 8;

/// A keyword token's identity in the lexer's keyword table, so a consumer
/// compares keywords as integers instead of re-reading the token text.
/// [`KeywordId::NONE`] marks a token the lexer did not recognize as a keyword.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct KeywordId(u16);

impl KeywordId {
    /// No keyword.
    pub const NONE: Self = Self(0);

    /// Whether this is [`KeywordId::NONE`].
    #[must_use]
    pub const fn is_none(self) -> bool {
        self.0 == 0
    }

    /// The keyword's uppercase spelling (`""` for [`KeywordId::NONE`]).
    #[must_use]
    pub fn upper(self) -> &'static str {
        self.entry().upper
    }

    /// The keyword's lowercase spelling (`""` for [`KeywordId::NONE`]).
    #[must_use]
    pub fn lower(self) -> &'static str {
        self.entry().lower
    }

    /// Whether the keyword is one of Go's reserved words.
    #[must_use]
    pub fn is_reserved(self) -> bool {
        self.entry().classes & KEYWORD_RESERVED != 0
    }

    /// Go `isInTokenMap`: whether the word is a keyword everywhere, not only
    /// as a function name or a window function.
    #[must_use]
    pub fn is_general(self) -> bool {
        self.entry().classes & KEYWORD_GENERAL != 0
    }

    fn entry(self) -> &'static KeywordEntry {
        &keyword_ids::KEYWORD_ENTRIES[usize::from(self.0)]
    }
}

/// One keyword: its spellings and classes.
struct KeywordEntry {
    upper: &'static str,
    lower: &'static str,
    classes: u8,
}

/// Mixes a word's length and its first and last eight bytes, four when it is
/// shorter, or its first, middle and last below that, with ASCII letters folded
/// to lower case. The final case-insensitive compare decides, so folding
/// non-letters and skipping the middle of a long word are harmless.
/// `rust/scripts/generate-keyword-ids.py` builds the index with the same hash.
fn keyword_hash(bytes: &[u8]) -> usize {
    let size = bytes.len();
    let (head, tail) = if let (Some(head), Some(tail)) = (bytes.first_chunk::<8>(), bytes.last_chunk::<8>()) {
        const FOLD: u64 = u64::from_ne_bytes([0x20; 8]);
        (u64::from_le_bytes(*head) | FOLD, u64::from_le_bytes(*tail) | FOLD)
    } else if let (Some(head), Some(tail)) = (bytes.first_chunk::<4>(), bytes.last_chunk::<4>()) {
        const FOLD: u32 = u32::from_ne_bytes([0x20; 4]);
        (u64::from(u32::from_le_bytes(*head) | FOLD), u64::from(u32::from_le_bytes(*tail) | FOLD))
    } else {
        let [first, middle, last] = [0, size / 2, size - 1].map(|at| u64::from(bytes[at] | 0x20));
        (first | middle << 8 | last << 16, 0)
    };
    let mixed = head.wrapping_mul(0x9e37_79b9_7f4a_7c15)
        ^ tail.wrapping_add(size as u64).wrapping_mul(0xc2b2_ae3d_27d4_eb4f);
    (mixed >> (u64::BITS - keyword_ids::KEYWORD_SLOTS.len().ilog2())) as usize
}

/// The keyword `word` spells (case-insensitively), or [`KeywordId::NONE`].
#[must_use]
pub fn keyword_lookup(word: &str) -> KeywordId {
    let bytes = word.as_bytes();
    if bytes.is_empty() || bytes.len() > KEYWORD_UPPER_MAX {
        return KeywordId::NONE;
    }
    let slots = &keyword_ids::KEYWORD_SLOTS;
    let mut slot = keyword_hash(bytes);
    loop {
        let index = slots[slot];
        if index == 0 {
            return KeywordId::NONE;
        }
        if keyword_ids::KEYWORD_ENTRIES[usize::from(index)].upper.as_bytes().eq_ignore_ascii_case(bytes) {
            return KeywordId(index);
        }
        slot = (slot + 1) & (slots.len() - 1);
    }
}


/// Go `scanQuotedIdent`'s buffer: the surrounding backticks stripped, a
/// doubled backtick collapsed, and a client multibyte character copied whole.
pub fn unquote_backticks(raw: &str, client: Encoding) -> Cow<'_, str> {
    let inner = raw
        .strip_prefix('`')
        .and_then(|s| s.strip_suffix('`'))
        .unwrap_or(raw);
    if !inner.as_bytes().contains(&b'`') {
        return Cow::Borrowed(inner);
    }
    let mut out = String::with_capacity(inner.len());
    let mut index = 0;
    while index < inner.len() {
        let rune_len = skip_rune_len(client, &inner[index..]);
        if rune_len > 0 {
            out.push_str(&inner[index..index + rune_len]);
            index += rune_len;
            continue;
        }
        let character = inner[index..].chars().next().expect("index is a char boundary");
        out.push(character);
        index += character.len_utf8();
        if character == '`' && inner[index..].starts_with('`') {
            index += 1;
        }
    }
    Cow::Owned(out)
}

/// Decodes a quoted SQL token, including its delimiters, into literal bytes.
/// The client encoding determines whether a byte belongs to a multibyte character.
pub fn decode_quoted_string(raw: &str, no_backslash_escapes: bool, client: Encoding) -> Vec<u8> {
    let text = raw;
    let raw = raw.as_bytes();
    if raw.len() < 2 {
        return Vec::new();
    }
    let quote = raw[0];
    let mut out = Vec::with_capacity(raw.len() - 2);
    if ascii_delimiters_are_single_bytes(client) {
        let mut input = &raw[1..raw.len() - 1];
        while let Some(special) = find_string_special(input, quote, no_backslash_escapes) {
            out.extend_from_slice(&input[..special]);
            let byte = input[special];
            input = &input[special + 1..];
            if byte == b'\\' && !no_backslash_escapes {
                if let Some((&escaped, rest)) = input.split_first() {
                    append_unescaped_char(&mut out, escaped);
                    input = rest;
                }
            } else {
                out.push(quote);
                if input.first() == Some(&quote) {
                    input = &input[1..];
                }
            }
        }
        out.extend_from_slice(input);
        return out;
    }
    let mut index = 1;
    while index + 1 < raw.len() {
        // Go `scanString` copies a client multibyte character whole.
        let rune_len = text
            .get(index..raw.len() - 1)
            .map_or(0, |rest| skip_rune_len(client, rest));
        if rune_len > 0 {
            out.extend_from_slice(&raw[index..index + rune_len]);
            index += rune_len;
            continue;
        }
        let byte = raw[index];
        if byte == quote && raw.get(index + 1) == Some(&quote) {
            out.push(quote);
            index += 2;
        } else if byte == b'\\' && !no_backslash_escapes {
            index += 1;
            if index == raw.len() - 1 {
                break;
            }
            append_unescaped_char(&mut out, raw[index]);
            index += 1;
        } else {
            out.push(byte);
            index += 1;
        }
    }
    out
}

fn ascii_delimiters_are_single_bytes(client: Encoding) -> bool {
    // GBK and GB18030 may use an ASCII backslash as a trail byte.
    !matches!(client, Encoding::Gbk | Encoding::Gb18030)
}

fn find_string_special(input: &[u8], quote: u8, no_backslash_escapes: bool) -> Option<usize> {
    if no_backslash_escapes {
        memchr::memchr(quote, input)
    } else {
        memchr::memchr2(quote, b'\\', input)
    }
}

/// The error of Go's `ParseHexStr` for the hexadecimal literal `text`: digits
/// after `0X`, or an odd number of them in quotes. A text with another byte in
/// the quotes, or without the closing one, is no such literal
/// (`startWithXx`).
pub fn malformed_hex(text: &str) -> Option<String> {
    if text.starts_with("0X") {
        return Some(format!("hex literal: invalid hexadecimal format {text}"));
    }
    let digits = text.strip_prefix(['x', 'X'])?.strip_prefix('\'')?.strip_suffix('\'')?.len();
    (digits % 2 != 0).then(|| format!("hex literal: invalid hexadecimal format, must even numbers, but {digits}"))
}

/// The bytes of a hexadecimal literal (Go `ParseHexStr`).
pub fn decode_hex_literal(raw: &[u8]) -> Vec<u8> {
    let digits = if raw.len() >= 3 && (raw[0] == b'x' || raw[0] == b'X') && raw[1] == b'\'' {
        &raw[2..raw.len() - 1]
    } else if raw.len() >= 2 && raw[0] == b'0' && (raw[1] == b'x' || raw[1] == b'X') {
        &raw[2..]
    } else {
        return Vec::new();
    };
    let mut padded = Vec::with_capacity(digits.len() + digits.len() % 2);
    if digits.len() % 2 != 0 {
        padded.push(b'0');
    }
    padded.extend_from_slice(digits);
    padded
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| {
            let text = std::str::from_utf8(pair).expect("hex digits are ASCII");
            u8::from_str_radix(text, 16).expect("HexLit is validated while scanning")
        })
        .collect()
}

/// The bytes of a bit literal (Go `ParseBitStr`).
pub fn decode_bit_literal(raw: &[u8]) -> Vec<u8> {
    let digits = if raw.len() >= 3 && (raw[0] == b'b' || raw[0] == b'B') && raw[1] == b'\'' {
        &raw[2..raw.len() - 1]
    } else if raw.len() >= 2 && raw[0] == b'0' && (raw[1] == b'b' || raw[1] == b'B') {
        &raw[2..]
    } else {
        return Vec::new();
    };
    if digits.is_empty() {
        return Vec::new();
    }
    let mut out = vec![0; digits.len().div_ceil(8)];
    let padding = out.len() * 8 - digits.len();
    for (index, bit) in digits.iter().enumerate() {
        if *bit == b'1' {
            let position = index + padding;
            out[position / 8] |= 1 << (7 - position % 8);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The generated keyword table (`rust/scripts/generate-keyword-ids.py`)
    /// is the scanner's keyword lists, each word once with the union of its
    /// classes, and every word finds its own id; rerun the script when a
    /// list changes.
    #[test]
    fn keyword_ids_match_the_keyword_lists() {
        let mut expected: Vec<(&str, u8)> = Vec::new();
        for (names, class) in [
            (keywords::GENERAL_KEYWORDS, KEYWORD_GENERAL),
            (keywords::BUILTIN_FUNC_KEYWORDS, KEYWORD_BUILTIN),
            (keywords::WINDOW_FUNC_KEYWORDS, KEYWORD_WINDOW),
            (reserved::RESERVED_KEYWORDS, KEYWORD_RESERVED),
        ] {
            for &name in names {
                match expected.iter_mut().find(|(word, _)| *word == name) {
                    Some(entry) => entry.1 |= class,
                    None => expected.push((name, class)),
                }
            }
        }
        let entries = &keyword_ids::KEYWORD_ENTRIES;
        assert_eq!(entries.len(), expected.len() + 3, "regenerate keyword_ids.rs");
        for (index, (word, classes)) in expected.iter().enumerate() {
            let entry = &entries[index + 1];
            assert_eq!((entry.upper, entry.classes), (*word, *classes), "regenerate keyword_ids.rs");
            assert_eq!(entry.lower, word.to_ascii_lowercase());
            let id = KeywordId(u16::try_from(index + 1).unwrap());
            assert_eq!(keyword_lookup(word), id);
            assert_eq!(keyword_lookup(&word.to_ascii_lowercase()), id);
        }
        assert_eq!(keyword_lookup("AS OF"), KeywordId::NONE);
        assert_eq!(kw::AS_OF.upper(), "AS OF");
        assert_eq!(kw::MEMBER_OF.lower(), "member of");
        assert_eq!(keyword_lookup("not_a_keyword"), KeywordId::NONE);
    }

    #[path = "lexer_source.rs"]
    mod lexer_source;

    #[path = "consistent_source.rs"]
    mod consistent_source;

    #[path = "charset_digester_sm3_source.rs"]
    mod charset_digester_sm3_source;

    #[path = "parser_parse_restore_source.rs"]
    mod parser_parse_restore_source;

    /// Renders a SQL string to its space-joined token labels for compact
    /// assertions (the terminal `Eof` is dropped).
    fn labels(sql: &str) -> String {
        Lexer::new(sql)
            .tokenize()
            .iter()
            .filter(|t| t.kind != TokenKind::Eof)
            .map(|t| t.label())
            .collect::<Vec<_>>()
            .join(" ")
    }

    #[test]
    fn keywords_and_identifiers() {
        assert_eq!(
            labels("SELECT a FROM t"),
            "KW:SELECT IDENT:a KW:FROM IDENT:t"
        );
        // Qualified names keep the member as an identifier, not a keyword.
        assert_eq!(labels("t.count"), "IDENT:t OP:. IDENT:count");
        // COUNT before '(' is the builtin-function keyword.
        assert_eq!(labels("count(*)"), "KW:COUNT OP:( OP:* OP:)");
    }

    #[test]
    fn numeric_literals() {
        assert_eq!(labels("42"), "NUM:INT");
        assert_eq!(labels("3.14"), "NUM:DEC");
        assert_eq!(labels("1e10"), "NUM:FLOAT");
        assert_eq!(labels("0xABCD"), "NUM:HEX");
        assert_eq!(labels("0b1010"), "NUM:BIT");
        assert_eq!(labels("x'1F'"), "NUM:HEX");
        assert_eq!(labels("b'01'"), "NUM:BIT");
        // A digit-led run with trailing ident chars is an identifier.
        assert_eq!(labels("12abc"), "IDENT:12abc");
        // u64 overflow degrades an integer to a decimal.
        assert_eq!(labels("999999999999999999999999999"), "NUM:DEC");
    }

    #[test]
    fn number_hex_bit_fall_through_matches_go() {
        // Go `startWithNumber`'s hex/bit switch arms do NOT return: control
        // falls through to the shared scanDigits/'.'-'e'-'E'/ident-glue tail,
        // so a hex/bit body followed by '.' or 'e' restarts the float scan
        // from the SPAN START (lexer_test.go TestScanNumber/TestIdentifier).
        // After `x7f`, Go's identifierDot flag stays set, so `.5` lexes as
        // `.` + identifier `5` (startWithNumber's identifierDot gate).
        assert_eq!(labels("0x7f.5"), "NUM:DEC IDENT:x7f OP:. IDENT:5");
        assert_eq!(labels("0b101e5"), "NUM:DEC IDENT:b101e5");
        // Invalid bodies stay identifiers (pinned by TestIdentifier).
        assert_eq!(labels("0x7fz3"), "IDENT:0x7fz3");
        assert_eq!(labels("0b1ab"), "IDENT:0b1ab");
        assert_eq!(labels("023a4"), "IDENT:023a4");
        // Valid literals still lex as before.
        assert_eq!(labels("0x7f"), "NUM:HEX");
        assert_eq!(labels("0b1010"), "NUM:BIT");
        // Octal-prefix floats re-scan to ONE decimal on both sides.
        assert_eq!(labels("0777.5"), "NUM:DEC");
        assert_eq!(labels("0123e5"), "NUM:FLOAT");
    }

    #[test]
    fn operators_greedy() {
        assert_eq!(labels("a<=>b"), "IDENT:a OP:<=> IDENT:b");
        assert_eq!(labels("a<>b"), "IDENT:a OP:<> IDENT:b");
        assert_eq!(labels("a>>b"), "IDENT:a OP:>> IDENT:b");
        assert_eq!(labels("j->>'$.k'"), "IDENT:j OP:->> STR");
        assert_eq!(labels("a:=1"), "IDENT:a OP::= NUM:INT");
    }

    #[test]
    fn strings_and_quoted_idents() {
        assert_eq!(labels("'a''b'"), "STR");
        assert_eq!(labels("'a\\'b'"), "STR");
        assert_eq!(labels("`my table`"), "IDENT:my table");
        assert_eq!(labels("`a``b`"), "IDENT:a`b");
    }

    #[test]
    fn variables() {
        assert_eq!(labels("@x, @@global.y"), "VAR:@x OP:, VAR:@@global.y");
    }

    #[test]
    fn comments() {
        assert_eq!(labels("a -- c\nb"), "IDENT:a IDENT:b");
        assert_eq!(labels("a # c\nb"), "IDENT:a IDENT:b");
        assert_eq!(labels("a /* c */ b"), "IDENT:a IDENT:b");
        // Executable comment: body is live SQL, markers dropped.
        assert_eq!(labels("/*! SELECT */ 1"), "KW:SELECT NUM:INT");
    }

    #[test]
    fn optimizer_hint_position() {
        // Recognized only right after a hint-accepting keyword.
        assert_eq!(
            labels("SELECT /*+ USE_INDEX(t) */ a"),
            "KW:SELECT OP:/*+ USE_INDEX(t) */ IDENT:a"
        );
        // Not after an arbitrary token: dropped.
        assert_eq!(labels("a /*+ USE_INDEX(t) */ b"), "IDENT:a IDENT:b");
    }

    #[test]
    fn two_word_merges() {
        assert_eq!(
            labels("a MEMBER OF (j)"),
            "IDENT:a KW:MEMBER OF OP:( IDENT:j OP:)"
        );
        assert_eq!(
            labels("t AS OF TIMESTAMP '1'"),
            "IDENT:t KW:AS OF KW:TIMESTAMP STR"
        );
    }

    #[test]
    fn charset_introducer() {
        assert_eq!(labels("_utf8mb4'x'"), "KW:UTF8MB4 STR");
        assert_eq!(labels("_binary 0x1F"), "KW:BINARY NUM:HEX");
        // A leading underscore that is not a charset stays an identifier.
        assert_eq!(labels("_notacharset"), "IDENT:_notacharset");
    }

    #[test]
    fn backslash_n_null() {
        // `\N` (case-sensitive) promotes to a plain `NULL` keyword token.
        assert_eq!(labels("\\N"), "KW:NULL");
        // Lowercase `\n` is NOT the shorthand — the backslash alone falls
        // to the generic single-byte operator token, `n` a separate
        // identifier.
        assert_eq!(labels("\\n"), "OP:\\ IDENT:n");
    }

    /// See `reserved::is_reserved`'s own doc for how this list was derived
    /// from real TiDB's own `pkg/parser/reserved_words.go`.
    #[test]
    fn reserved_keywords() {
        assert!(is_reserved("SELECT"));
        assert!(is_reserved("select")); // case-insensitive
        assert!(is_reserved("Where"));
        assert!(is_reserved("Group"));
        // Real, common NON-reserved keywords, usable as a bare identifier.
        assert!(!is_reserved("UUID"));
        assert!(!is_reserved("STATUS"));
        assert!(!is_reserved("VALUE"));
        assert!(!is_reserved("TYPE"));
        // Not a keyword at all.
        assert!(!is_reserved("MY_TABLE_NAME"));
    }
}
