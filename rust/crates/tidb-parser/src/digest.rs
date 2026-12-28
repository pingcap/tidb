// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! SQL normalization and SHA-256 statement identity.
//!
//! This directly transcreates `pkg/parser/digester.go`. It deliberately works
//! on lexer tokens instead of the AST: normalization must remain useful for
//! malformed SQL and must preserve the Go scanner's exact spacing and token
//! reduction rules.

use crate::auth::sha256_hash;
use std::borrow::Cow;
use tidb_lexer::{BorrowedToken, Lexer, TokenKind, decode_quoted_string};

/// Literal-redaction behavior accepted by [`normalize`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RedactMode {
    /// Return the input byte-for-byte without lexing it.
    Disabled,
    /// Replace literal values with `?` and collapse literal lists.
    Enabled,
    /// Wrap each literal in `‹...›`, doubling marker delimiters in the value.
    Marker,
}

/// A fixed-length statement digest and its cached lowercase hexadecimal text.
/// Immutable and shared: a clone is a reference (Go's `*parser.Digest`),
/// as one statement's digest travels to its observation, summary, Top SQL
/// and runaway records.
#[derive(Debug, Clone)]
pub struct Digest(std::sync::Arc<DigestText>);

/// One shared digest is equal to itself without reading it; two others
/// compare their bytes only (the hex text is derived from them).
impl PartialEq for Digest {
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.0, &other.0) || self.0.bytes == other.0.bytes
    }
}

impl Eq for Digest {}

#[derive(Debug)]
struct DigestText {
    bytes: Vec<u8>,
    hex: std::sync::Arc<str>,
}

impl Digest {
    /// Creates a digest from caller-supplied bytes.
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self {
        let bytes = bytes.into();
        // A digest's hex text (SHA-256: 64 digits) is formatted on the stack
        // and copied once into its shared allocation.
        let hex: std::sync::Arc<str> = if bytes.len() <= 32 {
            const HEX: &[u8; 16] = b"0123456789abcdef";
            let mut text = [0u8; 64];
            for (pair, byte) in text.chunks_exact_mut(2).zip(&bytes) {
                pair[0] = HEX[usize::from(byte >> 4)];
                pair[1] = HEX[usize::from(byte & 0x0f)];
            }
            std::str::from_utf8(&text[..bytes.len() * 2]).expect("hex digits are ASCII").into()
        } else {
            tidb_goruntime::go_hex::encode_to_string(&bytes).into()
        };
        Self(std::sync::Arc::new(DigestText { bytes, hex }))
    }

    /// Returns the lowercase hexadecimal representation.
    pub fn as_str(&self) -> &str {
        &self.0.hex
    }

    /// The hexadecimal text, shared (a record that keeps it takes a
    /// reference, not a copy).
    pub fn shared_str(&self) -> &std::sync::Arc<str> {
        &self.0.hex
    }

    /// Returns the digest bytes.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0.bytes
    }
}

impl std::fmt::Display for Digest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0.hex)
    }
}

/// Generates the digest of the enabled-redaction normalized SQL.
#[deprecated(note = "use normalize_digest")]
pub fn digest_hash(sql: &str) -> Digest {
    digest_normalized(&Normalizer::new(sql, false).normalize(RedactMode::Enabled, false, false))
}

/// Generates a digest from SQL that is already normalized.
pub fn digest_normalized(normalized: &str) -> Digest {
    Digest::new(sha256_hash(normalized.as_bytes()).to_vec())
}

/// Normalizes SQL according to the requested redaction mode.
pub fn normalize(sql: &str, redact: RedactMode) -> String {
    if redact == RedactMode::Disabled {
        return sql.to_owned();
    }
    Normalizer::new(sql, false).normalize(redact, false, false)
}

/// Normalizes SQL with binding-specific list reduction rules.
pub fn normalize_for_binding(sql: &str, for_plan_replayer_reload: bool) -> String {
    Normalizer::new(sql, false).normalize(RedactMode::Enabled, true, for_plan_replayer_reload)
}

/// Normalizes SQL while retaining optimizer-hint comments.
pub fn normalize_keep_hint(sql: &str) -> String {
    Normalizer::new(sql, true).normalize(RedactMode::Enabled, false, false)
}

/// Normalizes SQL and computes its digest in one pass-equivalent operation.
pub fn normalize_digest(sql: &str) -> (String, Digest) {
    let normalized = normalize(sql, RedactMode::Enabled);
    let digest = digest_normalized(&normalized);
    (normalized, digest)
}

/// Normalizes SQL for binding and computes its digest.
pub fn normalize_digest_for_binding(sql: &str) -> (String, Digest) {
    let normalized = normalize_for_binding(sql, false);
    let digest = digest_normalized(&normalized);
    (normalized, digest)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Generic,
    GenericList,
    Ident,
    QuotedIdent,
    Charset,
    String,
    Integer,
    Number,
    Bit,
    NullLiteral,
    Param,
    UserVar,
    Keyword,
    Hint,
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct NormalToken<'a> {
    kind: Kind,
    literal: Cow<'a, str>,
}

impl NormalToken<'_> {
    fn generic() -> Self {
        Self {
            kind: Kind::Generic,
            literal: Cow::Borrowed("?"),
        }
    }

    fn generic_list() -> Self {
        Self {
            kind: Kind::GenericList,
            literal: Cow::Borrowed("..."),
        }
    }

}

/// The tokens read so far, as the normalized text they make: a token is a
/// mark in that text, so a reduction cuts the text back to an earlier mark.
struct RenderedTokens {
    text: String,
    marks: Vec<Mark>,
}

#[derive(Debug, Clone, Copy)]
struct Mark {
    kind: Kind,
    /// Where the token, with the space before it, begins.
    begin: usize,
    /// Its literal, without an identifier's backticks.
    literal: (usize, usize),
}

/// One rendered token, read back.
#[derive(Clone, Copy)]
struct Rendered<'t> {
    kind: Kind,
    literal: &'t str,
}

impl RenderedTokens {
    fn with_capacity_for(sql: &str) -> Self {
        Self {
            // Backticks and spaces outgrow the literals they replace a little.
            text: String::with_capacity(sql.len() + sql.len() / 2 + 16),
            marks: Vec::with_capacity((sql.len() / 3).min(32)),
        }
    }

    fn len(&self) -> usize {
        self.marks.len()
    }

    fn push(&mut self, token: &NormalToken<'_>) {
        let begin = self.text.len();
        if !self.marks.is_empty() {
            self.text.push(' ');
        }
        let quoted = matches!(token.kind, Kind::Ident | Kind::QuotedIdent);
        if quoted {
            self.text.push('`');
        }
        let start = self.text.len();
        self.text.push_str(if token.kind == Kind::Charset { "(_charset)" } else { &token.literal });
        let literal = (start, self.text.len());
        if quoted {
            self.text.push('`');
        }
        self.marks.push(Mark { kind: token.kind, begin, literal });
    }

    fn truncate(&mut self, len: usize) {
        if let Some(cut) = self.marks.get(len) {
            self.text.truncate(cut.begin);
            self.marks.truncate(len);
        }
    }

    fn pop(&mut self) {
        self.truncate(self.len().saturating_sub(1));
    }

    /// The token `back` places before the end; 0 is the last one.
    fn from_end(&self, back: usize) -> Option<Rendered<'_>> {
        let mark = self.marks[..self.len().checked_sub(back)?].last()?;
        Some(Rendered { kind: mark.kind, literal: &self.text[mark.literal.0..mark.literal.1] })
    }

    /// The last `N` tokens, when there are as many.
    fn tail<const N: usize>(&self) -> Option<[Rendered<'_>; N]> {
        let marks = self.marks.last_chunk::<N>()?;
        Some(marks.map(|mark| Rendered { kind: mark.kind, literal: &self.text[mark.literal.0..mark.literal.1] }))
    }
}

impl Rendered<'_> {
    fn is_generic(&self) -> bool {
        matches!(self.kind, Kind::Generic | Kind::GenericList)
    }
}

struct Normalizer<'a> {
    sql: &'a str,
    lexer: Lexer<'a>,
    keep_hint: bool,
    tokens: RenderedTokens,
}

impl<'a> Normalizer<'a> {
    fn new(sql: &'a str, keep_hint: bool) -> Self {
        let mut lexer = if keep_hint {
            Lexer::new(sql).with_keep_hint()
        } else {
            Lexer::new(sql)
        }
        .with_scan_only();
        // `NewScanner` leaves window-function keyword recognition disabled;
        // the parser enables it separately, while the digester does not.
        lexer.set_support_window_func(false);
        Self {
            sql,
            lexer,
            keep_hint,
            tokens: RenderedTokens::with_capacity_for(sql),
        }
    }

    fn normalize(
        mut self,
        redact: RedactMode,
        for_binding: bool,
        for_plan_replayer: bool,
    ) -> String {
        loop {
            let source = self.lexer.next_token_borrowed();
            if matches!(source.kind, TokenKind::Invalid | TokenKind::Eof) {
                if !self.is_textless(&source) {
                    break;
                }
                self.tokens.push(&NormalToken {
                    kind: Kind::Other,
                    literal: Cow::Borrowed(""),
                });
                continue;
            }
            if source.offset == self.sql.len()
                || (source.offset + 1 == self.sql.len()
                    && self.sql.as_bytes()[source.offset] == b';')
            {
                break;
            }

            let mut current = self.normal_token(source);
            if !self.keep_hint && self.reduce_optimizer_hint(&mut current) {
                continue;
            }
            self.reduce_literal(&mut current, redact, for_binding, for_plan_replayer);
            if for_plan_replayer {
                self.replace_single_literal_with_in_list(&current);
            } else if for_binding {
                self.reduce_in_list_with_single_literal(&current);
                self.reduce_in_row_list_with_single_literal(&current);
            }
            self.tokens.push(&current);
        }
        self.tokens.text
    }

    /// Whether Go's scanner reads this token as one without text rather than
    /// as `invalid` or the end of the text: an unclosed comment
    /// (`startWithSlash`), or `@@` without a name (`startWithAt`).
    fn is_textless(&self, token: &BorrowedToken<'a>) -> bool {
        let raw = &self.sql[token.offset..token.end_offset];
        self.sql[token.offset..].starts_with("/*") || raw.starts_with("@@") && !raw.contains(['\'', '"', '`'])
    }

    fn normal_token(&self, token: BorrowedToken<'a>) -> NormalToken<'a> {
        let raw = &self.sql[token.offset..token.end_offset];
        let kind = match token.kind {
            TokenKind::Ident if raw.starts_with('`') || raw.starts_with('"') => Kind::QuotedIdent,
            TokenKind::Ident => Kind::Ident,
            TokenKind::CharsetIntroducer => Kind::Charset,
            TokenKind::Str => Kind::String,
            TokenKind::IntLit => Kind::Integer,
            TokenKind::FloatLit | TokenKind::DecLit | TokenKind::HexLit => Kind::Number,
            TokenKind::BitLit => Kind::Bit,
            TokenKind::UserVar => Kind::UserVar,
            // Go identifies bare NULL as a keyword after the marker reducer.
            TokenKind::Keyword if raw.eq_ignore_ascii_case("null") => Kind::Ident,
            TokenKind::Keyword if raw == r"\N" => Kind::NullLiteral,
            // The one function name Go's digester leaves an identifier.
            TokenKind::BuiltinFunc if token.keyword == tidb_lexer::kw::FTS_MATCH_WORD => Kind::Ident,
            TokenKind::Keyword | TokenKind::BuiltinFunc => Kind::Keyword,
            TokenKind::HintComment => Kind::Hint,
            TokenKind::Op if token.text == "?" => Kind::Param,
            _ => Kind::Other,
        };
        // A keyword's lowercase spelling is the lexer's shared one; only
        // other text is lowercased (and copied) when it has capitals.
        if kind == Kind::Keyword && !token.keyword.is_none() {
            return NormalToken { kind, literal: Cow::Borrowed(token.keyword.lower()) };
        }
        let literal = match kind {
            Kind::String => string_literal(raw),
            Kind::UserVar => variable_literal(raw),
            Kind::NullLiteral => Cow::Borrowed(raw),
            // Go's scanner gives `->` and `->>` (`juss`, `jss`) no text.
            Kind::Other if raw.starts_with("->") => Cow::Borrowed(""),
            _ => token.text,
        };
        let literal = match (kind, &literal) {
            (Kind::Keyword, Cow::Borrowed(text)) => tidb_lexer::keyword_lowercase(text)
                .map_or_else(|| lowercase(literal), Cow::Borrowed),
            _ => lowercase(literal),
        };
        NormalToken { kind, literal }
    }

    fn reduce_optimizer_hint(&mut self, token: &mut NormalToken<'a>) -> bool {
        if token.kind == Kind::Hint {
            return true;
        }
        if token.literal == "index"
            && self
                .tokens
                .from_end(0)
                .is_some_and(|last| matches!(last.literal, "force" | "use" | "ignore"))
        {
            loop {
                let next = self.lexer.next_token_borrowed();
                if matches!(next.kind, TokenKind::Invalid | TokenKind::Eof) && !self.is_textless(&next) {
                    break;
                }
                let ends_hint = if next.kind == TokenKind::Str {
                    string_literal(&next.text) == ")"
                } else {
                    next.text == ")"
                };
                if ends_hint {
                    self.tokens.pop();
                    return true;
                }
            }
            return false;
        }
        if token.literal == "straight_join" {
            token.literal = Cow::Borrowed("join");
        }
        false
    }

    fn reduce_literal(
        &mut self,
        token: &mut NormalToken<'a>,
        redact: RedactMode,
        for_binding: bool,
        for_plan_replayer: bool,
    ) {
        if !self.is_literal(token) {
            return;
        }
        if redact == RedactMode::Marker && !for_binding && !for_plan_replayer {
            if matches!(token.literal.as_ref(), "?" | "*") {
                return;
            }
            token.literal = Cow::Owned(mark_literal(&token.literal));
            return;
        }
        if token.literal == "*" {
            if self.tokens.from_end(0).is_some_and(|last| last.literal == "(") {
                *token = NormalToken::generic();
            }
            return;
        }
        if matches!(token.kind, Kind::Number | Kind::Integer) && self.is_prefixed_by_unary() {
            self.tokens.pop();
        }
        if self.is_generic_list() {
            self.tokens.truncate(self.tokens.len() - 2);
            *token = NormalToken::generic_list();
            return;
        }
        if let Some(to_pop) = self.generic_list_with_charset() {
            self.tokens.truncate(self.tokens.len() - to_pop);
            *token = NormalToken::generic_list();
            return;
        }
        if self.is_generic_lists() {
            self.tokens.truncate(self.tokens.len() - 4);
            *token = NormalToken::generic_list();
            return;
        }
        if for_binding && self.is_generic_row_lists_with_in() {
            self.tokens.truncate(self.tokens.len() - 5);
            *token = NormalToken::generic_list();
            return;
        }
        if token.kind == Kind::Integer && self.is_order_or_group_by() {
            return;
        }
        *token = NormalToken::generic();
    }

    fn is_literal(&self, token: &NormalToken<'_>) -> bool {
        matches!(
            token.kind,
            Kind::Number
                | Kind::Integer
                | Kind::String
                | Kind::Bit
                | Kind::Param
                | Kind::NullLiteral
        ) || token.literal == "*"
            || (token.kind == Kind::Ident && token.literal == "null")
    }

    fn is_prefixed_by_unary(&self) -> bool {
        if !self.tokens.from_end(0).is_some_and(|last| matches!(last.literal, "-" | "+")) {
            return false;
        }
        self.tokens.from_end(1).is_none_or(|before| {
            matches!(
                before.literal,
                "(" | "," | "+" | "-" | ">=" | "is" | "<=" | "=" | "<" | ">" | "select"
            )
        })
    }

    fn is_generic_list(&self) -> bool {
        self.tokens.tail().is_some_and(|[value, comma]| value.is_generic() && comma.literal == ",")
    }

    fn generic_list_with_charset(&self) -> Option<usize> {
        let [before, value, comma, charset] = self.tokens.tail()?;
        (charset.kind == Kind::Charset && value.is_generic() && comma.literal == ",")
            .then_some(3 + usize::from(before.kind == Kind::Charset))
    }

    fn is_generic_lists(&self) -> bool {
        self.tokens.tail().is_some_and(|[value, close, comma, open]| {
            value.is_generic() && close.literal == ")" && comma.literal == "," && open.literal == "("
        })
    }

    fn is_generic_row_lists_with_in(&self) -> bool {
        self.tokens.tail().is_some_and(|[a, b, c, d, value, e, f, g, h]| {
            [a, b, c, d].map(|token| token.literal) == ["in", "(", "row", "("]
                && value.is_generic()
                && [e, f, g, h].map(|token| token.literal) == [")", ",", "row", "("]
        })
    }

    fn replace_single_literal_with_in_list(&mut self, current: &NormalToken<'_>) {
        if current.literal == ")"
            && self.tokens.tail().is_some_and(|tail: [_; 5]| {
                tail.map(|token| token.literal) == ["in", "(", ".", ".", "."]
            })
        {
            self.tokens.truncate(self.tokens.len() - 3);
            self.tokens.push(&NormalToken::generic());
        }
    }

    fn reduce_in_list_with_single_literal(&mut self, current: &NormalToken<'_>) {
        if current.literal == ")"
            && self.tokens.tail().is_some_and(|[name, open, value]| {
                name.literal == "in" && open.literal == "(" && value.kind == Kind::Generic
            })
        {
            self.tokens.pop();
            self.tokens.push(&NormalToken::generic_list());
        }
    }

    fn reduce_in_row_list_with_single_literal(&mut self, current: &NormalToken<'_>) {
        if current.literal == ")"
            && self.tokens.tail().is_some_and(|[a, b, c, d, value, close]| {
                [a, b, c, d].map(|token| token.literal) == ["in", "(", "row", "("]
                    && value.is_generic()
                    && close.literal == ")"
            })
        {
            self.tokens.truncate(self.tokens.len() - 4);
            self.tokens.push(&NormalToken::generic_list());
        }
    }

    fn is_order_or_group_by(&self) -> bool {
        let is = |back, literals: &[&str]| {
            self.tokens.from_end(back).is_some_and(|token| literals.contains(&token.literal))
        };
        // Over the `column,` pairs before this one, and one `(`, to `by`.
        let mut back = 0;
        while self.tokens.from_end(back + 1).is_some() && is(back, &[","]) {
            back += 2;
        }
        let by = back + usize::from(is(back, &["("]));
        is(by, &["by"]) && is(by + 1, &["order", "group"])
    }
}

fn lowercase(text: Cow<'_, str>) -> Cow<'_, str> {
    if !text.is_ascii() {
        return Cow::Owned(tidb_mysql::to_lowercase(&text));
    }
    if text.bytes().any(|byte| byte.is_ascii_uppercase()) {
        let mut text = text;
        text.to_mut().make_ascii_lowercase();
        return text;
    }
    text
}

/// Go scanString passes the unescaped value to the digester.
fn string_literal(raw: &str) -> Cow<'_, str> {
    let inner = &raw[1..raw.len() - 1];
    if !inner.as_bytes().contains(&raw.as_bytes()[0]) && !inner.as_bytes().contains(&b'\\') {
        return Cow::Borrowed(inner);
    }
    Cow::Owned(
        String::from_utf8(decode_quoted_string(
            raw,
            false,
            tidb_charset::Encoding::Utf8,
        ))
        .expect("decoding a UTF-8 SQL literal preserves UTF-8"),
    )
}

/// Go startWithAt drops quotes around the variable's name.
fn variable_literal(raw: &str) -> Cow<'_, str> {
    let Some(start) = raw.find(['`', '"', '\'']) else {
        return Cow::Borrowed(raw);
    };
    let suffix = &raw[start..];
    let name = if suffix.starts_with('`') {
        tidb_lexer::unquote_backticks(suffix, tidb_charset::Encoding::Utf8)
    } else {
        string_literal(suffix)
    };
    let mut decoded = String::with_capacity(start + name.len());
    decoded.push_str(&raw[..start]);
    decoded.push_str(&name);
    Cow::Owned(decoded)
}

fn mark_literal(value: &str) -> String {
    let mut marked = String::with_capacity(value.len() + "‹›".len());
    marked.push('‹');
    let mut start = 0;
    for (index, marker) in value.match_indices(['‹', '›']) {
        let end = index + marker.len();
        marked.push_str(&value[start..end]);
        marked.push_str(marker);
        start = end;
    }
    marked.push_str(&value[start..]);
    marked.push('›');
    marked
}
