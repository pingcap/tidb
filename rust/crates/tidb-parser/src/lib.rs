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

//! TiDB SQL parser.
//!
//! Parses TiDB SQL into typed [`tidb_ast`] nodes and restores canonical SQL.
//! The public entry points preserve statement boundaries, SQL modes, byte
//! offsets, source text, and recoverable diagnostics. Digest and optimizer-
//! hint parsing share the same lexer and parser authorities.
//!
//! Grammar implementations are split by source domain. This file owns the
//! shared parser state, token-cursor primitives, public [`parse`] and
//! [`parse_multi`] entry points, and source-ordered statement dispatch.
//! Tests mirror those domains under `src/tests/`.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;
use tidb_lexer::kw;
mod admin;
mod analyze;
pub mod parser_errors;
pub mod arena;
pub mod auth;
mod binding;
mod brie;
mod cast;
mod ddl;
mod digest;
mod dml;
pub mod duration;
mod expr;
mod flush;
mod load_data;
mod masking;
mod misc;
mod mview;
mod placement;
mod prec;
mod privilege;
mod procedure;
mod query_watch;
mod resource_group;
mod select;
mod sequence;
mod set;
mod show;
mod statement;
mod traffic;
mod user;
pub mod util_parser;

use std::any::Any;
use std::borrow::Cow;
use std::cell::{Cell, OnceCell};

use tidb_ast::{
    AdminStmt, ExplainForStmt, ExplainStmt, ExplainTarget, Expr,
    PlanReplayerStmt, PlanReplayerTarget, StatsLockStmt, StatsLockTable, Stmt, Visitable, Visitor,
};

#[allow(deprecated)]
pub use digest::{
    digest_hash, digest_normalized, normalize, normalize_digest, normalize_digest_for_binding,
    normalize_for_binding, normalize_keep_hint, Digest, RedactMode,
};
pub use duration::{parse_config_duration, ConfigDurationError};
pub use select::{parse_hint, HintDiagnostic, HintParseResult};

/// One parsed statement plus recoverable diagnostics emitted while parsing it.
#[derive(Debug, Clone, PartialEq)]
pub struct ParseOutput {
    /// Parsed AST node.
    pub statement: Stmt,
    /// Recoverable parser diagnostics, in source order.
    pub warnings: Vec<HintDiagnostic>,
}

/// One Go `parser.ParseParam` value.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParseParam {
    /// Go `parser.CharsetConnection`.
    CharsetConnection(String),
    /// Go `parser.CollationConnection`.
    CollationConnection(String),
    /// Go `parser.CharsetClient`.
    CharsetClient(String),
}
use tidb_charset::{Encoding, TransformOp};
use tidb_hack::raw_bytes;
use tidb_lexer::SqlMode;
use tidb_lexer::{
    is_reserved, BorrowedToken, Lexer, TokenKind,
};

/// A parse failure with a human-readable reason and the byte offset at which it
/// occurred.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseError {
    /// A description of what went wrong.
    pub message: String,
    /// The byte offset immediately after the unexpected token, matching the
    /// Go parser's yacc-compatible column boundary.
    pub offset: usize,
    /// Byte offset where Go's `near` excerpt begins.
    pub near_offset: usize,
    /// Go's parser raises SOME refusals through classed terrors rather than
    /// yacc's 1064 — `ast.ErrNoParts` is `[ddl:1504]` straight from the
    /// grammar action. This is that Go definition (class and code); `None` is
    /// the ordinary 1064 syntax error.
    pub terror: Option<&'static tidb_terror::TerrorError>,
    /// What Go writes for this refusal.
    pub text: ErrorText,
}

/// What Go writes for a refusal that carries no terror.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorText {
    /// The position and the `near "..."` excerpt.
    Near,
    /// `yylex.Errorf(msg)`: the message right after the excerpt.
    NearThenMessage,
    /// `yylex.AppendError(err)` of a plain error: the message alone.
    Message,
}

impl ParseError {
    /// The MySQL error number of [`Self::terror`], `None` for the ordinary
    /// 1064 syntax error.
    #[must_use]
    pub fn errno(&self) -> Option<u16> {
        self.terror
            .and_then(|terror| u16::try_from(terror.code().value()).ok())
    }

    /// Renders the parser diagnostic using Go TiDB's observable error format.
    /// Semantic errors already carry their `[class:code]` prefix; ordinary
    /// grammar failures use the source location and remaining SQL excerpt.
    pub fn compatibility_message(&self, sql: &str) -> String {
        if self.message.starts_with('[') {
            return self.message.clone();
        }
        // A grammar-action terror keeps its bare message (the wire text) and
        // its Go definition; `terror.Error.Error()` renders `[class:code]msg`.
        if let Some(terror) = self.terror {
            return format!("[{}]{}", terror.rfc_code(), self.message);
        }
        if self.text == ErrorText::Message {
            return self.message.clone();
        }
        let near_offset = self.near_offset.min(sql.len());
        let offset = self.offset.min(sql.len());
        // Go's scanner quotes a comment that never ends this way.
        let rest = &sql[near_offset..];
        if rest.starts_with("/*") && !rest.contains("*/") {
            let comment_line = sql.as_bytes()[..near_offset]
                .iter()
                .filter(|byte| **byte == b'\n')
                .count()
                + 1;
            return format!("near '{}' at line {comment_line}", &sql[near_offset..]);
        }
        let (line, column) = go_line_column(sql, offset);
        let (near, total) = near_excerpt(sql, near_offset);
        // Go's `Scanner.Errorf(format)` writes a grammar action's message
        // right after the excerpt: `near "..."msg `.
        let message = if self.text == ErrorText::NearThenMessage { self.message.as_str() } else { "" };
        format!(
            "line {line} column {column} near \"{near}\"{message} {total}"
        )
    }
}

/// Go `HandParser.calcLineCol`: the yacc reader's position after `limit`
/// bytes, counting a newline as the first column of its new line.
fn go_line_column(source: &str, limit: usize) -> (usize, usize) {
    advance_line_column((1, 0), source, limit)
}

/// The position after `limit` bytes of a text that starts at `start`.
fn advance_line_column(start: (usize, usize), source: &str, limit: usize) -> (usize, usize) {
    let (mut line, mut column) = start;
    // The client's bytes, of which a `raw_bytes` escape character is one.
    let source = raw_bytes::str_to_bytes(source.get(..limit).unwrap_or(source));
    for byte in source.iter() {
        if *byte == b'\n' {
            line += 1;
            column = 0;
        }
        column += 1;
    }
    (line, column)
}

/// What Go's `Scanner.Errorf` quotes from `offset` on: at most 2048 bytes, and
/// for a longer rest its length.
fn near_excerpt(source: &str, offset: usize) -> (&str, String) {
    let rest = &source[offset.min(source.len())..];
    if rest.len() <= 2048 {
        return (rest, String::new());
    }
    let mut end = 2048;
    while !rest.is_char_boundary(end) {
        end -= 1;
    }
    (&rest[..end], format!("(total length {})", rest.len()))
}

type PResult<T> = Result<T, ParseError>;

/// A string literal Go's `Scanner.convert2Connection` could not decode from
/// the client encoding.
struct LiteralConversionError {
    /// The decode's first invalid group (`ErrInvalidCharacterString`).
    error: tidb_charset::EncodingError,
    /// Whether the scanner refuses the literal (strict `sql_mode`, client
    /// and connection encodings the same) instead of warning.
    refused: bool,
}

/// Parses a single SQL statement (with an optional trailing `;`).
pub fn parse(sql: &str) -> PResult<Stmt> {
    parse_with_mariadb(sql, false)
}

/// Parses one statement without discarding recoverable parser warnings.
pub fn parse_with_warnings(sql: &str) -> PResult<ParseOutput> {
    let mut parser = Parser::new_with_configuration(sql, false, SqlMode::default());
    let statement = parse_one_with_parser(sql, &mut parser)?;
    Ok(ParseOutput {
        statement,
        warnings: std::mem::take(&mut parser.warnings),
    })
}

/// [`parse_with_warnings`] under the SESSION's SQL mode.
pub fn parse_with_sql_mode_and_warnings(sql: &str, sql_mode: SqlMode) -> PResult<ParseOutput> {
    let mut parser = Parser::new_with_configuration(sql, false, sql_mode);
    let statement = parse_one_with_parser(sql, &mut parser)?;
    Ok(ParseOutput {
        statement,
        warnings: std::mem::take(&mut parser.warnings),
    })
}

/// [`parse_with_sql_mode_and_warnings`] under a session's [`ParserConfig`].
pub fn parse_with_sql_mode_config_and_warnings(
    sql: &str,
    sql_mode: SqlMode,
    config: ParserConfig,
) -> PResult<ParseOutput> {
    let mut parser = Parser::new_with_parser_config(sql, sql_mode, config);
    let statement = parse_one_with_parser(sql, &mut parser)?;
    Ok(ParseOutput {
        statement,
        warnings: std::mem::take(&mut parser.warnings),
    })
}

/// Parses one statement with connection charset/collation metadata without
/// discarding recoverable parser warnings.
pub fn parse_with_connection_and_warnings(
    sql: &str,
    charset: &str,
    collation: &str,
) -> PResult<ParseOutput> {
    let mut parser =
        Parser::new_with_full_configuration(sql, false, SqlMode::default(), charset, collation);
    let statement = parse_one_with_parser(sql, &mut parser)?;
    Ok(ParseOutput {
        statement,
        warnings: std::mem::take(&mut parser.warnings),
    })
}

/// Parses one statement with the same MariaDB compatibility switch as Go's
/// parser configuration. The default [`parse`] API remains MySQL/TiDB-strict;
/// callers must opt in before `AS ROW START|END` becomes grammar.
pub fn parse_with_mariadb(sql: &str, enable_mariadb: bool) -> PResult<Stmt> {
    parse_with_configuration(sql, enable_mariadb, SqlMode::default())
}

/// Parses one statement under the scanner SQL-mode flags owned by the Rust
/// lexer. This is the direct counterpart of Go `Parser.SetSQLMode` for the
/// currently transcreated mode surface.
pub fn parse_with_sql_mode(sql: &str, sql_mode: SqlMode) -> PResult<Stmt> {
    parse_with_configuration(sql, false, sql_mode)
}

/// Go `parser.New()`, `SetSQLMode(sql_mode)`, then `ParseOneStmt(sql,
/// charset, collation)`.
pub fn parse_with_sql_mode_and_connection(sql: &str, sql_mode: SqlMode, charset: &str, collation: &str) -> PResult<Stmt> {
    parse_with_full_configuration(sql, false, sql_mode, charset, collation)
}

/// Parses one statement with Go's connection charset/collation metadata.
pub fn parse_with_connection(sql: &str, charset: &str, collation: &str) -> PResult<Stmt> {
    parse_with_full_configuration(sql, false, SqlMode::default(), charset, collation)
}

/// Parses one statement with Go's `Parser.EnableWindowFunc` scanner switch.
pub fn parse_with_window_functions(sql: &str, enabled: bool) -> PResult<Stmt> {
    let mut parser = Parser::new_with_all_configuration(
        sql,
        false,
        SqlMode::default(),
        tidb_mysql::DefaultCharset,
        tidb_mysql::DefaultCollationName,
        enabled,
        ParserConfig::default(),
    );
    parse_one_with_parser(sql, &mut parser)
}

/// Go `parser.ParserConfig`: the per-session switches
/// `Parser.SetParserConfig` applies, which a session builds from its variables
/// (`SessionVars.BuildParserConfig`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ParserConfig {
    /// Go `EnableWindowFunction` (`tidb_enable_window_function`): whether the
    /// scanner reads window-function names as keywords.
    pub enable_window_function: bool,
    /// Go `EnableStrictDoubleTypeCheck`
    /// (`tidb_enable_strict_double_type_check`): whether `DOUBLE(M)` without a
    /// scale is a syntax error.
    pub enable_strict_double_type_check: bool,
    /// Go `parser.CharsetClient` (`SessionVars.GetParseParams` passes
    /// `@@character_set_client`): the scanner's `client` encoding, which its
    /// literal conversions read the SQL bytes in.
    pub charset_client: Encoding,
    /// The scanner half of Go `parser.CharsetConnection`
    /// (`@@character_set_connection`): the scanner's `connection` encoding,
    /// which string literals are converted to.
    pub charset_connection: Encoding,
}

impl Default for ParserConfig {
    /// Go `parser.New`: both switches on, and `Scanner.reset`'s
    /// `charset.FindEncoding(mysql.DefaultCharset)` for both encodings.
    fn default() -> Self {
        Self {
            enable_window_function: true,
            enable_strict_double_type_check: true,
            charset_client: tidb_charset::find_encoding(tidb_mysql::DefaultCharset),
            charset_connection: tidb_charset::find_encoding(tidb_mysql::DefaultCharset),
        }
    }
}

/// Parses one statement under a session's SQL mode and parser configuration:
/// Go `Parser.SetSQLMode` and `Parser.SetParserConfig` before `ParseOneStmt`.
pub fn parse_with_sql_mode_and_config(
    sql: &str,
    sql_mode: SqlMode,
    config: ParserConfig,
) -> PResult<Stmt> {
    let mut parser = Parser::new_with_parser_config(sql, sql_mode, config);
    parse_one_with_parser(sql, &mut parser)
}

/// [`parse_with_sql_mode_and_config`] for a text of several statements.
pub fn parse_multi_with_sql_mode_and_config(
    sql: &str,
    sql_mode: SqlMode,
    config: ParserConfig,
) -> PResult<Vec<Stmt>> {
    let mut parser = Parser::new_with_parser_config(sql, sql_mode, config);
    parse_multi_with_parser(sql, &mut parser)
}

/// Go `parser.New()`, `SetParserConfig(config)`, then `ParseOneStmt(sql,
/// charset, collation)`: the new parser's own `ModeNone` SQL mode and default
/// scanner encodings, the session's switches, and string literals typed with
/// `charset`/`collation`. `BuildDataSourceFromView` parses a stored view body
/// this way, with the session's `GetCharsetInfo()`.
pub fn parse_with_config_and_connection(
    sql: &str,
    config: ParserConfig,
    charset: &str,
    collation: &str,
) -> PResult<Stmt> {
    let encodings = ParserConfig {
        charset_client: ParserConfig::default().charset_client,
        charset_connection: ParserConfig::default().charset_connection,
        ..config
    };
    let mut parser = Parser::new_with_all_configuration(
        sql,
        false,
        SqlMode::default(),
        charset,
        collation,
        config.enable_window_function,
        encodings,
    );
    parser.strict_double_type_check = config.enable_strict_double_type_check;
    parse_one_with_parser(sql, &mut parser)
}

/// Go `parser.New()`, `SetParserConfig(config)`, `SetSQLMode(sql_mode)`,
/// then `ParseOneStmt(sql, charset, collation)`.
pub fn parse_with_sql_mode_config_and_connection(
    sql: &str,
    sql_mode: SqlMode,
    config: ParserConfig,
    charset: &str,
    collation: &str,
) -> PResult<Stmt> {
    let encodings = ParserConfig {
        charset_client: ParserConfig::default().charset_client,
        charset_connection: ParserConfig::default().charset_connection,
        ..config
    };
    let mut parser = Parser::new_with_all_configuration(
        sql,
        false,
        sql_mode,
        charset,
        collation,
        config.enable_window_function,
        encodings,
    );
    parser.strict_double_type_check = config.enable_strict_double_type_check;
    parse_one_with_parser(sql, &mut parser)
}

/// Parses one statement with Go's `Parser.SetStrictDoubleTypeCheck` switch.
/// The ordinary [`parse`] entry point keeps TiDB's strict default.
pub fn parse_with_strict_double_type_check(sql: &str, enabled: bool) -> PResult<Stmt> {
    let mut parser = Parser::new_with_configuration(sql, false, SqlMode::default());
    parser.strict_double_type_check = enabled;
    parse_one_with_parser(sql, &mut parser)
}

fn parse_with_configuration(sql: &str, enable_mariadb: bool, sql_mode: SqlMode) -> PResult<Stmt> {
    parse_with_full_configuration(
        sql,
        enable_mariadb,
        sql_mode,
        tidb_mysql::DefaultCharset,
        tidb_mysql::DefaultCollationName,
    )
}

fn parse_with_full_configuration(
    sql: &str,
    enable_mariadb: bool,
    sql_mode: SqlMode,
    charset: &str,
    collation: &str,
) -> PResult<Stmt> {
    let mut p =
        Parser::new_with_full_configuration(sql, enable_mariadb, sql_mode, charset, collation);
    parse_one_with_parser(sql, &mut p)
}

fn parse_one_with_parser(sql: &str, p: &mut Parser) -> PResult<Stmt> {
    let result = parse_one_with_parser_grammar(sql, p);
    p.with_scanner_error(result)
}

fn parse_one_with_parser_grammar(sql: &str, p: &mut Parser) -> PResult<Stmt> {
    if let Some(error) = &p.paren_depth_error {
        return Err(error.clone());
    }
    if let Some(error) = &p.recursive_ast_depth_error {
        return Err(error.clone());
    }
    let start = p.peek().offset;
    let mut stmt = p.parse_statement()?;
    let mut saw_semicolon = p.is_op(";");
    let end = if saw_semicolon {
        p.bump().end_offset
    } else {
        p.peek().offset
    };
    if end > start {
        let (encoding, text) = p.source_text(&sql[start..end]);
        stmt.set_text(encoding, text);
    }
    let (checked_stmt, depth_exceeded) =
        ast_depth_exceeded(stmt, p.toks.len() > LARGE_AST_VISIT_TOKEN_THRESHOLD);
    if depth_exceeded {
        return Err(ast_depth_error(p));
    }
    let stmt = checked_stmt.expect("a non-over-depth AST is retained by the depth checker");
    p.skip_semicolons();
    if !p.at_eof() {
        // go's parser parses the WHOLE input as a statement list: the
        // trailing statements are parsed too, and the first failing one's
        // own error surfaces with its anchor (oracle: `SELECT 1; BOGUS
        // STATEMENT;` errors at column 5 near "BOGUS STATEMENT", inside the
        // trailing statement -- not at its start).
        loop {
            p.skip_semicolons();
            if p.at_eof() {
                break;
            }
            // go's statement list grammar separates statements with `;`:
            // a further statement without the separator is a syntax error AT
            // its first token (oracle: `SELECT 1 SELECT 2` errors 1064 near
            // "SELECT 2" -- go's yacc cannot reduce a second statement
            // without the `;`, and the first statement's own shape checks
            // must not preempt the parse error). The reason matches
            // `parse_multi_with_parser`'s: a token the first statement left
            // unconsumed (Go `parseInfixExpr`'s predicate latch stops at the
            // second LIKE of `'a' LIKE 'b' LIKE 'c'`) is a syntax error that
            // carries a message, as Go's does.
            if !saw_semicolon {
                return Err(p.err_here("expected ';' between statements"));
            }
            p.parse_statement()?;
            saw_semicolon = p.is_op(";");
        }
        // Go ParseOneStmt validates all trailing statements before checking
        // list cardinality. Never silently discard a valid second statement.
        return Err(ParseError {
            message: "You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use".to_owned(),
            offset: p.peek().end_offset,
            near_offset: p.peek().offset,
            terror: Some(&crate::parser_errors::ERR_SYNTAX),
            text: ErrorText::Near,
        });
    }
    Ok(stmt)
}

/// Parses every SQL statement in `sql`, preserving the source parser's
/// semicolon boundary.
///
/// TiDB's Go `Parser.Parse` API returns a slice because mysqltest inputs may
/// contain several statements on one physical line. The ordinary [`parse`]
/// entrypoint intentionally remains the strict one-statement API used by
/// callers that expect one AST node; this companion returns the complete
/// sequence instead of silently dropping trailing statements. Empty input and
/// runs containing only semicolons produce an empty vector, matching Go's
/// parser result for those inputs.
pub fn parse_multi(sql: &str) -> PResult<Vec<Stmt>> {
    parse_multi_with_mariadb(sql, false)
}

/// Multi-statement parser with the same MariaDB compatibility switch as
/// [`parse_with_mariadb`].
pub fn parse_multi_with_mariadb(sql: &str, enable_mariadb: bool) -> PResult<Vec<Stmt>> {
    parse_multi_with_configuration(sql, enable_mariadb, SqlMode::default())
}

/// Parses multiple statements under the scanner SQL-mode flags owned by the
/// Rust lexer.
pub fn parse_multi_with_sql_mode(sql: &str, sql_mode: SqlMode) -> PResult<Vec<Stmt>> {
    parse_multi_with_configuration(sql, false, sql_mode)
}

/// Parses all statements with connection charset/collation metadata and
/// returns recoverable parser warnings in source order.
pub fn parse_multi_with_connection_and_warnings(
    sql: &str,
    charset: &str,
    collation: &str,
) -> PResult<(Vec<Stmt>, Vec<HintDiagnostic>)> {
    let mut parser =
        Parser::new_with_full_configuration(sql, false, SqlMode::default(), charset, collation);
    let statements = parse_multi_with_parser(sql, &mut parser)?;
    Ok((statements, std::mem::take(&mut parser.warnings)))
}

/// Whether `sql` provably holds EXACTLY ONE statement, decided without a
/// parse.
///
/// Go parses the COM_QUERY text once (`pkg/server/conn.go` feeds
/// `ParseMultiStmt`'s ASTs straight to execution). This tier re-parses each
/// statement's source text, so the multi-statement admission pass doubles the
/// lexing+parse cost of the overwhelmingly common single-statement text. A
/// statement delimiter can only separate statements when it stands OUTSIDE
/// quotes and comments, BETWEEN two token runs -- leading and trailing
/// delimiters are inert (`;; SELECT 1 ;` parses to ONE statement) -- so this
/// scanner answers "one statement" exactly when no such separating delimiter
/// exists AND at least one token byte exists (comment-only or empty texts are
/// the ZERO-statement answer, which admission must still see).
///
/// The scan is deliberately conservative -- any shape it does not model
/// (escapes inside strings, a `;` inside any comment) answers `false`, and
/// the caller falls back to the full admission parse, so the two paths cannot
/// disagree about a text either one accepts.
#[must_use]
pub fn is_sole_statement(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    // Leading and trailing delimiters are inert (`;; SELECT 1 ;` parses to
    // ONE statement); only a delimiter BETWEEN two token runs splits.
    let mut saw_token = false;
    let mut delimited_after_token = false;
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' | b'"' | b'`' => {
                if delimited_after_token {
                    return false;
                }
                let quote = bytes[i];
                i += 1;
                let mut closed = false;
                while i < bytes.len() {
                    if bytes[i] == b'\\' {
                        // Escape handling inside strings is sql-mode
                        // dependent (`NO_BACKSLASH_ESCAPES`); decline.
                        return false;
                    }
                    if bytes[i] == 0xF4 && bytes.get(i + 1) == Some(&0x8F) {
                        // A `raw_bytes` escape: a GBK/GB18030 character may
                        // end in a quote byte (`skipRune`); decline.
                        return false;
                    }
                    if bytes[i] == quote {
                        // A doubled quote is the literal itself.
                        if quote != b'`' && bytes.get(i + 1) == Some(&quote) {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        closed = true;
                        break;
                    }
                    i += 1;
                }
                if !closed {
                    // Unterminated literal: no delimiter can follow what the
                    // lexer itself will end at the input's edge.
                    return saw_token;
                }
                saw_token = true;
            }
            b';' => {
                if saw_token {
                    delimited_after_token = true;
                }
                i += 1;
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                // Executable comments (`/*!...*/`, `/*T!...*/`, `/*M!...*/`)
                // emit live SQL tokens (and may contain delimiters or strings)
                // depending on version/feature flags; decline the fast path
                // so the full parser splits them accurately.
                let is_executable = bytes.get(i + 2) == Some(&b'!')
                    || (matches!(bytes.get(i + 2), Some(b'T' | b'M'))
                        && bytes.get(i + 3) == Some(&b'!'));
                if is_executable {
                    return false;
                }
                let mut j = i + 2;
                while j + 1 < bytes.len() && !(bytes[j] == b'*' && bytes[j + 1] == b'/') {
                    j += 1;
                }
                i = if j + 1 < bytes.len() {
                    j + 2
                } else {
                    bytes.len()
                };
            }
            b'-' if bytes.get(i + 1) == Some(&b'-')
                && bytes.get(i + 2).is_none_or(u8::is_ascii_whitespace) =>
            {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'#' => {
                i += 1;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            _ => {
                // Whitespace separates tokens; it is neither a token itself
                // nor a statement boundary.
                if !bytes[i].is_ascii_whitespace() {
                    if delimited_after_token {
                        return false;
                    }
                    saw_token = true;
                }
                i += 1;
            }
        }
    }
    saw_token
}

/// Parses SQL bytes using TiDB's `CharsetClient` decoding boundary.
///
/// This covers every client encoding with a dedicated Go parser
/// implementation: UTF-8/UTF8MB4, ASCII, Latin-1, binary, GBK, and GB18030.
/// The connection encoding is Go's default (`utf8mb4`).
pub fn parse_multi_bytes(sql: &[u8], client_charset: &str) -> PResult<Vec<Stmt>> {
    let decoded = decode_client_sql(sql, client_charset)?;
    parse_multi_with_sql_mode_and_config(
        &decoded,
        SqlMode::default(),
        client_charset_config(client_charset),
    )
}

/// Single-statement counterpart of [`parse_multi_bytes`].
pub fn parse_bytes(sql: &[u8], client_charset: &str) -> PResult<Stmt> {
    let decoded = decode_client_sql(sql, client_charset)?;
    parse_with_sql_mode_and_config(
        &decoded,
        SqlMode::default(),
        client_charset_config(client_charset),
    )
}

/// Go `parser.CharsetClient(name)`: `charset.FindEncoding`, whose empty or
/// unknown name is the binary encoding.
fn client_charset_config(client_charset: &str) -> ParserConfig {
    ParserConfig {
        charset_client: tidb_charset::find_encoding(client_charset),
        ..ParserConfig::default()
    }
}

fn decode_client_sql<'a>(
    sql: &'a [u8],
    client_charset: &str,
) -> PResult<std::borrow::Cow<'a, str>> {
    Ok(carry_client_sql(
        sql,
        tidb_charset::find_encoding(client_charset),
    ))
}

/// Carries a client's SQL bytes in the text this parser scans. Go scans the
/// raw bytes whatever the client encoding; here valid UTF-8 stays as is and
/// any other byte is its [`raw_bytes`] escape, for the literal conversions
/// (`convert2Connection`, `convert2System`) to read. A GBK/GB18030 client's
/// every non-ASCII byte is an escape, because the scanner steps over such a
/// character by its source bytes (`reader.skipRune`).
#[must_use]
pub fn carry_client_sql(sql: &[u8], client: Encoding) -> std::borrow::Cow<'_, str> {
    match client {
        Encoding::Gbk | Encoding::Gb18030 => raw_bytes::bytes_to_escaped_str(sql),
        _ => raw_bytes::bytes_to_str(sql),
    }
}

fn parse_multi_with_configuration(
    sql: &str,
    enable_mariadb: bool,
    sql_mode: SqlMode,
) -> PResult<Vec<Stmt>> {
    let mut p = Parser::new_with_configuration(sql, enable_mariadb, sql_mode);
    parse_multi_with_parser(sql, &mut p)
}

fn parse_multi_with_parser(sql: &str, p: &mut Parser) -> PResult<Vec<Stmt>> {
    let result = parse_multi_with_parser_grammar(sql, p);
    p.with_scanner_error(result)
}

fn parse_multi_with_parser_grammar(sql: &str, p: &mut Parser) -> PResult<Vec<Stmt>> {
    if let Some(error) = &p.paren_depth_error {
        return Err(error.clone());
    }
    if let Some(error) = &p.recursive_ast_depth_error {
        return Err(error.clone());
    }
    let mut statements = Vec::new();
    let mut source_boundary = StatementSourceBoundary::default();
    let mut source_start = source_boundary.start(sql, 0);
    while p.is_op(";") {
        source_start = p.bump().end_offset;
    }
    if !p.at_eof() {
        source_start = source_boundary.start(sql, source_start);
    }
    while !p.at_eof() {
        let token_start = p.pos;
        p.reset_param_marker_positions();
        let mut statement = p.parse_statement()?;
        let had_delimiter = p.is_op(";");
        let end = if had_delimiter {
            p.bump().end_offset
        } else {
            p.peek().offset
        };
        if end > source_start {
            let (encoding, text) = p.source_text(&sql[source_start..end]);
            statement.set_text(encoding, text);
        }
        // Use this statement's tokens, including an EOF-equivalent token, just
        // as the single-statement entry point does. A large batch of shallow
        // statements does not need a new large-stack thread for each one.
        let statement_tokens = p.pos - token_start + 1;
        let (checked_statement, depth_exceeded) = ast_depth_exceeded(
            statement,
            statement_tokens > LARGE_AST_VISIT_TOKEN_THRESHOLD,
        );
        if depth_exceeded {
            return Err(ast_depth_error(p));
        }
        let statement =
            checked_statement.expect("a non-over-depth AST is retained by the depth checker");
        statements.push(statement);
        if !had_delimiter && !p.at_eof() {
            return Err(p.err_here("expected ';' between statements"));
        }
        source_start = end;
        while p.is_op(";") {
            source_start = p.bump().end_offset;
        }
        if !p.at_eof() {
            source_start = source_boundary.start(sql, source_start);
        }
    }
    Ok(statements)
}

#[derive(Default)]
struct StatementSourceBoundary {
    scanned: usize,
    last_open: Option<usize>,
    last_close: Option<usize>,
}

impl StatementSourceBoundary {
    fn start(&mut self, sql: &str, base: usize) -> usize {
        debug_assert!(base >= self.scanned);
        let bytes = sql.as_bytes();
        // Retain the previous raw-prefix search semantics, including markers
        // spanning an earlier boundary, but inspect each new byte only once.
        for end in self.scanned + 1..=base {
            if end >= 3 && &bytes[end - 3..end] == b"/*!" {
                self.last_open = Some(end - 3);
            }
            if end >= 2 && &bytes[end - 2..end] == b"*/" {
                self.last_close = Some(end - 2);
            }
        }
        self.scanned = base;
        if self.last_open.is_some_and(|open| self.last_close.is_none_or(|close| open > close)) {
            return base;
        }
        let mut start = base;
        while bytes.get(start).is_some_and(|byte| byte.is_ascii_whitespace()) {
            start += 1;
        }
        start
    }
}

struct Parser<'sql> {
    source: &'sql str,
    toks: Vec<BorrowedToken<'sql>>,
    pos: usize,
    open_paren_run: Cell<(usize, usize)>,
    matching_parens: OnceCell<Vec<usize>>,
    enable_mariadb: bool,
    param_marker_position: usize,
    /// Decoded byte length of the first token in the most recently parsed
    /// adjacent bare-string literal.
    string_projection_offset: Option<usize>,
    connection_charset: &'sql str,
    connection_collation: &'sql str,
    real_as_float: bool,
    /// `NO_BACKSLASH_ESCAPES`: a backslash in a string literal is an
    /// ordinary character, so `Parser::decode_string` leaves it alone.
    /// `sql_mode` ANSI_QUOTES, which the hint scanner heeds too.
    ansi_quotes: bool,
    no_backslash_escapes: bool,
    high_not_precedence: bool,
    ignore_space: bool,
    /// `PIPES_AS_CONCAT`: `||` builds `CONCAT(a, b)` at [`prec::CONCAT`]
    /// instead of a boolean `OR`.
    pipes_as_concat: bool,
    strict_double_type_check: bool,
    /// Go `Scanner.client`: the encoding the SQL bytes are in.
    charset_client: Encoding,
    /// Go `Scanner.connection`: the encoding string literals convert to.
    charset_connection: Encoding,
    /// Go `sqlMode.HasStrictMode()` as the scanner reads it.
    strict_mode: bool,
    warnings: Vec<HintDiagnostic>,
    paren_depth_error: Option<ParseError>,
    recursive_ast_depth_error: Option<ParseError>,
    /// The first error Go's scanner appends (`Scanner.AppendError`): a
    /// string literal `convert2Connection` refuses, with that token's offset.
    /// Go's `ParseSQL` returns it ahead of the grammar's own result.
    scanner_error: Option<(usize, ParseError)>,
}

impl Drop for Parser<'_> {
    fn drop(&mut self) {
        recycle_token_buffer(std::mem::take(&mut self.toks));
    }
}

/// Token buffers kept for reuse are at most this many tokens; a larger one
/// (a huge statement) is freed rather than held by the thread.
const RECYCLED_TOKEN_CAPACITY: usize = 4096;

thread_local! {
    /// One empty token buffer per thread, so a parse reuses the previous
    /// parse's allocation.
    static TOKEN_BUFFER: Cell<Vec<BorrowedToken<'static>>> = const { Cell::new(Vec::new()) };
}

/// The thread's spare token buffer (empty), or a new one. The in-place
/// collect over the empty buffer only re-labels its token lifetime and keeps
/// the allocation.
fn take_token_buffer<'sql>() -> Vec<BorrowedToken<'sql>> {
    TOKEN_BUFFER
        .with(Cell::take)
        .into_iter()
        .map(|_| -> BorrowedToken<'sql> { unreachable!("the spare token buffer is empty") })
        .collect()
}

/// Returns a parser's token buffer, emptied, for the thread's next parse.
fn recycle_token_buffer(mut toks: Vec<BorrowedToken<'_>>) {
    toks.clear();
    if toks.capacity() == 0 || toks.capacity() > RECYCLED_TOKEN_CAPACITY {
        return;
    }
    let spare: Vec<BorrowedToken<'static>> = toks
        .into_iter()
        .map(|_| -> BorrowedToken<'static> { unreachable!("the buffer was cleared") })
        .collect();
    TOKEN_BUFFER.with(|cell| cell.set(spare));
}

/// Bounds user-controlled nesting before recursive parsing can exhaust the
/// parser stack. This is Go's `maxParenthesesDepth` guard.
const MAX_PARENTHESES_DEPTH: usize = 10_000;
const MAX_AST_DEPTH: usize = MAX_PARENTHESES_DEPTH + 64;
const LARGE_AST_VISIT_TOKEN_THRESHOLD: usize = 4_096;

fn parentheses_depth_error(toks: &[BorrowedToken<'_>]) -> Option<ParseError> {
    // The depth never exceeds the number of tokens.
    if toks.len() <= MAX_PARENTHESES_DEPTH {
        return None;
    }
    let mut depth = 0;
    for token in toks {
        if token.kind == TokenKind::Op && token.text == "(" {
            depth += 1;
            if depth > MAX_PARENTHESES_DEPTH {
                return Some(depth_limit_error(
                    format!("parentheses nesting depth exceeds maximum {MAX_PARENTHESES_DEPTH}"),
                    token,
                ));
            }
        } else if token.kind == TokenKind::Op && token.text == ")" && depth > 0 {
            depth -= 1;
        }
    }
    None
}

fn recursive_ast_depth_error(toks: &[BorrowedToken<'_>]) -> Option<ParseError> {
    // Neither depth exceeds the number of tokens.
    if toks.len() <= MAX_AST_DEPTH {
        return None;
    }
    let mut unary_depth = 0;
    let mut case_depth = 0;
    for token in toks {
        let is_unary = (token.kind == TokenKind::Op
            && matches!(token.text.as_ref(), "!" | "+" | "-" | "~"))
            || (token.kind == TokenKind::Keyword && token.text.eq_ignore_ascii_case("NOT"));
        if is_unary {
            unary_depth += 1;
            if unary_depth > MAX_AST_DEPTH {
                return Some(depth_limit_error(
                    format!("AST nesting depth exceeds maximum {MAX_AST_DEPTH}"),
                    token,
                ));
            }
        } else {
            unary_depth = 0;
        }

        if token.kind == TokenKind::Keyword && token.text.eq_ignore_ascii_case("CASE") {
            case_depth += 1;
            if case_depth > MAX_AST_DEPTH {
                return Some(depth_limit_error(
                    format!("AST nesting depth exceeds maximum {MAX_AST_DEPTH}"),
                    token,
                ));
            }
        } else if token.kind == TokenKind::Keyword
            && token.text.eq_ignore_ascii_case("END")
            && case_depth > 0
        {
            case_depth -= 1;
        }
    }
    None
}

struct AstDepthChecker {
    depth: usize,
    exceeded: bool,
}

impl Visitor for AstDepthChecker {
    fn enter(&mut self, _node: &mut dyn Any) -> bool {
        self.depth += 1;
        if self.depth > MAX_AST_DEPTH {
            self.exceeded = true;
            return true;
        }
        false
    }

    fn leave(&mut self, _node: &mut dyn Any) -> bool {
        self.depth = self.depth.saturating_sub(1);
        !self.exceeded
    }
}

fn visit_ast_depth(mut stmt: Stmt) -> (Option<Stmt>, bool) {
    let mut checker = AstDepthChecker {
        depth: 0,
        exceeded: false,
    };
    let _ = stmt.accept(&mut checker);
    if checker.exceeded {
        drop(stmt);
        (None, true)
    } else {
        (Some(stmt), false)
    }
}

fn ast_depth_exceeded(stmt: Stmt, large_stack: bool) -> (Option<Stmt>, bool) {
    if !large_stack {
        return visit_ast_depth(stmt);
    }
    tidb_goruntime::proc::spawn_thread(std::thread::Builder::new()
        .name("tidb-parser-ast-depth".to_owned())
        .stack_size(64 * 1024 * 1024), move || visit_ast_depth(stmt))
        .expect("failed to create AST depth checker thread")
        .join()
        .expect("AST depth checker thread panicked")
}

fn ast_depth_error(p: &Parser) -> ParseError {
    depth_limit_error(format!("AST nesting depth exceeds maximum {MAX_AST_DEPTH}"), p.peek())
}

/// Go `ErrParse.GenWithStackByArgs(message, maxDepth)`: the client reads the
/// limit itself, not the text near `token`.
fn depth_limit_error(message: String, token: &BorrowedToken<'_>) -> ParseError {
    ParseError {
        message,
        offset: token.end_offset,
        near_offset: token.offset,
        terror: Some(&crate::parser_errors::ERR_PARSE),
        text: ErrorText::Near,
    }
}

impl<'sql> Parser<'sql> {
    #[cfg(test)]
    fn new(sql: &'sql str) -> Self {
        Self::new_with_configuration(sql, false, SqlMode::default())
    }

    fn new_with_configuration(sql: &'sql str, enable_mariadb: bool, sql_mode: SqlMode) -> Self {
        Self::new_with_full_configuration(
            sql,
            enable_mariadb,
            sql_mode,
            tidb_mysql::DefaultCharset,
            tidb_mysql::DefaultCollationName,
        )
    }

    fn new_with_full_configuration(
        sql: &'sql str,
        enable_mariadb: bool,
        sql_mode: SqlMode,
        charset: &'sql str,
        collation: &'sql str,
    ) -> Self {
        Self::new_with_all_configuration(
            sql,
            enable_mariadb,
            sql_mode,
            charset,
            collation,
            true,
            ParserConfig::default(),
        )
    }

    fn new_with_parser_config(sql: &'sql str, sql_mode: SqlMode, config: ParserConfig) -> Self {
        let mut parser = Self::new_with_all_configuration(
            sql,
            false,
            sql_mode,
            tidb_mysql::DefaultCharset,
            tidb_mysql::DefaultCollationName,
            config.enable_window_function,
            config,
        );
        parser.strict_double_type_check = config.enable_strict_double_type_check;
        parser
    }

    /// `encodings` supplies the scanner's client and connection encodings
    /// (Go `CharsetClient` and the scanner half of `CharsetConnection`).
    fn new_with_all_configuration(
        sql: &'sql str,
        enable_mariadb: bool,
        sql_mode: SqlMode,
        charset: &'sql str,
        collation: &'sql str,
        support_window_functions: bool,
        encodings: ParserConfig,
    ) -> Self {
        let mut lexer = Lexer::new(sql)
            .with_sql_mode(sql_mode)
            .with_client(encodings.charset_client);
        lexer.set_support_window_func(support_window_functions);
        let (toks, lexer_warnings) = lexer.tokenize_borrowed_into(take_token_buffer());
        let paren_depth_error = parentheses_depth_error(&toks);
        let recursive_ast_depth_error = recursive_ast_depth_error(&toks);
        let mut parser = Parser {
            source: sql,
            toks,
            pos: 0,
            open_paren_run: Cell::new((0, 0)),
            matching_parens: OnceCell::new(),
            enable_mariadb,
            param_marker_position: 0,
            string_projection_offset: None,
            connection_charset: charset,
            connection_collation: collation,
            real_as_float: sql_mode.real_as_float,
            ansi_quotes: sql_mode.ansi_quotes,
            no_backslash_escapes: sql_mode.no_backslash_escapes,
            high_not_precedence: sql_mode.high_not_precedence,
            ignore_space: sql_mode.ignore_space,
            pipes_as_concat: sql_mode.pipes_as_concat,
            strict_double_type_check: true,
            charset_client: encodings.charset_client,
            charset_connection: encodings.charset_connection,
            strict_mode: sql_mode.strict_mode,
            warnings: lexer_warnings
                .into_iter()
                .map(|message| match message.strip_prefix("[parser:8066]") {
                    Some(body) => HintDiagnostic::classed(
                        &crate::parser_errors::ERR_WARN_OPTIMIZER_HINT_WRONG_POS,
                        body,
                    ),
                    None => HintDiagnostic::plain(message),
                })
                .collect(),
            paren_depth_error,
            recursive_ast_depth_error,
            scanner_error: None,
        };
        parser.convert_scanned_literals();
        parser
    }

    /// Decodes a string-literal token under THIS parser's `sql_mode`, then
    /// converts it to the connection encoding as Go's `Scanner.Lex` does for
    /// every `stringLit`. Every string literal in the grammar goes through
    /// here, so `NO_BACKSLASH_ESCAPES` cannot be honored by one production
    /// and dropped by the next.
    fn decode_string(&self, raw: &str) -> String {
        let lit = decode_string_with_mode(raw, self.no_backslash_escapes, self.charset_client);
        self.convert2_connection(lit).0
    }

    /// Go `Scanner.convert2Connection`: a utf8 client's literal keeps its
    /// bytes; any other client's is decoded to UTF-8 (`OpDecodeReplace`) and,
    /// when the connection encoding differs, replaced into it
    /// (`OpReplaceNoErr`: a group the connection cannot hold becomes `?`).
    /// The literal's raw bytes travel as [`raw_bytes`] escapes, so a latin1
    /// client's non-UTF-8 byte reaches a utf8mb4 connection as Go's `?` and a
    /// latin1/binary connection unchanged.
    ///
    /// The decode's first invalid group comes back as the error. Under a
    /// strict `sql_mode` with the client and connection encodings the same,
    /// Go's scanner refuses the literal with it (`invalid` token,
    /// `AppendError`) and the literal stays as scanned; otherwise the error
    /// becomes a warning (`lastErrorAsWarn`) and the replaced literal goes on.
    fn convert2_connection(&self, lit: String) -> (String, Option<LiteralConversionError>) {
        let client = self.charset_client;
        // Every encoding keeps ASCII unchanged.
        if lit.is_ascii() || tidb_mysql::is_utf8_charset(client.name()) {
            return (lit, None);
        }
        let source = raw_bytes::str_to_bytes(&lit);
        let (utf8_lit, error) = client
            .transform(&source, TransformOp::DECODE_REPLACE)
            .into_parts();
        let same_encoding = client.encoding_type() == self.charset_connection.encoding_type();
        let error = error.map(|error| LiteralConversionError {
            error,
            refused: self.strict_mode && same_encoding,
        });
        if error.as_ref().is_some_and(|error| error.refused) {
            return (lit, error);
        }
        // It is definitely valid if `client` is the same with `connection`.
        if same_encoding {
            return (raw_bytes::bytes_to_str(&utf8_lit).into_owned(), error);
        }
        let converted = self
            .charset_connection
            .transform(&utf8_lit, TransformOp::REPLACE_NO_ERR);
        (raw_bytes::bytes_to_str(converted.bytes()).into_owned(), error)
    }

    /// The conversions Go's `Scanner.Lex` applies as it scans each token, in
    /// source order: `convert2System` for `identifier`/`quotedIdentifier`
    /// tokens (the client encoding decodes the name to UTF-8 with
    /// `OpDecodeReplace`, warning `ErrInvalidCharacterString` for the first
    /// invalid group) and `convert2Connection`'s error for `stringLit` tokens
    /// (the literal's value is converted by [`Self::decode_string`] when the
    /// grammar reads it). Latin1/binary `Transform` returns its input and
    /// every encoding keeps ASCII, so only non-ASCII text under a utf8,
    /// ascii, gbk or gb18030 client can change or warn here.
    fn convert_scanned_literals(&mut self) {
        let client = self.charset_client;
        if self.source.is_ascii() || matches!(client, Encoding::Latin1 | Encoding::Binary) {
            return;
        }
        for index in 0..self.toks.len() {
            let token = &self.toks[index];
            if token.text.is_ascii() {
                continue;
            }
            match token.kind {
                TokenKind::Ident => {
                    // Valid UTF-8 is unchanged by the utf8 decode.
                    if client == Encoding::Utf8 && !raw_bytes::contains_escapes(&token.text) {
                        continue;
                    }
                    let converted = client.transform(
                        &raw_bytes::str_to_bytes(&token.text),
                        TransformOp::DECODE_REPLACE,
                    );
                    if let Some(error) = converted.error() {
                        self.warnings.push(HintDiagnostic::classed(
                            &tidb_charset::charset_errors::ERR_INVALID_CHARACTER_STRING,
                            error.to_string(),
                        ));
                    }
                    self.toks[index].text =
                        Cow::Owned(raw_bytes::bytes_to_str(converted.bytes()).into_owned());
                }
                // A utf8 client's literal is kept as written.
                TokenKind::Str if !tidb_mysql::is_utf8_charset(client.name()) => {
                    let offset = token.offset;
                    let lit = decode_string_with_mode(
                        &token.text,
                        self.no_backslash_escapes,
                        self.charset_client,
                    );
                    let Some(conversion) = self.convert2_connection(lit).1 else {
                        continue;
                    };
                    if !conversion.refused {
                        self.warnings.push(HintDiagnostic::classed(
                            &tidb_charset::charset_errors::ERR_INVALID_CHARACTER_STRING,
                            conversion.error.to_string(),
                        ));
                    } else if self.scanner_error.is_none() {
                        let error = ParseError {
                            message: conversion.error.to_string(),
                            offset,
                            near_offset: offset,
                            terror: Some(&tidb_charset::charset_errors::ERR_INVALID_CHARACTER_STRING),
                            text: ErrorText::Near,
                        };
                        self.scanner_error = Some((offset, error));
                    }
                }
                _ => {}
            }
        }
    }

    /// Go `ParseSQL`'s merge: a scanner error wins over the grammar's
    /// result. Go scans lazily, so a literal after the token the grammar
    /// stopped at was never scanned and raises no error.
    fn with_scanner_error<T>(&self, result: PResult<T>) -> PResult<T> {
        let Some((offset, error)) = &self.scanner_error else {
            return result;
        };
        match &result {
            Err(grammar_error) if grammar_error.near_offset < *offset => result,
            _ => Err(error.clone()),
        }
    }

    /// The encoding Go's `HandParser.connectionEncoding` (the scanner's
    /// client encoding) gives a node's source text.
    fn text_encoding(&self) -> Encoding {
        self.charset_client
    }

    /// The arguments of Go's `node.SetText(p.connectionEncoding, text)` for a
    /// slice of this parser's source: the client's exact bytes, which the
    /// node's `Text()` decodes with the client encoding (spelling a
    /// non-printable string literal in hex) and `OriginalText()` returns.
    fn source_text<'t>(&self, text: &'t str) -> (Option<Encoding>, Cow<'t, [u8]>) {
        (Some(self.text_encoding()), raw_bytes::str_to_bytes(text))
    }

    /// Consumes the next token and decodes it as a string literal. The
    /// two-step shape exists because decoding reads the parser (for the
    /// `sql_mode`) while bumping writes it.
    fn bumped_string(&mut self) -> String {
        let token = self.bump();
        self.decode_string(&token.text)
    }

    /// Consumes a hexadecimal or bit literal token: its bytes, spelled as
    /// [`raw_bytes`] spells the client's.
    fn bumped_binary_string(&mut self) -> String {
        let bytes = self.bumped_binary_literal();
        raw_bytes::bytes_to_str(&bytes).into_owned()
    }

    /// Consumes a hexadecimal or bit literal token.
    fn bumped_binary_literal(&mut self) -> Vec<u8> {
        let token = self.bump();
        if token.kind == TokenKind::HexLit {
            tidb_lexer::decode_hex_literal(token.text.as_bytes())
        } else {
            tidb_lexer::decode_bit_literal(token.text.as_bytes())
        }
    }

    /// Consumes the next token and decodes it as a `@name` payload.
    fn bumped_at_name(&mut self) -> String {
        let token = self.bump();
        self.decode_at_name(&token.text)
    }

    /// Decodes the payload of a raw `UserVar` token (the lexer scans `@name`,
    /// `@'name'`, and `` @`name` `` as one token). Strips the leading `@`, then
    /// decodes a quoted (`'`/`"`) string or a back-quoted identifier, or returns a
    /// bare payload verbatim. Account hosts, prepared-statement parameters, and
    /// binding values all share this lexical primitive.
    fn decode_at_name(&self, raw: &str) -> String {
        let rest = raw.strip_prefix('@').unwrap_or(raw);
        match rest.as_bytes().first() {
            // Go's `singleAtIdentifier` keeps its literal unconverted.
            Some(b'\'') | Some(b'"') => {
                decode_string_with_mode(rest, self.no_backslash_escapes, self.charset_client)
            }
            Some(b'`') => rest.trim_matches('`').replace("``", "`"),
            _ => rest.to_string(),
        }
    }

    fn reset_param_marker_positions(&mut self) {
        self.param_marker_position = 0;
    }

    /// Go `HandParser.warnNear(p.peek().Offset, ...)`: a recoverable warning
    /// in the yacc scanner's layout, anchored at the next token with the rest
    /// of the source quoted. It is no terror, so the session's
    /// `util.SyntaxWarn` reports it as `ErrParse` (1064) behind the syntax
    /// prefix.
    fn warn_near_next(&mut self, message: &str) {
        let token = &self.toks[self.pos];
        let (line, column) = go_line_column(self.source, token.end_offset);
        let (near, total) = near_excerpt(self.source, token.offset);
        self.warnings.push(HintDiagnostic::classed(
            &crate::parser_errors::ERR_PARSE,
            format!(
                "You have an error in your SQL syntax; check the manual that \
                 corresponds to your TiDB version for the right syntax to use line {line} \
                 column {column} near \"{near}\"{message} {total}"
            ),
        ));
    }

    /// A terror-coded parser warning (`p.warns = append(p.warns,
    /// ErrX.FastGenByArgs(...))`), which `util.SyntaxWarn` passes through
    /// with its own code.
    fn warn_coded(&mut self, proto: &'static tidb_terror::TerrorError, message: &str) {
        self.warnings.push(HintDiagnostic::classed(proto, message));
    }

    fn next_param_marker_position(&mut self) -> usize {
        let position = self.param_marker_position;
        self.param_marker_position = self
            .param_marker_position
            .checked_add(1)
            .expect("parameter marker position overflowed usize");
        position
    }

    /// The token cursor of the optimizer-hint parser.
    fn over_hint_tokens(sql: &'sql str, toks: Vec<BorrowedToken<'sql>>, sql_mode: SqlMode) -> Self {
        Parser {
            source: sql,
            toks,
            pos: 0,
            open_paren_run: Cell::new((0, 0)),
            matching_parens: OnceCell::new(),
            enable_mariadb: false,
            param_marker_position: 0,
            string_projection_offset: None,
            connection_charset: tidb_mysql::DefaultCharset,
            connection_collation: tidb_mysql::DefaultCollationName,
            real_as_float: false,
            ansi_quotes: sql_mode.ansi_quotes,
            no_backslash_escapes: sql_mode.no_backslash_escapes,
            high_not_precedence: false,
            ignore_space: false,
            pipes_as_concat: false,
            strict_double_type_check: true,
            charset_client: tidb_charset::find_encoding(tidb_mysql::DefaultCharset),
            charset_connection: tidb_charset::find_encoding(tidb_mysql::DefaultCharset),
            strict_mode: false,
            warnings: Vec::new(),
            paren_depth_error: None,
            recursive_ast_depth_error: None,
            scanner_error: None,
        }
    }

    // ---- token cursor ----

    fn peek(&self) -> &BorrowedToken<'sql> {
        &self.toks[self.pos]
    }

    fn peek_n(&self, n: usize) -> &BorrowedToken<'sql> {
        let i = (self.pos + n).min(self.toks.len() - 1);
        &self.toks[i]
    }

    fn bump(&mut self) -> BorrowedToken<'sql> {
        let t = self.toks[self.pos].clone();
        self.advance();
        t
    }

    /// Consume a token whose owned contents are not needed. Keep the token
    /// intact for source offsets, lookback and speculative parser rollback.
    fn advance(&mut self) {
        if self.pos + 1 < self.toks.len() {
            self.pos += 1;
        }
    }

    fn open_parens_len(&self) -> usize {
        if !self.is_op("(") {
            return 0;
        }
        let (start, end) = self.open_paren_run.get();
        if start <= self.pos && self.pos < end {
            return end - self.pos;
        }
        let mut offset = 1;
        while self.is_op_at(offset, "(") {
            offset += 1;
        }
        self.open_paren_run.set((self.pos, self.pos + offset));
        offset
    }

    /// Lazily index the same token-text parentheses used by derived-join
    /// lookahead. Ordinary queries do not allocate this auxiliary index.
    fn matching_paren_offset(&self, offset: usize) -> Option<usize> {
        let pairs = self.matching_parens.get_or_init(|| {
            let mut pairs = vec![usize::MAX; self.toks.len()];
            let mut opens = Vec::new();
            for (index, token) in self.toks.iter().enumerate() {
                if token.kind == TokenKind::Eof {
                    break;
                }
                match token.text.as_ref() {
                    "(" => opens.push(index),
                    ")" => {
                        if let Some(open) = opens.pop() {
                            pairs[open] = index;
                        }
                    }
                    _ => {}
                }
            }
            pairs
        });
        let end = *pairs.get(self.pos + offset)?;
        (end != usize::MAX).then(|| end - self.pos)
    }

    fn at_eof(&self) -> bool {
        self.peek().kind == TokenKind::Eof
    }

    /// Where Go's scanner stands after `token`. Under `IGNORE_SPACE`
    /// `isTokenIdentifier` has also read the space behind a bare word, looking
    /// for a `(`.
    fn scanned_offset(&self, token: &BorrowedToken) -> usize {
        let end = token.end_offset;
        let word = &self.source.as_bytes()[token.offset..end];
        if !self.ignore_space || !word.first().is_some_and(|c| c.is_ascii_alphabetic() || matches!(c, b'_' | b'$')) {
            return end;
        }
        let rest = &self.source[end..];
        if rest.starts_with('.') {
            return end;
        }
        end + rest.len() - rest.trim_start_matches(|c: char| c.is_ascii_whitespace()).len()
    }

    fn err_here(&self, msg: &str) -> ParseError {
        self.err_at(0, msg)
    }

    /// The syntax error at the token `n` ahead.
    fn err_at(&self, n: usize, msg: &str) -> ParseError {
        // Go's scanner makes one token of these words and places it at the last.
        let joined = if self.is_kw_at(n, kw::TO) {
            let next = self.peek_n(n + 2).kind;
            let to_timestamp = self.is_kw_at(n + 1, kw::TIMESTAMP) && next == TokenKind::Str;
            let to_tso = self.is_kw_at(n + 1, kw::TSO) && next == TokenKind::IntLit;
            usize::from(to_timestamp || to_tso)
        } else if self.is_kw_at(n, kw::OPTIONALLY)
            && self.is_kw_at(n + 1, kw::ENCLOSED)
            && self.is_kw_at(n + 2, kw::BY)
        {
            2
        } else {
            0
        };
        let token = self.peek_n(n + joined);
        let malformed = (token.kind == TokenKind::Invalid).then(|| tidb_lexer::malformed_hex(&token.text)).flatten();
        ParseError {
            offset: self.scanned_offset(token),
            near_offset: token.offset,
            terror: None,
            text: if malformed.is_some() { ErrorText::NearThenMessage } else { ErrorText::Near },
            message: malformed.unwrap_or_else(|| msg.to_string()),
        }
    }

    /// The syntax error at the first token that continues none of `phrases`,
    /// where an LALR parser stops.
    fn err_in_phrases(&self, phrases: &[&[tidb_lexer::KeywordId]], msg: &str) -> ParseError {
        let matched = phrases
            .iter()
            .map(|phrase| {
                (0..phrase.len())
                    .take_while(|&n| self.is_kw_at(n, phrase[n]) && !self.is_full_outer_join_at(n))
                    .count()
            })
            .max()
            .unwrap_or(0);
        self.err_at(matched, msg)
    }

    /// Whether the statement ends here.
    fn at_statement_end(&self) -> bool {
        self.at_eof() || self.is_op(";")
    }

    /// Go yacc's `yylex.AppendError(yylex.Errorf(msg))` in a grammar action:
    /// the syntax error at the current token, with `msg` after its excerpt.
    fn err_action(&self, msg: &str) -> ParseError {
        ParseError {
            text: ErrorText::NearThenMessage,
            ..self.err_here(msg)
        }
    }

    /// Go yacc's `yylex.AppendError(err)` of a plain error in a grammar
    /// action.
    fn err_plain(&self, msg: &str) -> ParseError {
        ParseError {
            text: ErrorText::Message,
            ..self.err_here(msg)
        }
    }

    /// A grammar-action refusal that carries its own Go error, the way Go's
    /// parser raises `ast.ErrNoParts` as `[ddl:1504]` rather than 1064.
    fn err_coded(&self, terror: &'static tidb_terror::TerrorError, msg: &str) -> ParseError {
        ParseError {
            terror: Some(terror),
            text: ErrorText::Near,
            ..self.err_here(msg)
        }
    }

    fn skip_semicolons(&mut self) {
        while self.is_op(";") {
            self.advance();
        }
    }

    /// True if the current token is the keyword `kw` (case-insensitive).
    fn is_kw(&self, kw: impl KwArg) -> bool {
        kw.matches(self.peek())
    }

    /// True if the token `n` ahead is the keyword `kw`.
    fn is_kw_at(&self, n: usize, kw: impl KwArg) -> bool {
        kw.matches(self.peek_n(n))
    }

    /// True if the current token is the operator/punctuation `op`.
    fn is_op(&self, op: &str) -> bool {
        let t = self.peek();
        t.kind == TokenKind::Op && t.text == op
    }

    /// Consumes an `IF EXISTS` clause if present, returning whether it was.
    /// `EXISTS` is required after `IF` (matching real MySQL/TiDB grammar).
    fn parse_if_exists(&mut self) -> PResult<bool> {
        if self.is_kw(kw::IF) {
            self.advance();
            self.expect_kw(kw::EXISTS)?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Consumes an `IF NOT EXISTS` clause if present. This is intentionally
    /// separate from `IF EXISTS`: the two clauses occur on different DDL
    /// statements and accepting one in place of the other would alter the
    /// statement's error-suppression contract.
    fn parse_if_not_exists(&mut self) -> PResult<bool> {
        if self.is_kw(kw::IF) {
            self.advance();
            self.expect_kw(kw::NOT)?;
            self.expect_kw(kw::EXISTS)?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Parses Go's `DO expr [, expr ...]` list. Each expression uses the
    /// regular lowest-precedence entrypoint: `DO` does not define a narrower
    /// expression grammar, and commas delimit only after a complete expression
    /// has been parsed.
    fn parse_do_stmt(&mut self) -> PResult<Vec<Expr>> {
        self.expect_kw(kw::DO)?;
        let mut exprs = vec![self.parse_expr(prec::NONE)?];
        while self.is_op(",") {
            self.advance();
            exprs.push(self.parse_expr(prec::NONE)?);
        }
        Ok(exprs)
    }

    /// Shared string-literal primitive. Source-owned callers choose the
    /// diagnostic; this helper owns no authentication or DDL policy.
    fn parse_string_literal(&mut self, message: &str) -> PResult<String> {
        if self.peek().kind != TokenKind::Str {
            return Err(self.err_here(message));
        }
        Ok(self.bumped_string())
    }

    /// True if the token `n` positions ahead is the operator `op`.
    fn is_op_at(&self, n: usize, op: &str) -> bool {
        let t = self.peek_n(n);
        t.kind == TokenKind::Op && t.text == op
    }

    fn expect_op(&mut self, op: &str) -> PResult<()> {
        if self.is_op(op) {
            self.advance();
            Ok(())
        } else {
            Err(self.err_here(&format!("expected '{op}'")))
        }
    }

    fn expect_kw(&mut self, kw: impl KwArg) -> PResult<()> {
        // The TO of a flashback point is another word to Go.
        if self.is_kw(kw) && !self.starts_flashback_point() {
            self.advance();
            Ok(())
        } else {
            Err(self.err_here(&format!("expected keyword {}", kw.spelling())))
        }
    }

    /// Parses the common target grammar for Go's distinct `LOCK STATS` and
    /// `UNLOCK STATS` statements. Only a single table takes a partition list,
    /// and Go accepts both `PARTITION p0, p1` and
    /// `PARTITION (p0, p1)` spellings.
    fn parse_stats_lock(&mut self, locked: bool) -> PResult<StatsLockStmt> {
        self.expect_kw(if locked { "LOCK" } else { "UNLOCK" })?;
        self.expect_kw(kw::STATS)?;
        let mut tables = vec![StatsLockTable {
            name: self.parse_table_name()?,
            partitions: Vec::new(),
        }];
        let one_table = !self.is_op(",");
        while self.is_op(",") {
            self.advance();
            tables.push(StatsLockTable {
                name: self.parse_table_name()?,
                partitions: Vec::new(),
            });
        }
        if one_table && self.is_kw(kw::PARTITION) {
            self.advance();
            let parenthesized = if self.is_op("(") {
                self.advance();
                true
            } else {
                false
            };
            let target = tables
                .last_mut()
                .expect("LOCK STATS requires its first table before partitions");
            target.partitions.push(self.parse_identifier()?);
            while self.is_op(",") {
                self.advance();
                target.partitions.push(self.parse_identifier()?);
            }
            if parenthesized {
                self.expect_op(")")?;
            }
        }
        Ok(StatsLockStmt { tables })
    }

    /// Parses the source-backed `EXPLAIN` wrapper from
    /// `pkg/parser/set_explain_parser.go`: option grammar remains here while
    /// the inner statement reuses the ordinary statement parser. A bare
    /// table target is Go's shared `ShowColumns` fallback, not an explain
    /// wrapper, and therefore produces [`AdminStmt::DescribeTable`].
    fn parse_explain(&mut self) -> PResult<Stmt> {
        self.expect_kw(kw::EXPLAIN)?;
        self.parse_explain_tail()
    }

    /// Parses the portion of Go's `parseExplainStmt` after its leading
    /// `EXPLAIN`/`DESC`/`DESCRIBE` token. Keeping that common tail literal is
    /// important: `DESC SELECT ...` is not a describe-table statement in
    /// TiDB, and Go restores it as an ordinary `EXPLAIN` wrapper.
    fn parse_explain_tail(&mut self) -> PResult<Stmt> {
        if self.is_kw(kw::EXPLORE) && !self.names_described_table() {
            self.advance();
            return self.parse_explain_explore();
        }
        if self.is_kw(kw::FOR) {
            return self.parse_explain_for("row".to_string());
        }
        let analyze = self.is_kw(kw::ANALYZE);
        if analyze {
            self.advance();
        }
        let mut format = "row".to_string();
        if self.is_kw(kw::FORMAT) && (analyze || self.is_op_at(1, "=")) {
            self.advance();
            self.expect_op("=")?;
            format = self.parse_explain_format_type()?;
            if !analyze && self.is_kw(kw::FOR) {
                return self.parse_explain_for(format);
            }
        } else if !analyze
            && (is_identifier(self.peek()) || self.is_op("*"))
            && (!self.starts_explainable() || (self.is_kw(kw::IMPORT) && !self.is_kw_at(1, kw::INTO)))
        {
            return self.parse_describe_table();
        }
        let target = if self.peek().kind == TokenKind::Str {
            ExplainTarget::PlanDigest(self.bumped_string())
        } else {
            ExplainTarget::Statement(Box::new(self.parse_explainable_stmt()?))
        };
        Ok(explain_stmt(analyze, format, target))
    }

    /// Whether `EXPLORE` names the table of `EXPLAIN table [column]`.
    fn names_described_table(&self) -> bool {
        let next = self.peek_n(1);
        next.kind == TokenKind::Eof
            || self.is_op_at(1, ".")
            || self.is_op_at(1, ";")
            || (is_identifier(next) && !self.is_kw_at(1, kw::REPLAYER))
    }

    /// Go `ExplainSym "EXPLORE" ...`; the format is empty for EXPLORE.
    fn parse_explain_explore(&mut self) -> PResult<Stmt> {
        let analyze = self.is_kw(kw::ANALYZE);
        if analyze {
            self.advance();
        } else if self.is_kw(kw::REPLAYER) {
            self.advance();
            if self.peek().kind != TokenKind::Str {
                return Err(self.err_here("expected EXPLAIN EXPLORE replayer file"));
            }
            let file = self.bumped_string();
            return Ok(explain_stmt(false, String::new(), ExplainTarget::ExploreReplayer(file)));
        }
        if self.peek().kind == TokenKind::Str {
            let digest = self.bumped_string();
            return Ok(explain_stmt(analyze, String::new(), ExplainTarget::ExploreDigest(digest)));
        }
        if !(self.is_kw(kw::SELECT) || self.is_kw(kw::TABLE) || self.is_kw(kw::VALUES)) {
            return Err(self.err_here("expected a SELECT statement after EXPLAIN EXPLORE"));
        }
        let start = self.peek().offset;
        let mut statement = Stmt::Query(tidb_ast::NodeBox::new(self.parse_query_term()?.1));
        let end = if self.at_eof() { self.source.len() } else { self.peek().offset };
        let (encoding, text) = self.source_text(self.source[start..end].trim());
        statement.set_text(encoding, text);
        Ok(explain_stmt(
            analyze,
            String::new(),
            ExplainTarget::ExploreStatement(Box::new(statement)),
        ))
    }

    /// `"FOR" "CONNECTION" NUM`.
    fn parse_explain_for(&mut self, format: String) -> PResult<Stmt> {
        self.expect_kw(kw::FOR)?;
        self.expect_kw(kw::CONNECTION)?;
        let connection_id = self.parse_length_num()?;
        Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::ExplainFor(
            Box::new(ExplainForStmt {
                format,
                connection_id,
            }),
        ))))
    }

    /// Go `ExplainFormatType`, or the string in its place.
    fn parse_explain_format_type(&mut self) -> PResult<String> {
        match self.peek().kind {
            TokenKind::Str => Ok(self.bumped_string()),
            TokenKind::Ident => self.parse_identifier(),
            TokenKind::Keyword
                if [
                    kw::TRADITIONAL,
                    kw::JSON,
                    kw::ROW,
                    kw::DOT,
                    kw::BRIEF,
                    kw::VERBOSE,
                    kw::TRUE_CARD_COST,
                    kw::TIDB_JSON,
                    kw::RU,
                ]
                .iter()
                .any(|&word| self.is_kw(word)) =>
            {
                Ok(self.bump().text.into_owned())
            }
            _ => Err(self.err_here("expected EXPLAIN format identifier or string")),
        }
    }

    /// Whether the current token starts a Go `ExplainableStmt`.
    fn starts_explainable(&self) -> bool {
        self.is_op("(")
            || [
                kw::SELECT,
                kw::INSERT,
                kw::REPLACE,
                kw::UPDATE,
                kw::DELETE,
                kw::ALTER,
                kw::WITH,
                kw::TABLE,
                kw::VALUES,
                kw::IMPORT,
            ]
            .iter()
            .any(|&word| self.is_kw(word))
    }

    /// Go `ExplainableStmt`.
    fn parse_explainable_stmt(&mut self) -> PResult<Stmt> {
        if !self.starts_explainable() {
            return Err(self.err_here("unsupported EXPLAIN inner statement"));
        }
        // Every form of ALTER TABLE can be explained, and no other ALTER.
        let alter = self.is_kw(kw::ALTER);
        if alter && !self.is_kw_at(1, kw::TABLE) && !self.is_kw_at(1, kw::IGNORE) {
            return Err(self.err_at(1, "expected TABLE after EXPLAIN ALTER"));
        }
        let statement = self.parse_statement()?;
        if alter || matches!(&statement, Stmt::Query(_) | Stmt::Dml(_)) {
            Ok(statement)
        } else {
            Err(self.err_here("unsupported EXPLAIN inner statement"))
        }
    }

    /// Parses the complete Plan Replayer operation family.
    fn parse_plan_replayer_dump_explain(&mut self) -> PResult<Stmt> {
        self.expect_kw(kw::PLAN)?;
        self.expect_kw(kw::REPLAYER)?;
        if self.is_kw(kw::LOAD) {
            self.advance();
            let file = self.parse_string_lit()?;
            return Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::PlanReplayer(Box::new(
                PlanReplayerStmt::Load(file),
            )))));
        }
        if self.is_kw(kw::CAPTURE) {
            self.advance();
            let remove = self.is_kw(kw::REMOVE);
            if remove {
                self.advance();
            }
            let capture = PlanReplayerStmt::Capture {
                remove,
                sql_digest: self.parse_string_lit()?,
                plan_digest: self.parse_string_lit()?,
            };
            return Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::PlanReplayer(Box::new(capture)))));
        }
        self.expect_kw(kw::DUMP)?;
        let historical_stats = if self.is_kw(kw::WITH) {
            self.advance();
            self.expect_kw(kw::STATS)?;
            self.expect_kw(kw::AS_OF)?;
            self.expect_kw(kw::TIMESTAMP)?;
            Some(Box::new(self.parse_expr(prec::NONE)?))
        } else {
            None
        };
        self.expect_kw(kw::EXPLAIN)?;
        let analyze = if self.is_kw(kw::ANALYZE) {
            self.advance();
            true
        } else {
            false
        };
        let target = if self.peek().kind == TokenKind::Str {
            let file = self.bumped_string();
            if file.is_empty() {
                // Go tells a file from SLOW QUERY by its name alone.
                PlanReplayerTarget::SlowQuery {
                    where_clause: None,
                    order_by: Vec::new(),
                    limit: None,
                }
            } else {
                PlanReplayerTarget::File(file)
            }
        } else if self.is_op("(") && self.peek_n(1).kind == TokenKind::Str {
            self.advance();
            let mut statements = Vec::new();
            loop {
                statements.push(self.parse_string_lit()?);
                if !self.is_op(",") {
                    break;
                }
                self.advance();
            }
            self.expect_op(")")?;
            PlanReplayerTarget::Statements(statements)
        } else if self.is_kw(kw::SLOW) {
            self.parse_slow_query_target()?
        } else {
            let start = self.peek().offset;
            let mut statement = self.parse_explainable_stmt()?;
            let end = if self.at_eof() {
                self.source.len()
            } else {
                self.peek().offset
            };
            if end > start {
                let (encoding, text) = self.source_text(&self.source[start..end]);
                statement.set_text(encoding, text);
            }
            PlanReplayerTarget::Statement(Box::new(statement))
        };
        Ok(Stmt::Admin(tidb_ast::NodeBox::new(
            AdminStmt::PlanReplayer(Box::new(PlanReplayerStmt::Dump {
                historical_stats,
                analyze,
                target: Box::new(target),
            })),
        )))
    }

    /// Go `ExplainSlowQueryStmt`'s `SLOW QUERY` target.
    fn parse_slow_query_target(&mut self) -> PResult<PlanReplayerTarget> {
        self.expect_kw(kw::SLOW)?;
        self.expect_kw(kw::QUERY)?;
        let where_clause = if self.is_kw(kw::WHERE) {
            self.advance();
            Some(Box::new(self.parse_expr(prec::NONE)?))
        } else {
            None
        };
        let order_by = if self.is_kw(kw::ORDER) {
            self.advance();
            self.expect_kw(kw::BY)?;
            self.parse_order_list()?
        } else {
            Vec::new()
        };
        let limit = self.parse_select_limit()?.map(Box::new);
        Ok(PlanReplayerTarget::SlowQuery {
            where_clause,
            order_by,
            limit,
        })
    }

    /// Parses the common `DESC`/`DESCRIBE` and `EXPLAIN <table>` fallback
    /// shape from Go's `parseExplainStmt`. `TABLE` is deliberately not
    /// consumed here: Go routes that reserved keyword through the distinct
    /// `EXPLAIN TABLE <query>` production, which this seed does not model.
    fn parse_describe_table(&mut self) -> PResult<Stmt> {
        let table = self.parse_table_name()?;
        let column = if is_identifier(self.peek()) {
            Some(self.parse_column_name()?)
        } else {
            None
        };
        // Go: `ShowStmt{Tp: ShowColumns, Table, Column}` under an
        // `ExplainStmt` whose format is empty.
        let mut show = tidb_ast::ShowStmt::new(tidb_ast::ShowStmtType::Columns);
        show.table = Some(table);
        show.column = column;
        Ok(Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::Explain(Box::new(
            ExplainStmt {
                analyze: false,
                format: String::new(),
                target: ExplainTarget::Statement(Box::new(Stmt::Admin(tidb_ast::NodeBox::new(
                    AdminStmt::Show(Box::new(show)),
                )))),
            },
        )))))
    }

    // ---- names ----

    /// Go `Identifier`: an identifier or a keyword that is not reserved.
    fn parse_identifier(&mut self) -> PResult<String> {
        if is_identifier(self.peek()) && !self.is_full_outer_join_at(0) {
            Ok(normalize_identifier(self.bump().text))
        } else {
            Err(self.err_here("expected identifier"))
        }
    }

    /// [`Parser::parse_identifier`] as a [`tidb_ast::Name`], without a heap
    /// copy for a short name.
    fn parse_identifier_name(&mut self) -> PResult<tidb_ast::Name> {
        if is_identifier(self.peek()) && !self.is_full_outer_join_at(0) {
            Ok(normalize_name(&self.bump().text))
        } else {
            Err(self.err_here("expected identifier"))
        }
    }

    /// Go `StringName`: a string literal or an `Identifier`.
    fn parse_string_name(&mut self) -> PResult<String> {
        if self.peek().kind == TokenKind::Str {
            Ok(self.bumped_string())
        } else {
            self.parse_identifier()
        }
    }

    /// Go's bare `identifier` token, or one of the ten words Go's
    /// `RoleNameString`, `ExtendedPrivName`, `ProcedureIdentifier` and
    /// `BuiltinFunctionNameKeyword` add to it.
    fn is_plain_name(&self) -> bool {
        self.is_plain_name_at(0)
    }

    fn is_plain_name_at(&self, n: usize) -> bool {
        self.peek_n(n).kind == TokenKind::Ident
            || [
                kw::STANDARD,
                kw::MULTILINGUAL,
                kw::NGRAM,
                kw::EXACT,
                kw::PATH_HIERARCHY,
                kw::MIN_GRAM,
                kw::MAX_GRAM,
                kw::LOWER_CASE,
                kw::GRANULARITY,
                kw::DELIMITER,
            ]
            .iter()
            .any(|&word| self.is_kw_at(n, word))
    }

    /// Go `IndexNameList`: `Identifier` or `PRIMARY` items, the first of
    /// which may be absent.
    fn parse_index_name_list(&mut self) -> PResult<Vec<String>> {
        let mut names = Vec::new();
        if self.is_kw(kw::PRIMARY) || is_identifier(self.peek()) {
            names.push(self.parse_index_list_name()?);
        }
        while self.is_op(",") {
            self.advance();
            names.push(self.parse_index_list_name()?);
        }
        Ok(names)
    }

    fn parse_index_list_name(&mut self) -> PResult<String> {
        if self.is_kw(kw::PRIMARY) {
            Ok(self.bump().text.into_owned())
        } else {
            self.parse_identifier()
        }
    }

    /// An optional Go `Identifier`.
    fn parse_identifier_opt(&mut self) -> PResult<Option<String>> {
        if is_identifier(self.peek()) {
            Ok(Some(self.parse_identifier()?))
        } else {
            Ok(None)
        }
    }

    /// A comma-separated list of Go `Identifier`s.
    fn parse_identifier_list(&mut self) -> PResult<Vec<String>> {
        let mut names = vec![self.parse_identifier()?];
        while self.is_op(",") {
            self.advance();
            names.push(self.parse_identifier()?);
        }
        Ok(names)
    }

    /// Whether Go's `CharsetKw` starts here.
    fn starts_charset_kw(&self) -> bool {
        self.is_kw(kw::CHARSET) || self.is_kw(kw::CHARACTER) || self.is_kw(kw::CHAR)
    }

    /// Go `CharsetKw`: `CHARACTER SET`, `CHARSET` or `CHAR SET`.
    fn parse_charset_kw(&mut self) -> PResult<()> {
        if self.is_kw(kw::CHARSET) {
            self.advance();
            return Ok(());
        }
        if self.is_kw(kw::CHAR) {
            self.advance();
        } else {
            self.expect_kw(kw::CHARACTER)?;
        }
        self.expect_kw(kw::SET)
    }

    /// Go `CharsetName`: a `StringName` or `BINARY`, replaced by the name
    /// `charset.GetCharsetInfo` returns.
    fn parse_charset_name(&mut self) -> PResult<String> {
        let name = if self.is_kw(kw::BINARY) {
            self.bump().text.into_owned()
        } else {
            self.parse_string_name()?
        };
        match tidb_charset::charset::charset_names(&name) {
            Ok((charset, _)) => Ok(charset.into_owned()),
            // The word was CHARSET again, not a name.
            Err(_) if self.is_op("=") => Err(self.err_here("expected a character set name")),
            Err(_) => Err(self.err_coded(
                &crate::parser_errors::ERR_UNKNOWN_CHARACTER_SET,
                &format!("Unknown character set: '{name}'"),
            )),
        }
    }

    /// Go `CollationName`: a `StringName` or `BINARY`, replaced by the name
    /// `charset.GetCollationByName` returns.
    fn parse_collation_name(&mut self) -> PResult<&'static str> {
        let name = if self.is_kw(kw::BINARY) {
            self.bump().text.into_owned()
        } else {
            self.parse_string_name()?
        };
        tidb_charset::collation_name(&name).ok_or_else(|| {
            self.err_coded(
                &tidb_charset::charset_errors::ERR_UNKNOWN_COLLATION,
                &format!("Unknown collation: '{name}'"),
            )
        })
    }

    /// Go `LengthNum`.
    fn parse_length_num(&mut self) -> PResult<u64> {
        if self.peek().kind != TokenKind::IntLit {
            return Err(self.err_here("expected an integer"));
        }
        let number = self
            .peek()
            .text
            .parse()
            .map_err(|_| self.err_here("the integer is out of range"))?;
        self.advance();
        Ok(number)
    }

    /// Go `Int64Num`.
    fn parse_int64_num(&mut self) -> PResult<i64> {
        if self.peek().kind != TokenKind::IntLit {
            return Err(self.err_here("expected an integer"));
        }
        let number = self.bump().text;
        number.parse().map_err(|_| {
            self.err_action(&format!(
                "{number} is out of range [\u{2013}9223372036854775808,9223372036854775807]"
            ))
        })
    }

    /// Go `SignedNum`.
    fn parse_signed_num(&mut self) -> PResult<i64> {
        if !self.is_op("-") {
            if self.is_op("+") {
                self.advance();
            }
            return self.parse_int64_num();
        }
        self.advance();
        let number = self.parse_length_num()?;
        0_i64.checked_sub_unsigned(number).ok_or_else(|| {
            self.err_action(
                "the Signed Value should be at the range of [-9223372036854775808, 9223372036854775807].",
            )
        })
    }

    /// Go `Boolean`.
    fn parse_boolean(&mut self) -> PResult<bool> {
        if self.is_kw(kw::TRUE) || self.is_kw(kw::FALSE) {
            return Ok(self.bump().keyword == kw::TRUE);
        }
        Ok(self.parse_int64_num()? != 0)
    }

    /// Go `NumLiteral`.
    fn parse_num_literal(&mut self) -> PResult<Expr> {
        if !matches!(
            self.peek().kind,
            TokenKind::IntLit | TokenKind::FloatLit | TokenKind::DecLit
        ) {
            return Err(self.err_here("expected a number"));
        }
        self.parse_prefix(prec::UNARY)
    }

    /// [`Parser::parse_num_literal`] as Go's `%v` prints its value.
    fn parse_num_text(&mut self) -> PResult<String> {
        let number = self.parse_num_literal()?;
        let tidb_ast::Expr::Float(value) = number else {
            return Ok(number.restore());
        };
        Ok(tidb_goruntime::go_strconv::format_float(value, b'g', -1, 64))
    }

    /// Go's lists of options with commas between them or none, up to the
    /// statement's end or a `)`. An option that is `same` as an earlier one
    /// is refused with `duplicated`.
    fn parse_unique_options<T>(
        &mut self,
        parse: fn(&mut Self) -> PResult<T>,
        same: fn(&T, &T) -> bool,
        duplicated: &str,
    ) -> PResult<Vec<T>> {
        let mut options: Vec<T> = Vec::new();
        while options.is_empty() || !(self.at_statement_end() || self.is_op(")")) {
            if !options.is_empty() && self.is_op(",") {
                self.advance();
            }
            let option = parse(self)?;
            if options.iter().any(|existing| same(existing, &option)) {
                return Err(self.err_action(duplicated));
            }
            options.push(option);
        }
        Ok(options)
    }

    /// Go `EqOpt`.
    fn accept_eq(&mut self) {
        if self.is_op("=") {
            self.advance();
        }
    }

    /// Go `PartitionNameListOpt`.
    fn parse_partition_opt(&mut self) -> PResult<Vec<String>> {
        if !self.is_kw(kw::PARTITION) {
            return Ok(Vec::new());
        }
        self.advance();
        self.expect_op("(")?;
        let names = self.parse_identifier_list()?;
        self.expect_op(")")?;
        Ok(names)
    }

    /// A dotted name of at most `parts` identifiers.
    pub(crate) fn parse_dotted_name(&mut self, parts: usize) -> PResult<tidb_ast::NamePath> {
        let mut path = tidb_ast::NamePath::new();
        path.push(self.parse_identifier_name()?);
        for _ in 1..parts {
            if !self.is_op(".") {
                break;
            }
            self.advance();
            path.qualify(self.parse_identifier_name()?);
        }
        Ok(path)
    }

    /// Go `ColumnName`: `[[schema.]table.]column`.
    pub(crate) fn parse_column_name(&mut self) -> PResult<tidb_ast::NamePath> {
        self.parse_dotted_name(3)
    }

    /// Go `TableName`: `[schema.]table` or `*.table`.
    pub(crate) fn parse_table_name(&mut self) -> PResult<tidb_ast::NamePath> {
        if self.is_op("*") {
            self.advance();
            self.expect_op(".")?;
            return Ok(tidb_ast::name_path([tidb_ast::Name::new_inline("*"), self.parse_identifier_name()?]));
        }
        let first = self.parse_identifier_name()?;
        if !self.is_op(".") {
            return Ok(tidb_ast::name_path([first]));
        }
        self.advance();
        let table = self.parse_identifier_name()?;
        // Go `isInCorrectIdentifierName`.
        if first.is_empty() || first.ends_with(' ') {
            return Err(self.err_coded(
                &crate::parser_errors::ERR_WRONG_DB_NAME,
                &format!("Incorrect database name '{first}'"),
            ));
        }
        Ok(tidb_ast::name_path([first, table]))
    }
}

/// A keyword a parser check names: a [`tidb_lexer::KeywordId`] (an integer
/// compare against the lexer's stamp) or, for a word chosen at run time, its
/// uppercase spelling.
pub(crate) trait KwArg: Copy {
    /// Whether the token is this keyword.
    fn matches(self, t: &BorrowedToken<'_>) -> bool;
    /// The keyword's uppercase spelling, for error messages.
    fn spelling(&self) -> &str;
}

impl KwArg for tidb_lexer::KeywordId {
    fn matches(self, t: &BorrowedToken<'_>) -> bool {
        t.keyword == self
    }

    fn spelling(&self) -> &str {
        self.upper()
    }
}

impl KwArg for &str {
    fn matches(self, t: &BorrowedToken<'_>) -> bool {
        token_is_kw(t, self)
    }

    fn spelling(&self) -> &str {
        self
    }
}

/// Whether `t` is the keyword `kw` (uppercase, as every caller spells it):
/// the lexer's keyword id when it recognized one, else the token text.
fn token_is_kw(t: &BorrowedToken<'_>, kw: &str) -> bool {
    t.kind == TokenKind::Keyword
        && if t.keyword.is_none() {
            t.text.eq_ignore_ascii_case(kw)
        } else {
            t.keyword.upper() == kw
        }
}

/// Whether the keyword token `t` is a reserved word, from the lexer's
/// keyword id when it has one.
pub(crate) fn keyword_token_reserved(t: &BorrowedToken<'_>) -> bool {
    if t.keyword.is_none() {
        is_reserved(&t.text)
    } else {
        t.keyword.is_reserved()
    }
}

/// Go `Identifier`: an identifier, a keyword that is not reserved, or the
/// function name `FTS_MATCH_WORD`.
fn is_identifier(t: &BorrowedToken<'_>) -> bool {
    t.kind == TokenKind::Ident
        || (t.kind == TokenKind::BuiltinFunc && t.keyword == kw::FTS_MATCH_WORD)
        || (t.kind == TokenKind::Keyword
            && !keyword_token_reserved(t)
            && ![kw::AS_OF, kw::MEMBER_OF].contains(&t.keyword))
}

/// [`normalize_identifier`] into a [`tidb_ast::Name`]: a short name is stored
/// inline, without an allocation.
fn normalize_name(name: &str) -> tidb_ast::Name {
    if name.contains('\u{fffd}') {
        tidb_ast::Name::new(name.replace('\u{fffd}', "?"))
    } else {
        tidb_ast::Name::new(name)
    }
}

fn normalize_identifier(name: Cow<'_, str>) -> String {
    if name.contains('\u{fffd}') {
        name.replace('\u{fffd}', "?")
    } else {
        name.into_owned()
    }
}

/// Decodes a string-literal token's raw source (including delimiters) into its
/// logical value: outer quotes removed, doubled delimiters collapsed, and --
/// unless `NO_BACKSLASH_ESCAPES` is set -- the common backslash escapes
/// resolved (Go's scanner `handleEscape`).
///
/// Under `NO_BACKSLASH_ESCAPES` a backslash is an ordinary character, so
/// `'a\\nb'` is four bytes rather than three. Every caller reaches this
/// through `Parser::decode_string`, which supplies the parser's own mode --
/// the function is private precisely so a caller cannot decode with the wrong
/// one.
fn decode_string_with_mode(raw: &str, no_backslash_escapes: bool, client: Encoding) -> String {
    if raw.len() < 2 {
        return raw.to_string();
    }
    let out = tidb_lexer::decode_quoted_string(raw, no_backslash_escapes, client);
    String::from_utf8(out).expect("unescaping valid UTF-8 SQL preserves valid UTF-8")
}

#[cfg(test)]
mod tests;

/// An ASCII-case-folded copy of a word for `match` dispatch on its spelling:
/// a keyword-sized word stays on the stack, longer text is copied to the
/// heap.
pub(crate) struct AsciiFolded {
    inline: [u8; 64],
    len: usize,
    heap: Option<String>,
}

impl AsciiFolded {
    fn new(text: &str, upper: bool) -> Self {
        let bytes = text.as_bytes();
        if bytes.len() > 64 {
            let heap = if upper { text.to_ascii_uppercase() } else { text.to_ascii_lowercase() };
            return Self { inline: [0; 64], len: 0, heap: Some(heap) };
        }
        let mut inline = [0u8; 64];
        for (slot, &byte) in inline.iter_mut().zip(bytes) {
            *slot = if upper { byte.to_ascii_uppercase() } else { byte.to_ascii_lowercase() };
        }
        Self { inline, len: bytes.len(), heap: None }
    }

    /// The folded bytes; callers match them against byte literals, so no
    /// UTF-8 re-validation is needed.
    pub(crate) fn as_bytes(&self) -> &[u8] {
        match &self.heap {
            Some(heap) => heap.as_bytes(),
            None => &self.inline[..self.len],
        }
    }
}

/// [`str::to_ascii_uppercase`] without a heap copy for keyword-sized words.
pub(crate) fn ascii_upper(text: &str) -> AsciiFolded {
    AsciiFolded::new(text, true)
}

/// [`str::to_ascii_lowercase`] without a heap copy for keyword-sized words.
pub(crate) fn ascii_lower(text: &str) -> AsciiFolded {
    AsciiFolded::new(text, false)
}

fn explain_stmt(analyze: bool, format: String, target: ExplainTarget) -> Stmt {
    Stmt::Admin(tidb_ast::NodeBox::new(AdminStmt::Explain(Box::new(
        ExplainStmt {
            analyze,
            format,
            target,
        },
    ))))
}
