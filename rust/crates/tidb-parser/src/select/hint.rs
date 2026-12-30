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

//! Go's optimizer-hint parser (`pkg/parser/hintparser.y`,
//! `hintparserimpl.go`): the grammar of a `/*+ ... */` comment's text, over
//! the statement scanner's raw tokens.

use tidb_ast::{Hint, HintKind, HintTable, LeadingElement};
use tidb_lexer::{BorrowedToken, Lexer, SqlMode, TokenKind};

use crate::{
    advance_line_column, go_line_column, near_excerpt, parentheses_depth_error, parser_errors,
    ParseError, Parser,
};

/// One warning or syntax error produced while parsing an optimizer-hint list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HintDiagnostic {
    /// Source-compatible diagnostic text: `[<class>:<code>]<message>` for a
    /// `*terror.Error` (Go's `Error()`), the bare message otherwise.
    pub message: String,
    /// The Go definition the diagnostic is raised as, `None` for a plain one.
    pub terror: Option<&'static tidb_terror::TerrorError>,
}

impl HintDiagnostic {
    /// A diagnostic raised as the Go error `proto` (`ErrX.FastGenByArgs`).
    #[must_use]
    pub fn classed(
        proto: &'static tidb_terror::TerrorError,
        body: impl Into<String>,
    ) -> Self {
        Self {
            message: proto.generate(body).to_string(),
            terror: Some(proto),
        }
    }

    /// A diagnostic that has no Go class.
    #[must_use]
    pub fn plain(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            terror: None,
        }
    }

    /// The message without its `[class:code]` prefix: the text a warning row
    /// carries.
    #[must_use]
    pub fn body(&self) -> &str {
        match self.terror {
            Some(proto) => self
                .message
                .strip_prefix(&format!("[{}]", proto.rfc_code()))
                .unwrap_or(&self.message),
            None => &self.message,
        }
    }
}

/// Complete result of the standalone optimizer-hint parser.
#[derive(Debug, Clone, PartialEq)]
pub struct HintParseResult {
    /// Successfully parsed hints, in source order.
    pub hints: Vec<Hint>,
    /// Recoverable hint diagnostics, in source order.
    pub diagnostics: Vec<HintDiagnostic>,
}

/// Go `ParseHint`: parses one complete `/*+ ... */` comment that starts at
/// `initial_line` and `initial_column`. A syntax error drops every hint of the
/// comment.
pub fn parse_hint(
    input: &str,
    ansi_quotes: bool,
    initial_line: usize,
    initial_column: usize,
) -> HintParseResult {
    let sql_mode = SqlMode {
        ansi_quotes,
        ..SqlMode::default()
    };
    let start = (initial_line, initial_column);
    let mut parser = HintParser::new(input, sql_mode, start);
    let (hints, mut diagnostics) = parser.parse();
    if let Some(error) = parser.depth_error {
        diagnostics.insert(0, HintDiagnostic::plain(error.message));
    }
    HintParseResult { hints, diagnostics }
}

impl Parser<'_> {
    /// Go `TableOptimizerHintsOpt`: the hints of the comment that may come
    /// next. Its errors are the statement's warnings, but for a nesting too
    /// deep, which refuses the statement.
    pub(crate) fn parse_optimizer_hints(&mut self) -> Result<Vec<Hint>, ParseError> {
        if self.peek().kind != TokenKind::HintComment {
            return Ok(Vec::new());
        }
        let token = self.bump();
        let sql_mode = SqlMode {
            ansi_quotes: self.ansi_quotes,
            no_backslash_escapes: self.no_backslash_escapes,
            ..SqlMode::default()
        };
        let start = go_line_column(self.source, token.offset);
        let mut parser = HintParser::new(&token.text, sql_mode, start);
        let (hints, diagnostics) = parser.parse();
        if let Some(error) = parser.depth_error {
            return Err(error);
        }
        self.warnings.extend(diagnostics);
        Ok(hints)
    }
}

/// How Go's hint grammar reads what follows a hint's name.
#[derive(Clone, Copy, PartialEq, Eq)]
enum HintShape {
    /// `(@qb)`, unsupported.
    UnsupportedNullary,
    /// `(@qb t1, t2)` with a table at least, unsupported.
    UnsupportedJoinOrder,
    /// `(@qb t1, t2)`, unsupported.
    UnsupportedTables,
    /// `(@qb t1, t2)`.
    Tables,
    /// `(@qb t1, (t2, t3))`.
    Leading,
    /// `(@qb t idx1, idx2)`, unsupported.
    UnsupportedIndex,
    /// `(@qb t idx1, idx2)`.
    Index,
    /// [`Self::Index`] or `()`.
    NoSkipScan,
    /// `(@qb strategy, ...)`, unsupported.
    UnsupportedSubquery,
    /// `(@qb 1)`.
    Number,
    /// `(name = value)`.
    SetVar,
    /// `(name)`.
    ResourceGroup,
    /// `(name, view@qb . view@qb)`.
    QbName,
    /// `(@qb 1 GB)`.
    MemoryQuota,
    /// `('from', 'to')`.
    TimeRange,
    /// `(@qb TRUE)`.
    Boolean,
    /// `(@qb)`.
    Nullary,
    /// Nothing.
    Bare,
    /// `(@qb OLAP)`.
    QueryType,
    /// `(@qb TIKV[t1], TIFLASH[t2])`.
    Storage,
    /// The name of no hint: a number, names or an assignment, unsupported.
    Unknown,
    /// A word that no hint has as its name.
    Reserved,
}

/// Go `hintTokenMap`, by what the grammar does with the word.
fn hint_shape(upper: &str) -> HintShape {
    match upper {
        "JOIN_FIXED_ORDER" => HintShape::UnsupportedNullary,
        "JOIN_ORDER" | "JOIN_PREFIX" | "JOIN_SUFFIX" => HintShape::UnsupportedJoinOrder,
        "BKA" | "NO_BKA" | "BNL" | "NO_BNL" | "NO_MERGE" => HintShape::UnsupportedTables,
        "MERGE_JOIN" | "TIDB_SMJ" | "NO_MERGE_JOIN" | "BROADCAST_JOIN" | "SHUFFLE_JOIN"
        | "INL_JOIN" | "TIDB_INLJ" | "INDEX_JOIN" | "NO_INDEX_JOIN" | "MERGE"
        | "INL_HASH_JOIN" | "INDEX_HASH_JOIN" | "NO_INDEX_HASH_JOIN" | "SWAP_JOIN_INPUTS"
        | "NO_SWAP_JOIN_INPUTS" | "INL_MERGE_JOIN" | "INDEX_MERGE_JOIN"
        | "NO_INDEX_MERGE_JOIN" | "HASH_JOIN" | "TIDB_HJ" | "NO_HASH_JOIN"
        | "HASH_JOIN_BUILD" | "HASH_JOIN_PROBE" | "HYPO_INDEX" => HintShape::Tables,
        "LEADING" => HintShape::Leading,
        "INDEX_MERGE" | "MRR" | "NO_MRR" | "NO_ICP" | "NO_RANGE_OPTIMIZATION" => {
            HintShape::UnsupportedIndex
        }
        "USE_INDEX" | "IGNORE_INDEX" | "USE_INDEX_MERGE" | "FORCE_INDEX" | "ORDER_INDEX"
        | "NO_ORDER_INDEX" | "INDEX_LOOKUP_PUSHDOWN" | "NO_INDEX_LOOKUP_PUSHDOWN"
        | "TIFLASH_LM_FILTER" | "SKIP_SCAN" => HintShape::Index,
        "NO_SKIP_SCAN" => HintShape::NoSkipScan,
        "SEMIJOIN" | "NO_SEMIJOIN" => HintShape::UnsupportedSubquery,
        "MAX_EXECUTION_TIME" | "NTH_PLAN" => HintShape::Number,
        "SET_VAR" => HintShape::SetVar,
        "RESOURCE_GROUP" => HintShape::ResourceGroup,
        "QB_NAME" => HintShape::QbName,
        "MEMORY_QUOTA" => HintShape::MemoryQuota,
        "TIME_RANGE" => HintShape::TimeRange,
        "USE_TOJA" | "USE_CASCADES" => HintShape::Boolean,
        "USE_PLAN_CACHE" | "HASH_AGG" | "MPP_1PHASE_AGG" | "MPP_2PHASE_AGG" | "STREAM_AGG"
        | "AGG_TO_COP" | "LIMIT_TO_COP" | "NO_INDEX_MERGE" | "READ_CONSISTENT_REPLICA"
        | "IGNORE_PLAN_CACHE" | "STRAIGHT_JOIN" | "SEMI_JOIN_REWRITE" | "NO_DECORRELATE" => {
            HintShape::Nullary
        }
        "WRITE_SLOW_LOG" => HintShape::Bare,
        "QUERY_TYPE" => HintShape::QueryType,
        "READ_FROM_STORAGE" => HintShape::Storage,
        "OLAP" | "OLTP" | "TIKV" | "TIFLASH" | "PARTITION" | "FALSE" | "TRUE" | "MB" | "GB"
        | "DUPSWEEDOUT" | "FIRSTMATCH" | "LOOSESCAN" | "MATERIALIZATION" => HintShape::Reserved,
        _ => HintShape::Unknown,
    }
}

/// A syntax error at the token `pos`, with a grammar action's own message.
struct HintSyntaxError {
    pos: usize,
    message: &'static str,
}

type HintResult<T> = Result<T, HintSyntaxError>;

struct HintParser<'sql> {
    /// The token cursor.
    cursor: Parser<'sql>,
    /// Where the text after `/*+` starts.
    start: (usize, usize),
    warnings: Vec<HintDiagnostic>,
    depth_error: Option<ParseError>,
}

impl<'sql> HintParser<'sql> {
    fn new(comment: &'sql str, sql_mode: SqlMode, (line, column): (usize, usize)) -> Self {
        // The closing `*/` stays: the scanner reads it before the end.
        let text = comment.get(3..).unwrap_or_default();
        let tokens = Lexer::new(text).with_sql_mode(sql_mode).with_hint_mode().tokenize_borrowed();
        Self {
            depth_error: parentheses_depth_error(&tokens),
            cursor: Parser::over_hint_tokens(text, tokens, sql_mode),
            start: (line, column + 3),
            warnings: Vec::new(),
        }
    }

    /// Go `hintParser.parse`: the hints and the warnings, or the errors alone.
    fn parse(&mut self) -> (Vec<Hint>, Vec<HintDiagnostic>) {
        if self.depth_error.is_some() {
            return (Vec::new(), Vec::new());
        }
        match self.parse_hint_list() {
            Ok(hints) => (hints, std::mem::take(&mut self.warnings)),
            Err(error) => {
                let mut errors = Vec::new();
                errors.extend(self.token_error(&self.cursor.toks[error.pos]));
                errors.push(self.syntax_error(&error));
                (Vec::new(), errors)
            }
        }
    }

    /// Go `hintScanner.Errorf`.
    fn syntax_error(&self, error: &HintSyntaxError) -> HintDiagnostic {
        let text = self.cursor.source;
        let token = &self.cursor.toks[error.pos];
        let (line, column) = advance_line_column(self.start, text, token.end_offset);
        let (near, total) = near_excerpt(text, token.offset);
        HintDiagnostic::classed(
            &parser_errors::ERR_PARSE,
            format!(
                "Optimizer hint syntax error at line {line} column {column} near \"{near}\"{} {total}",
                error.message
            ),
        )
    }

    /// The error Go's `hintScanner.Lex` raises for a token no hint takes.
    fn token_error(&self, token: &BorrowedToken<'_>) -> Option<HintDiagnostic> {
        // The numbers are goyacc's for `parser.y`; Go writes them.
        let raw = self.raw(token);
        let (kind, literal, number) = match token.kind {
            TokenKind::IntLit | TokenKind::DecLit if raw.bytes().all(|byte| byte.is_ascii_digit()) => {
                return raw.parse::<u64>().is_err().then(|| {
                    HintDiagnostic::classed(
                        &parser_errors::ERR_WARN_OPTIMIZER_HINT_INVALID_INTEGER,
                        format!("integer value is out of range in '{raw}'"),
                    )
                });
            }
            TokenKind::DecLit => ("decimal number", raw, 58246),
            TokenKind::FloatLit => ("floating point number", raw, 58245),
            TokenKind::BitLit if !raw.starts_with("0b") => ("bit-value literal", raw, 58249),
            TokenKind::HexLit if !raw.starts_with("0x") => ("hexadecimal literal", raw, 58248),
            TokenKind::Invalid if raw.starts_with('.') => ("unknown token", raw, 57357),
            TokenKind::Invalid => ("unknown token", "", 57357),
            TokenKind::CharsetIntroducer if self.word(token).is_none() => {
                ("unknown token", "utf8", 57353)
            }
            TokenKind::UserVar if raw.starts_with("@@") => ("unknown token", raw, 57356),
            TokenKind::Keyword if raw == "\\N" => ("unknown token", raw, 57504),
            TokenKind::Op => {
                let number = match raw {
                    "&&" => 57359,
                    "||" => 57360,
                    "&^" => 58250,
                    ":=" => 58251,
                    ">=" => 58253,
                    "<=" => 58254,
                    "->" => 58255,
                    "->>" => 58256,
                    "<<" => 58257,
                    "!=" => 58258,
                    "<>" => 58259,
                    "<=>" => 58260,
                    "?" => 58261,
                    ">>" => 58262,
                    _ => return None,
                };
                ("unknown token", if raw.starts_with("->") { "" } else { raw }, number)
            }
            _ => return None,
        };
        Some(HintDiagnostic::classed(
            &parser_errors::ERR_WARN_OPTIMIZER_HINT_INVALID_TOKEN,
            format!("Cannot use {kind} '{literal}' (tok = {number}) in an optimizer hint"),
        ))
    }

    fn raw(&self, token: &BorrowedToken<'_>) -> &'sql str {
        &self.cursor.source[token.offset..token.end_offset]
    }

    /// The name `token` is, and whether it may be a keyword.
    fn word(&self, token: &BorrowedToken<'_>) -> Option<(String, bool)> {
        let raw = self.raw(token);
        match token.kind {
            TokenKind::Ident if raw.starts_with(['`', '"']) => {
                Some((token.text.as_ref().to_owned(), false))
            }
            TokenKind::Keyword if raw == "\\N" => None,
            TokenKind::Ident | TokenKind::Keyword | TokenKind::BuiltinFunc => {
                Some((raw.to_owned(), true))
            }
            // `N'...'` reads as an introducer, `_utf8` as a word.
            TokenKind::CharsetIntroducer if raw.starts_with('_') => Some((raw.to_owned(), true)),
            TokenKind::BitLit if raw.starts_with("0b") => Some((raw.to_owned(), false)),
            TokenKind::HexLit if raw.starts_with("0x") => Some((raw.to_owned(), false)),
            _ => None,
        }
    }

    fn unexpected<T>(&self) -> HintResult<T> {
        Err(HintSyntaxError {
            pos: self.cursor.pos,
            message: "",
        })
    }

    fn accept(&mut self, op: &str) -> bool {
        let found = self.cursor.is_op(op);
        if found {
            self.cursor.advance();
        }
        found
    }

    fn expect(&mut self, op: &str) -> HintResult<()> {
        if self.accept(op) {
            return Ok(());
        }
        self.unexpected()
    }

    /// The next word when it is a keyword, in uppercase
    /// (`hintTokenMap[strings.ToUpper(lit)]`).
    fn keyword(&self) -> Option<String> {
        let (word, bare) = self.word(self.cursor.peek())?;
        bare.then(|| tidb_mysql::to_uppercase(&word))
    }

    /// Go `Identifier`: any word but PARTITION.
    fn identifier_opt(&mut self) -> Option<String> {
        let (word, bare) = self.word(self.cursor.peek())?;
        if bare && tidb_mysql::to_uppercase(&word) == "PARTITION" {
            return None;
        }
        self.cursor.advance();
        Some(word)
    }

    fn identifier(&mut self) -> HintResult<String> {
        self.identifier_opt().map_or_else(|| self.unexpected(), Ok)
    }

    /// Whether Go's `QueryBlockOpt` is not empty.
    fn at_query_block(&self) -> bool {
        let token = self.cursor.peek();
        token.kind == TokenKind::UserVar && !token.text.starts_with("@@")
    }

    /// Go `QueryBlockOpt`. A bare `@` names no query block.
    fn query_block_opt(&mut self) -> Option<String> {
        if !self.at_query_block() {
            return None;
        }
        Some(self.cursor.bumped_at_name()).filter(|name| !name.is_empty())
    }

    fn integer_opt(&mut self) -> Option<u64> {
        let token = self.cursor.peek();
        if !matches!(token.kind, TokenKind::IntLit | TokenKind::DecLit) {
            return None;
        }
        // A sign or a point is no part of Go's `intLit`.
        if !token.text.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        let value = token.text.parse().ok()?;
        self.cursor.advance();
        Some(value)
    }

    fn integer(&mut self) -> HintResult<u64> {
        self.integer_opt().map_or_else(|| self.unexpected(), Ok)
    }

    fn string(&mut self) -> HintResult<String> {
        if self.cursor.peek().kind != TokenKind::Str {
            return self.unexpected();
        }
        Ok(self.cursor.bumped_string())
    }

    /// Go `OptimizerHintList`: hints with commas between them or none.
    fn parse_hint_list(&mut self) -> HintResult<Vec<Hint>> {
        let mut hints = Vec::new();
        loop {
            self.parse_one_hint(&mut hints)?;
            if self.cursor.at_eof() {
                return Ok(hints);
            }
            self.accept(",");
        }
    }

    fn parse_one_hint(&mut self, hints: &mut Vec<Hint>) -> HintResult<()> {
        let Some((written, bare)) = self.word(self.cursor.peek()) else {
            return self.unexpected();
        };
        let name = tidb_mysql::to_uppercase(&written);
        let shape = if bare { hint_shape(&name) } else { HintShape::Unknown };
        if shape == HintShape::Reserved {
            return self.unexpected();
        }
        self.cursor.advance();
        let written_name = (written != name).then(|| written.clone());
        let kind = if shape == HintShape::Bare {
            Some(HintKind::Nullary { qb_name: None })
        } else {
            self.expect("(")?;
            if shape == HintShape::Storage {
                let qb_name = self.query_block_opt();
                // Every store's tables are a hint of their own.
                loop {
                    let (store, tables) = self.parse_storage_tables()?;
                    hints.push(Hint {
                        name: name.clone(),
                        written_name: written_name.clone(),
                        kind: HintKind::ReadFromStorage {
                            qb_name: qb_name.clone(),
                            store,
                            tables,
                        },
                    });
                    if !self.accept(",") {
                        break;
                    }
                }
                return self.expect(")");
            }
            let kind = self.parse_arguments(shape, &written)?;
            self.expect(")")?;
            kind
        };
        hints.extend(kind.map(|kind| Hint {
            name,
            written_name,
            kind,
        }));
        Ok(())
    }

    /// The arguments of the hint `written`; `None` when TiDB ignores the hint.
    fn parse_arguments(&mut self, shape: HintShape, written: &str) -> HintResult<Option<HintKind>> {
        let kind = match shape {
            HintShape::Tables => {
                let (qb_name, tables) = self.parse_table_list_opt()?;
                HintKind::Tables {
                    qb_name,
                    tables: tables.into(),
                }
            }
            HintShape::Leading => HintKind::Leading {
                qb_name: self.query_block_opt(),
                elements: self.parse_leading_list()?,
            },
            HintShape::NoSkipScan if self.cursor.is_op(")") => HintKind::Nullary { qb_name: None },
            HintShape::Index | HintShape::NoSkipScan => self.parse_index_list()?,
            HintShape::Number => HintKind::Number {
                qb_name: self.query_block_opt(),
                value: self.integer()? as i64,
            },
            HintShape::SetVar => {
                let var_name = self.identifier()?;
                self.expect("=")?;
                HintKind::SetVar {
                    var_name,
                    value: self.parse_value(true)?,
                }
            }
            HintShape::ResourceGroup => HintKind::Name {
                qb_name: None,
                name: self.identifier()?,
            },
            HintShape::QbName => {
                let qb_name = self.identifier()?;
                let mut views = Vec::new();
                if self.accept(",") {
                    loop {
                        views.push(HintTable {
                            db_name: None,
                            name: self.identifier_opt().unwrap_or_default(),
                            qb_name: self.query_block_opt(),
                            partitions: Vec::new(),
                        });
                        if !self.accept(".") {
                            break;
                        }
                    }
                }
                HintKind::QbName { qb_name, views }
            }
            HintShape::MemoryQuota => return self.parse_memory_quota(),
            HintShape::TimeRange => {
                let from = self.string()?;
                self.accept(",");
                HintKind::TimeRange {
                    from,
                    to: self.string()?,
                }
            }
            HintShape::Boolean => HintKind::Bool {
                qb_name: self.query_block_opt(),
                value: match self.keyword().as_deref() {
                    Some("TRUE") => true,
                    Some("FALSE") => false,
                    _ => return self.unexpected(),
                },
            },
            HintShape::Nullary => HintKind::Nullary {
                qb_name: self.query_block_opt(),
            },
            HintShape::QueryType => {
                let qb_name = self.query_block_opt();
                if !matches!(self.keyword().as_deref(), Some("OLAP" | "OLTP")) {
                    return self.unexpected();
                }
                HintKind::Keyword {
                    qb_name,
                    value: self.raw(self.cursor.peek()).to_owned(),
                }
            }
            HintShape::UnsupportedNullary => {
                self.query_block_opt();
                return Ok(self.warn_unsupported_hint(written));
            }
            HintShape::UnsupportedJoinOrder => {
                self.query_block_opt();
                self.parse_table_list()?;
                return Ok(self.warn_unsupported_hint(written));
            }
            HintShape::UnsupportedTables => {
                self.parse_table_list_opt()?;
                return Ok(self.warn_unsupported_hint(written));
            }
            HintShape::UnsupportedIndex => {
                self.parse_index_list()?;
                return Ok(self.warn_unsupported_hint(written));
            }
            HintShape::UnsupportedSubquery => {
                self.query_block_opt();
                self.skip_subquery_strategies()?;
                return Ok(self.warn_unsupported_hint(written));
            }
            HintShape::Unknown => {
                self.skip_unknown_arguments()?;
                return Ok(self.warn_unsupported_hint(written));
            }
            HintShape::Bare | HintShape::Storage | HintShape::Reserved => {
                unreachable!("handled by the caller")
            }
        };
        if matches!(shape, HintShape::Boolean | HintShape::QueryType) {
            self.cursor.advance();
        }
        Ok(Some(kind))
    }

    /// Go `warnUnsupportedHint`.
    fn warn_unsupported_hint(&mut self, written: &str) -> Option<HintKind> {
        self.warnings.push(HintDiagnostic::classed(
            &parser_errors::ERR_WARN_OPTIMIZER_HINT_UNSUPPORTED_HINT,
            format!("Optimizer hint {written} is not supported by TiDB and is ignored"),
        ));
        None
    }

    fn skip_subquery_strategies(&mut self) -> HintResult<()> {
        if self.cursor.is_op(")") {
            return Ok(());
        }
        loop {
            match self.keyword().as_deref() {
                Some("DUPSWEEDOUT" | "FIRSTMATCH" | "LOOSESCAN" | "MATERIALIZATION") => {
                    self.cursor.advance();
                }
                _ => return self.unexpected(),
            }
            if !self.accept(",") {
                return Ok(());
            }
        }
    }

    /// A number, an assignment, or names and a number after them.
    fn skip_unknown_arguments(&mut self) -> HintResult<()> {
        if self.at_query_block() {
            self.cursor.advance();
            return self.integer().map(|_| ());
        }
        if self.integer_opt().is_some() {
            return Ok(());
        }
        self.identifier()?;
        if self.accept("=") {
            return self.parse_value(false).map(|_| ());
        }
        loop {
            let comma = self.accept(",");
            if self.identifier_opt().is_some() {
                continue;
            }
            if self.integer_opt().is_some() || !comma {
                return Ok(());
            }
            return self.unexpected();
        }
    }

    fn parse_memory_quota(&mut self) -> HintResult<Option<HintKind>> {
        let qb_name = self.query_block_opt();
        let value = self.integer()?;
        let unit = match self.keyword().as_deref() {
            Some("MB") => 1 << 20,
            Some("GB") => 1 << 30,
            _ => return self.unexpected(),
        };
        self.cursor.advance();
        let bytes = value.checked_mul(unit).and_then(|bytes| i64::try_from(bytes).ok());
        if bytes.is_none() {
            self.warnings.push(HintDiagnostic::classed(
                &parser_errors::ERR_WARN_MEMORY_QUOTA_OVERFLOW,
                format!("Max value of MEMORY_QUOTA is {} bytes, ignore this invalid limit", i64::MAX),
            ));
        }
        Ok(bytes.map(|bytes| HintKind::MemoryQuota { qb_name, bytes }))
    }

    fn parse_storage_tables(&mut self) -> HintResult<(String, Vec<HintTable>)> {
        if !matches!(self.keyword().as_deref(), Some("TIKV" | "TIFLASH")) {
            return self.unexpected();
        }
        let store = self.raw(self.cursor.peek()).to_owned();
        self.cursor.advance();
        self.expect("[")?;
        // The hint's own query block replaces one written here.
        self.query_block_opt();
        let tables = self.parse_table_list()?;
        self.expect("]")?;
        Ok((store, tables))
    }

    /// Go `HintTableListOpt`.
    fn parse_table_list_opt(&mut self) -> HintResult<(Option<String>, Vec<HintTable>)> {
        let qb_name = self.query_block_opt();
        let tables = if self.cursor.is_op(")") {
            Vec::new()
        } else {
            self.parse_table_list()?
        };
        Ok((qb_name, tables))
    }

    fn parse_table_list(&mut self) -> HintResult<Vec<HintTable>> {
        let mut tables = vec![self.parse_table()?];
        while self.accept(",") {
            tables.push(self.parse_table()?);
        }
        Ok(tables)
    }

    /// Go `HintTable`.
    fn parse_table(&mut self) -> HintResult<HintTable> {
        let mut name = self.identifier()?;
        let mut db_name = None;
        if self.accept(".") {
            db_name = Some(std::mem::replace(&mut name, self.identifier()?));
        }
        let qb_name = self.query_block_opt();
        let mut partitions = Vec::new();
        if self.keyword().as_deref() == Some("PARTITION") {
            self.cursor.advance();
            self.expect("(")?;
            partitions.push(self.identifier()?);
            loop {
                let comma = self.accept(",");
                match self.identifier_opt() {
                    Some(partition) => partitions.push(partition),
                    None if comma => return self.unexpected(),
                    None => break,
                }
            }
            self.expect(")")?;
        }
        Ok(HintTable {
            db_name,
            name,
            qb_name,
            partitions,
        })
    }

    /// Go `LeadingTableList`, whose nesting only the parentheses limit bounds.
    fn parse_leading_list(&mut self) -> HintResult<Vec<LeadingElement>> {
        let mut outer = Vec::new();
        let mut elements = Vec::new();
        loop {
            if self.accept("(") {
                outer.push(std::mem::take(&mut elements));
                continue;
            }
            elements.push(LeadingElement::Table(self.parse_table()?));
            while !self.accept(",") {
                let Some(parent) = outer.pop() else {
                    return Ok(elements);
                };
                self.expect(")")?;
                let group = std::mem::replace(&mut elements, parent);
                elements.push(LeadingElement::Group(group));
            }
        }
    }

    /// Go `HintIndexList`.
    fn parse_index_list(&mut self) -> HintResult<HintKind> {
        let qb_name = self.query_block_opt();
        let table = self.parse_table()?;
        self.accept(",");
        let mut indexes = Vec::new();
        if let Some(index) = self.identifier_opt() {
            indexes.push(index);
            while self.accept(",") {
                indexes.push(self.identifier()?);
            }
        }
        Ok(HintKind::Index {
            qb_name,
            table,
            indexes,
        })
    }

    /// Go `Value`. The scanner takes a fraction for SET_VAR alone.
    fn parse_value(&mut self, set_var: bool) -> HintResult<String> {
        if self.cursor.peek().kind == TokenKind::Str {
            return self.string();
        }
        if let Some(word) = self.identifier_opt() {
            return Ok(word);
        }
        let negative = self.cursor.is_op("-");
        if negative || self.cursor.is_op("+") {
            self.cursor.advance();
        }
        let sign = if negative { "-" } else { "" };
        if let Some(value) = self.integer_opt() {
            if negative && value > 1 << 63 && self.cursor.is_op(")") {
                // Go gets here once it has read the `)`.
                return Err(HintSyntaxError {
                    pos: self.cursor.pos,
                    message: "the Signed Value should be at the range of [-9223372036854775808, 9223372036854775807].",
                });
            }
            // Go prints `-int64(0)` as 0.
            return Ok(if value == 0 { "0".to_owned() } else { format!("{sign}{value}") });
        }
        let token = self.cursor.peek();
        // A run of digits here is an integer out of range.
        let fraction = matches!(token.kind, TokenKind::DecLit | TokenKind::FloatLit)
            && !token.text.bytes().all(|byte| byte.is_ascii_digit());
        if !set_var || !fraction {
            return self.unexpected();
        }
        let value = format!("{sign}{}", token.text);
        self.cursor.advance();
        Ok(value)
    }
}
