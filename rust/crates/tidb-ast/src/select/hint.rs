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

//! Index hints and optimizer hints, mirroring Go's `IndexHint` in
//! `pkg/parser/ast/dml.go` and the `TableOptimizerHint` grammar in
//! `pkg/parser/hintparser.y`.

use super::*;
use std::sync::Arc;

/// A statement's optimizer hints or their table arguments. Clones retain
/// the parsed contents until an AST visitor or binding mutates its copy.
#[derive(Clone)]
pub struct HintList<T = Hint>(Option<Arc<Vec<T>>>);

impl<T> Default for HintList<T> {
    fn default() -> Self {
        Self(None)
    }
}

impl<T: Clone> HintList<T> {
    /// Append an element to this list.
    pub fn push(&mut self, value: T) {
        Arc::make_mut(self.0.get_or_insert_with(Arc::default)).push(value);
    }

    /// Keep the elements accepted by the predicate, in source order.
    pub fn retain(&mut self, keep: impl FnMut(&T) -> bool) {
        if let Some(values) = &mut self.0 {
            Arc::make_mut(values).retain(keep);
        }
    }
}

impl<T> From<Vec<T>> for HintList<T> {
    fn from(values: Vec<T>) -> Self {
        Self((!values.is_empty()).then(|| Arc::new(values)))
    }
}

impl<T> std::ops::Deref for HintList<T> {
    type Target = [T];

    fn deref(&self) -> &[T] {
        self.0.as_ref().map_or(&[], |values| values.as_slice())
    }
}

impl<T: Clone> std::ops::DerefMut for HintList<T> {
    fn deref_mut(&mut self) -> &mut [T] {
        self.0
            .as_mut()
            .map_or(&mut [], |values| Arc::make_mut(values).as_mut_slice())
    }
}

impl<T> AsRef<[T]> for HintList<T> {
    fn as_ref(&self) -> &[T] {
        self
    }
}

impl<'a, T> IntoIterator for &'a HintList<T> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<T: Clone> IntoIterator for HintList<T> {
    type Item = T;
    type IntoIter = std::vec::IntoIter<T>;

    fn into_iter(self) -> Self::IntoIter {
        self.0
            .map(Arc::unwrap_or_clone)
            .unwrap_or_default()
            .into_iter()
    }
}

impl<T: PartialEq> PartialEq for HintList<T> {
    fn eq(&self, other: &Self) -> bool {
        self[..] == other[..]
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for HintList<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self[..].fmt(f)
    }
}

/// One `USE`/`FORCE`/`IGNORE INDEX` hint — see [`TableRef::hints`]'s own
/// doc for the execution-time scope boundary.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexHint {
    /// `USE` / `FORCE` / `IGNORE`.
    pub kind: IndexHintKind,
    /// The optional `FOR JOIN`/`FOR ORDER BY`/`FOR GROUP BY` scope
    /// qualifier restricting when the hint applies; `All` if omitted.
    pub scope: IndexHintScope,
    /// The hinted index names — may be EMPTY (`USE INDEX ()` is real,
    /// valid MySQL grammar meaning "use no index at all," confirmed via
    /// `godump restore`), and each name may be a keyword-shaped
    /// identifier (`primary`, `key`, `asc`, ... all confirmed valid via
    /// `godump restore`).
    pub indexes: Vec<String>,
}

/// [`IndexHint`]'s own kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexHintKind {
    /// `USE INDEX` (or the `USE KEY` synonym, which normalizes to this on
    /// restore, confirmed via `godump restore`).
    Use,
    /// `FORCE INDEX` (or `FORCE KEY`).
    Force,
    /// `IGNORE INDEX` (or `IGNORE KEY`).
    Ignore,
}

/// [`IndexHint`]'s own optional scope qualifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexHintScope {
    /// No `FOR ...` qualifier written — the hint applies everywhere.
    All,
    /// `FOR JOIN`.
    Join,
    /// `FOR ORDER BY`.
    OrderBy,
    /// `FOR GROUP BY`.
    GroupBy,
}

/// One optimizer hint from a `SELECT`'s own `/*+ ... */` comment. Its
/// argument variants mirror `pkg/parser/hintparser.go`: table, index,
/// leading-tree, boolean, numeric, query-block, storage, statement, and
/// nullary shapes. Malformed occurrences are diagnosed and omitted by the
/// hint parser, as in Go; names routed to Go's unsupported-hint parser are
/// likewise diagnosed and omitted rather than represented here.
#[derive(Debug, Clone)]
pub struct Hint {
    /// The canonical (uppercase) hint name.
    pub name: String,
    /// Go `HintName.O`: the name as written when its case differs from
    /// `name`; `None` for a hint built in code. Only a flags-0 restore
    /// ([`Hint::restore_unflagged`]) reads it.
    pub written_name: Option<String>,
    /// The hint's own argument shape and payload.
    pub kind: HintKind,
}

/// Go compares hint names by `HintName.L`; the written case is not part of
/// a hint's identity.
impl PartialEq for Hint {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && self.kind == other.kind
    }
}

/// [`Hint`]'s own argument shape.
#[derive(Debug, Clone, PartialEq)]
pub enum HintKind {
    /// An optional query-block name beyond an optional `(...)` — ALWAYS
    /// restores WITH parens regardless of whether the source wrote them
    /// or not (confirmed via `godump restore`: bare `STRAIGHT_JOIN` and
    /// `STRAIGHT_JOIN()` both restore as `STRAIGHT_JOIN()`).
    Nullary {
        /// The optional `@query_block_name` inside the parentheses.
        qb_name: Option<String>,
    },
    /// `NAME([@qb_name] table1, table2, ...)` — a join or aggregate-
    /// pushdown hint; the table list may be empty (`NAME()`). The
    /// leading query-block name is OPTIONAL and, unlike
    /// [`HintTable`]'s own per-table `@qb_name` SUFFIX, is a hint-level
    /// PREFIX read directly from `pkg/parser/hintparser.go`'s
    /// `parseTableLevelHint` (calls the SAME shared `parseQBName()`
    /// [`HintKind::Number`] and [`HintKind::QbName`] already use,
    /// immediately after `(`, before the table list) — confirmed via
    /// `godump restore`: `HASH_JOIN(@sel_1 t2)` restores as `` HASH_JOIN
    /// (@`sel_1` `t2`) ``, the qb name back-quoted, space-separated,
    /// BEFORE the tables. `LEADING` uses [`HintKind::Leading`] because its
    /// recursive groups and optional prefix have a distinct restore shape.
    Tables {
        /// The optional leading query-block name.
        qb_name: Option<String>,
        /// The hinted tables, in written order.
        tables: HintList<HintTable>,
    },
    /// `LEADING([@qb_name] table|(...), ...)` keeps its recursive join-order
    /// tree so restore preserves nested parenthesized groups exactly like
    /// Go's `ast.LeadingList`, rather than flattening the table payload.
    Leading {
        /// Optional hint-level query-block prefix.
        qb_name: Option<String>,
        /// Top-level leading elements in written order.
        elements: Vec<LeadingElement>,
    },
    /// `NAME([@qb_name] table [, idx1, idx2, ...])` — an index hint; `indexes` may
    /// be empty (bare `NAME(table)` is valid, unlike
    /// [`crate::IndexHint`]'s own `USE INDEX ()` shape, which requires
    /// the parens even when empty — these are syntactically unrelated
    /// grammars that happen to share a similar purpose).
    Index {
        /// Optional query-block scope prefix shared by Go's complete
        /// `parseIndexLevelHint` family.
        qb_name: Option<String>,
        /// The hinted table.
        table: HintTable,
        /// The hinted index names, in written order.
        indexes: Vec<String>,
    },
    /// `SET_VAR(name = value)`. `value` always restores as a quoted
    /// string regardless of whether the source wrote it quoted or bare
    /// (confirmed via `godump restore`: `SET_VAR(x=0)` restores as
    /// `SET_VAR(x = '0')`) — `var_name` itself restores UNQUOTED, no
    /// back-quoting (a real asymmetry: real TiDB's own restore uses
    /// `WritePlain` for the name but `WriteString` for the value).
    SetVar {
        /// The session variable's name, as written.
        var_name: String,
        /// The assigned value's own text, as written (case/quoting as
        /// typed — restore always re-quotes it regardless).
        value: String,
    },
    /// `NAME(TRUE)` / `NAME(FALSE)` — `USE_TOJA`/`USE_CASCADES`. Restores
    /// as uppercase `TRUE`/`FALSE` regardless of the source's own casing
    /// (confirmed via `godump restore`: `USE_TOJA(true)` restores as
    /// `USE_TOJA(TRUE)`). Anything other than the `TRUE`/`FALSE` keyword
    /// inside the parens is diagnosed and omitted by the hint parser.
    Bool {
        /// Optional hint-level query block.
        qb_name: Option<String>,
        /// Boolean argument.
        value: bool,
    },
    /// `NAME(identifier)` — `RESOURCE_GROUP`. A single BARE identifier
    /// argument, always back-quoted on restore. An optional query-block
    /// prefix precedes the identifier; a suffix on the identifier is invalid.
    Name {
        /// Optional hint-level query block.
        qb_name: Option<String>,
        /// Identifier argument.
        name: String,
    },
    /// `QUERY_TYPE([@qb] OLAP|OLTP)`.
    Keyword {
        /// Optional hint-level query block.
        qb_name: Option<String>,
        /// Canonical keyword value.
        value: String,
    },
    /// `MEMORY_QUOTA([@qb] n MB|GB)`, stored in bytes.
    MemoryQuota {
        /// Optional hint-level query block.
        qb_name: Option<String>,
        /// Quota in bytes.
        bytes: i64,
    },
    /// `TIME_RANGE(from, to)`.
    TimeRange {
        /// Inclusive start text.
        from: String,
        /// Inclusive end text.
        to: String,
    },
    /// `NAME([@qb_name] N)` — `MAX_EXECUTION_TIME`/`NTH_PLAN`, a plain
    /// integer argument with an OPTIONAL leading query-block name
    /// (confirmed via `godump restore`: `MAX_EXECUTION_TIME(@sel_1 10)`
    /// restores as `` MAX_EXECUTION_TIME(@`sel_1` 10) ``, the qb name
    /// back-quoted, space-separated, BEFORE the number — unlike
    /// [`HintTable`]'s own `name@qb_name` SUFFIX shape, this is a
    /// PREFIX). Read directly from `pkg/parser/hintparser.go`'s
    /// `parseMaxExecTimeHint`/`parseNthPlanHint`, both of which call the
    /// SAME shared `parseQBName()` immediately after `(`, before the
    /// mandatory integer.
    Number {
        /// The optional leading query-block name.
        qb_name: Option<String>,
        /// The integer argument.
        value: i64,
    },
    /// `QB_NAME(name [, ViewNameList])` — defines a query-block name,
    /// optionally scoped to a dot-separated view path. `ViewNameList` is
    /// `ViewName ('.' ViewName)*`; each entry is either
    /// `name[@sel_N]` or a bare `@sel_N`. This mirrors
    /// `pkg/parser/hintparser.go`'s `parseQBNameHint`, whose planner
    /// consumes the path one view at a time during nested-view
    /// resolution.
    ///
    /// Restore is a real asymmetry from every OTHER hint here: `qb_name`
    /// restores WITHOUT a leading `@`, and the separator before the path
    /// is `` " , " `` (a space, then comma-space). Individual path
    /// entries restore with `` ". " `` between them, exactly as
    /// `TableOptimizerHint.Restore` does in `pkg/parser/ast/misc.go`.
    QbName {
        /// The query-block name being defined.
        qb_name: String,
        /// The optional nested-view path, in written order. A bare
        /// `@sel_N` entry has an empty [`HintTable::name`] and a present
        /// [`HintTable::qb_name`].
        views: Vec<HintTable>,
    },
    /// `READ_FROM_STORAGE([@qb_name] TIKV[table, ...])`. Go's parser makes a
    /// hint of its own for every engine the source lists.
    ReadFromStorage {
        /// The optional leading query-block name.
        qb_name: Option<String>,
        /// `TIKV` or `TIFLASH`, as written.
        store: String,
        /// The hinted tables, in written order.
        tables: Vec<HintTable>,
    },
}

/// One table argument inside a [`Hint`] — a distinct shape from
/// [`crate::TableRef`] (no alias; a hint table argument is a bare name plus
/// optional schema, query-block, and partition qualifiers).
#[derive(Debug, Clone, PartialEq)]
pub struct HintTable {
    /// An optional `db.` schema qualifier, restoring as `` `db`. ``
    /// before the table name (confirmed via `godump restore`:
    /// `` READ_FROM_STORAGE(TIKV[`s`.`t`]) `` preserves the schema).
    /// Only ever populated by [`HintKind::ReadFromStorage`]'s own
    /// parsing so far — every OTHER hint table list in the real-TiDB
    /// integration-test corpus this project measures coverage against
    /// only ever uses unqualified names, so `None` elsewhere.
    pub db_name: Option<String>,
    /// The table name. It is empty only for a bare `@sel_N` entry in
    /// [`HintKind::QbName`]'s view path; restore preserves that empty
    /// slot as ```` before the query-block suffix.
    pub name: String,
    /// An optional `@query_block_name` suffix, restoring as `` @`name` ``
    /// (confirmed via `godump restore`: the query-block name is
    /// back-quoted too, not bare).
    pub qb_name: Option<String>,
    /// Optional partition list.
    pub partitions: Vec<String>,
}

/// One recursive element of a `LEADING` hint. Go retains nested lists in
/// `ast.LeadingList` while also exposing a flattened `Tables` convenience
/// slice; restore uses this tree, so the Rust AST does too.
#[derive(Debug, Clone, PartialEq)]
pub enum LeadingElement {
    /// A single hinted table.
    Table(HintTable),
    /// A parenthesized nested leading group.
    Group(Vec<LeadingElement>),
}

/// How Go's `RestoreCtx.WriteKeyWord` cases a keyword: `strings.ToUpper` /
/// `strings.ToLower` under the keyword-case flags, as written otherwise.
#[derive(Clone, Copy)]
enum KeywordCase {
    Upper,
    Lower,
    Written,
}

impl KeywordCase {
    fn apply(self, keyword: &str) -> String {
        match self {
            Self::Upper => tidb_mysql::to_uppercase(keyword),
            Self::Lower => tidb_mysql::to_lowercase(keyword),
            Self::Written => keyword.to_owned(),
        }
    }
}

/// How a hint's names and keywords restore.
#[derive(Clone, Copy)]
struct HintStyle {
    keyword_case: KeywordCase,
    back_quotes: bool,
    schema_names: bool,
}

impl HintStyle {
    const DEFAULT: Self = Self {
        keyword_case: KeywordCase::Upper,
        back_quotes: true,
        schema_names: true,
    };

    fn write_name(self, out: &mut String, name: &str) {
        if self.back_quotes {
            out.push_str(&back_quote(name));
        } else {
            out.push_str(name);
        }
    }

    /// `@qb `, when the hint names a query block.
    fn write_query_block(self, out: &mut String, qb_name: Option<&str>) {
        if let Some(qb_name) = qb_name.filter(|name| !name.is_empty()) {
            out.push('@');
            self.write_name(out, qb_name);
            out.push(' ');
        }
    }
}

fn restore_hint_tables(out: &mut String, tables: &[HintTable], style: HintStyle) {
    for (index, table) in tables.iter().enumerate() {
        if index > 0 {
            out.push_str(", ");
        }
        table.restore_into(out, style);
    }
}

/// Go `LeadingList.RestoreWithQB`: the hint's query block goes to the first
/// table, however deep.
fn restore_leading_elements(
    out: &mut String,
    elements: &[LeadingElement],
    mut qb_name: Option<&str>,
    style: HintStyle,
) {
    for (index, element) in elements.iter().enumerate() {
        if index > 0 {
            out.push_str(", ");
        }
        match element {
            LeadingElement::Table(table) => {
                style.write_query_block(out, qb_name.take());
                table.restore_into(out, style);
            }
            LeadingElement::Group(group) => {
                out.push('(');
                restore_leading_elements(out, group, qb_name.take(), style);
                out.push(')');
            }
        }
    }
}

/// The first table of a `LEADING` hint, however deep.
fn first_leading_table(mut elements: &[LeadingElement]) -> Option<&HintTable> {
    loop {
        match elements.first()? {
            LeadingElement::Table(table) => return Some(table),
            LeadingElement::Group(group) => elements = group,
        }
    }
}

impl Hint {
    /// The hint's canonical SQL text (Go `TableOptimizerHint.Restore`).
    pub fn restore(&self) -> String {
        let mut out = String::new();
        self.restore_into(&mut out);
        out
    }

    /// Go `TableOptimizerHint.Restore` under `format.NewRestoreCtx(0, ...)`
    /// (ParsePlanHints's "Please specify the table names" warning): the
    /// name keeps its written case and names are not back-quoted.
    pub fn restore_unflagged(&self) -> String {
        let mut out = String::new();
        let style = HintStyle {
            keyword_case: KeywordCase::Written,
            back_quotes: false,
            schema_names: true,
        };
        self.restore_into_styled(&mut out, self.written_name(), style);
        out
    }

    pub(crate) fn restore_into(&self, out: &mut String) {
        self.restore_into_styled(out, &self.name, HintStyle::DEFAULT);
    }

    /// Go `ctx.WriteKeyWord(n.HintName.String())`: the written name unless a
    /// keyword-case flag recases it, as a binding's restore (no case flag)
    /// keeps `use_index` lowercase.
    pub(crate) fn restore_into_with_context(&self, out: &mut String, context: &RestoreContext) {
        let flags = context.flags();
        let case = if flags.has_keyword_uppercase() {
            KeywordCase::Upper
        } else if flags.has_keyword_lowercase() {
            KeywordCase::Lower
        } else {
            KeywordCase::Written
        };
        let lowered;
        let hint_name = match case {
            KeywordCase::Upper => &self.name,
            KeywordCase::Lower => {
                lowered = tidb_mysql::to_lowercase(self.written_name());
                &lowered
            }
            KeywordCase::Written => self.written_name(),
        };
        let style = HintStyle {
            keyword_case: case,
            back_quotes: flags.contains(crate::RestoreFlags::NAME_BACK_QUOTES),
            schema_names: !flags.contains(crate::RestoreFlags::WITHOUT_SCHEMA_NAME),
        };
        self.restore_into_styled(out, hint_name, style);
    }

    /// Go `HintName.O` (`HintName.String()`): the name as written.
    pub fn written_name(&self) -> &str {
        self.written_name.as_deref().unwrap_or(&self.name)
    }

    /// Go `HintName.L`: `strings.ToLower` of the name as written. Go's hint
    /// lexer finds the hint's token by `strings.ToUpper` of the written
    /// name, but every consumer then switches on this lowered spelling, so a
    /// name such as `HA\u{17F}H_JOIN` (Go uppercases `\u{17F}` to `S`) parses as
    /// HASH_JOIN yet matches no hint.
    pub fn lower_name(&self) -> String {
        tidb_mysql::to_lowercase(self.written_name())
    }

    /// The query-block prefix targeted by this hint.
    pub fn target_qb_name(&self) -> Option<&str> {
        match &self.kind {
            HintKind::Nullary { qb_name }
            | HintKind::Tables { qb_name, .. }
            | HintKind::Leading { qb_name, .. }
            | HintKind::Index { qb_name, .. }
            | HintKind::Bool { qb_name, .. }
            | HintKind::Name { qb_name, .. }
            | HintKind::Keyword { qb_name, .. }
            | HintKind::MemoryQuota { qb_name, .. }
            | HintKind::Number { qb_name, .. }
            | HintKind::ReadFromStorage { qb_name, .. } => qb_name.as_deref(),
            HintKind::SetVar { .. } | HintKind::TimeRange { .. } | HintKind::QbName { .. } => None,
        }
    }

    fn restore_into_styled(&self, out: &mut String, hint_name: &str, style: HintStyle) {
        out.push_str(hint_name);
        out.push('(');
        // Go's scanner knows a hint by its uppercase name, but `Restore` by
        // the lowercase one, which for `HA\u{17F}H_JOIN` is no hint's: only
        // the query block is written.
        let known = self.written_name.as_deref().is_none_or(|written| {
            written.is_ascii() || tidb_mysql::lowercase_equal(written, &self.name)
        });
        let qb_name = self.target_qb_name();
        if known {
            self.restore_arguments(out, qb_name, style);
        } else {
            style.write_query_block(out, qb_name);
        }
        out.push(')');
    }

    fn restore_arguments(&self, out: &mut String, qb_name: Option<&str>, style: HintStyle) {
        match &self.kind {
            // The hint-level query block goes to the first table, unless that
            // names its own.
            HintKind::Leading { elements, .. } => {
                let on_table = first_leading_table(elements).is_some_and(|table| table.qb_name.is_some());
                let qb_name = qb_name.filter(|_| !on_table);
                return restore_leading_elements(out, elements, qb_name, style);
            }
            // These hints end right after the query block.
            HintKind::Nullary { .. } | HintKind::Tables { .. }
                if !matches!(self.name.as_str(), "SEMI_JOIN_REWRITE" | "WRITE_SLOW_LOG")
                    && (self.name == "MERGE" || matches!(self.kind, HintKind::Nullary { .. })) =>
            {
                if let Some(qb_name) = qb_name {
                    out.push('@');
                    style.write_name(out, qb_name);
                }
                return;
            }
            _ => style.write_query_block(out, qb_name),
        }
        match &self.kind {
            HintKind::Nullary { .. } | HintKind::Leading { .. } => {}
            // Go's `Restore` has no case for the other names.
            HintKind::Tables { tables, .. } => {
                if matches!(
                    self.name.as_str(),
                    "TIDB_HJ"
                        | "TIDB_SMJ"
                        | "TIDB_INLJ"
                        | "HASH_JOIN"
                        | "HASH_JOIN_BUILD"
                        | "HASH_JOIN_PROBE"
                        | "MERGE_JOIN"
                        | "INL_JOIN"
                        | "BROADCAST_JOIN"
                        | "SHUFFLE_JOIN"
                        | "INL_HASH_JOIN"
                        | "INL_MERGE_JOIN"
                        | "NO_HASH_JOIN"
                        | "NO_MERGE_JOIN"
                        | "NO_INDEX_JOIN"
                        | "NO_INDEX_HASH_JOIN"
                        | "NO_INDEX_MERGE_JOIN"
                ) {
                    restore_hint_tables(out, tables, style);
                }
            }
            HintKind::Index { table, indexes, .. } => {
                table.restore_into(out, style);
                // Go writes the space with or without an index, but for
                // NO_SKIP_SCAN.
                let first = match self.name.as_str() {
                    "TIFLASH_LM_FILTER" => ", ",
                    "NO_SKIP_SCAN" => " ",
                    _ => {
                        out.push(' ');
                        ""
                    }
                };
                for (i, index) in indexes.iter().enumerate() {
                    out.push_str(if i == 0 { first } else { ", " });
                    style.write_name(out, index);
                }
            }
            HintKind::SetVar { var_name, value } => {
                out.push_str(var_name);
                out.push_str(" = '");
                out.push_str(&double_quotes(value));
                out.push('\'');
            }
            HintKind::Bool { value, .. } => out.push_str(if *value { "TRUE" } else { "FALSE" }),
            HintKind::Name { name, .. } => style.write_name(out, name),
            HintKind::Keyword { value, .. } => out.push_str(&style.keyword_case.apply(value)),
            HintKind::MemoryQuota { bytes, .. } => {
                out.push_str(&(bytes / 1_048_576).to_string());
                out.push_str(" MB");
            }
            HintKind::TimeRange { from, to } => {
                out.push('\'');
                out.push_str(&double_quotes(from));
                out.push_str("', '");
                out.push_str(&double_quotes(to));
                out.push('\'');
            }
            HintKind::Number { .. } => out.push_str(&self.number_text()),
            HintKind::QbName { qb_name, views } => {
                style.write_name(out, qb_name);
                if !views.is_empty() {
                    out.push_str(" , ");
                    for (i, view) in views.iter().enumerate() {
                        if i > 0 {
                            out.push_str(". ");
                        }
                        view.restore_into(out, style);
                    }
                }
            }
            HintKind::ReadFromStorage { store, tables, .. } => {
                out.push_str(&style.keyword_case.apply(store));
                out.push('[');
                restore_hint_tables(out, tables, style);
                out.push(']');
            }
        }
    }

    /// The argument of `MAX_EXECUTION_TIME`, which Go keeps unsigned, or of
    /// `NTH_PLAN`, which it keeps signed.
    pub fn number_text(&self) -> String {
        match self.kind {
            HintKind::Number { value, .. } if self.name == "NTH_PLAN" => value.to_string(),
            HintKind::Number { value, .. } => (value as u64).to_string(),
            _ => String::new(),
        }
    }
}

impl HintTable {
    fn restore_into(&self, out: &mut String, style: HintStyle) {
        if let Some(db) = self.db_name.as_deref().filter(|_| style.schema_names) {
            style.write_name(out, db);
            out.push('.');
        }
        style.write_name(out, &self.name);
        if let Some(qb) = &self.qb_name {
            out.push('@');
            style.write_name(out, qb);
        }
        if !self.partitions.is_empty() {
            out.push_str(match style.keyword_case {
                KeywordCase::Lower => " partition(",
                _ => " PARTITION(",
            });
            for (index, partition) in self.partitions.iter().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }
                style.write_name(out, partition);
            }
            out.push(')');
        }
    }
}

// BEGIN GENERATED AST VISITOR IMPLEMENTATIONS

impl crate::Visitable for IndexHint {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            kind,
            scope,
            indexes,
        } = self;
        if !crate::Visitable::accept(kind, visitor) {
            return false;
        }
        if !crate::Visitable::accept(scope, visitor) {
            return false;
        }
        let _ = kind;
        let _ = scope;
        let _ = indexes;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            kind,
            scope,
            indexes,
        } = self;
        if !crate::Visitable::accept_ref(kind, visitor) {
            return false;
        }
        if !crate::Visitable::accept_ref(scope, visitor) {
            return false;
        }
        let _ = kind;
        let _ = scope;
        let _ = indexes;
        visitor.leave(self)
    }
}

impl crate::Visitable for IndexHintKind {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Use => {}
            Self::Force => {}
            Self::Ignore => {}
        }
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Use => {}
            Self::Force => {}
            Self::Ignore => {}
        }
        visitor.leave(self)
    }
}

impl crate::Visitable for IndexHintScope {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::All => {}
            Self::Join => {}
            Self::OrderBy => {}
            Self::GroupBy => {}
        }
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::All => {}
            Self::Join => {}
            Self::OrderBy => {}
            Self::GroupBy => {}
        }
        visitor.leave(self)
    }
}

impl crate::Visitable for Hint {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            name,
            written_name,
            kind,
        } = self;
        if !crate::Visitable::accept(kind, visitor) {
            return false;
        }
        let _ = name;
        let _ = written_name;
        let _ = kind;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            name,
            written_name,
            kind,
        } = self;
        if !crate::Visitable::accept_ref(kind, visitor) {
            return false;
        }
        let _ = name;
        let _ = written_name;
        let _ = kind;
        visitor.leave(self)
    }
}

impl crate::Visitable for HintKind {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Nullary { qb_name } => {
                let _ = qb_name;
            }
            Self::Tables { qb_name, tables } => {
                for value in tables.iter_mut() {
                    if !crate::Visitable::accept(value, visitor) {
                        return false;
                    }
                }
                let _ = qb_name;
                let _ = tables;
            }
            Self::Leading { qb_name, elements } => {
                for value in elements.iter_mut() {
                    if !crate::Visitable::accept(value, visitor) {
                        return false;
                    }
                }
                let _ = qb_name;
                let _ = elements;
            }
            Self::Index {
                qb_name,
                table,
                indexes,
            } => {
                if !crate::Visitable::accept(table, visitor) {
                    return false;
                }
                let _ = qb_name;
                let _ = table;
                let _ = indexes;
            }
            Self::SetVar { var_name, value } => {
                let _ = var_name;
                let _ = value;
            }
            Self::Bool { qb_name, value } => {
                let _ = qb_name;
                let _ = value;
            }
            Self::Name { qb_name, name } => {
                let _ = qb_name;
                let _ = name;
            }
            Self::Keyword { qb_name, value } => {
                let _ = qb_name;
                let _ = value;
            }
            Self::MemoryQuota { qb_name, bytes } => {
                let _ = qb_name;
                let _ = bytes;
            }
            Self::TimeRange { from, to } => {
                let _ = from;
                let _ = to;
            }
            Self::Number { qb_name, value } => {
                let _ = qb_name;
                let _ = value;
            }
            Self::QbName { qb_name, views } => {
                for value in views.iter_mut() {
                    if !crate::Visitable::accept(value, visitor) {
                        return false;
                    }
                }
                let _ = qb_name;
                let _ = views;
            }
            Self::ReadFromStorage {
                qb_name,
                store,
                tables,
            } => {
                for value in tables.iter_mut() {
                    if !crate::Visitable::accept(value, visitor) {
                        return false;
                    }
                }
                let _ = qb_name;
                let _ = store;
                let _ = tables;
            }
        }
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Nullary { qb_name } => {
                let _ = qb_name;
            }
            Self::Tables { qb_name, tables } => {
                for value in tables.iter() {
                    if !crate::Visitable::accept_ref(value, visitor) {
                        return false;
                    }
                }
                let _ = qb_name;
                let _ = tables;
            }
            Self::Leading { qb_name, elements } => {
                for value in elements.iter() {
                    if !crate::Visitable::accept_ref(value, visitor) {
                        return false;
                    }
                }
                let _ = qb_name;
                let _ = elements;
            }
            Self::Index {
                qb_name,
                table,
                indexes,
            } => {
                if !crate::Visitable::accept_ref(table, visitor) {
                    return false;
                }
                let _ = qb_name;
                let _ = table;
                let _ = indexes;
            }
            Self::SetVar { var_name, value } => {
                let _ = var_name;
                let _ = value;
            }
            Self::Bool { qb_name, value } => {
                let _ = qb_name;
                let _ = value;
            }
            Self::Name { qb_name, name } => {
                let _ = qb_name;
                let _ = name;
            }
            Self::Keyword { qb_name, value } => {
                let _ = qb_name;
                let _ = value;
            }
            Self::MemoryQuota { qb_name, bytes } => {
                let _ = qb_name;
                let _ = bytes;
            }
            Self::TimeRange { from, to } => {
                let _ = from;
                let _ = to;
            }
            Self::Number { qb_name, value } => {
                let _ = qb_name;
                let _ = value;
            }
            Self::QbName { qb_name, views } => {
                for value in views.iter() {
                    if !crate::Visitable::accept_ref(value, visitor) {
                        return false;
                    }
                }
                let _ = qb_name;
                let _ = views;
            }
            Self::ReadFromStorage {
                qb_name,
                store,
                tables,
            } => {
                for value in tables.iter() {
                    if !crate::Visitable::accept_ref(value, visitor) {
                        return false;
                    }
                }
                let _ = qb_name;
                let _ = store;
                let _ = tables;
            }
        }
        visitor.leave(self)
    }
}

impl crate::Visitable for HintTable {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            db_name,
            name,
            qb_name,
            partitions,
        } = self;
        let _ = db_name;
        let _ = name;
        let _ = qb_name;
        let _ = partitions;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            db_name,
            name,
            qb_name,
            partitions,
        } = self;
        let _ = db_name;
        let _ = name;
        let _ = qb_name;
        let _ = partitions;
        visitor.leave(self)
    }
}

impl crate::Visitable for LeadingElement {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Table(field_0) => {
                if !crate::Visitable::accept(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::Group(field_0) => {
                for value in field_0.iter_mut() {
                    if !crate::Visitable::accept(value, visitor) {
                        return false;
                    }
                }
                let _ = field_0;
            }
        }
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Table(field_0) => {
                if !crate::Visitable::accept_ref(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::Group(field_0) => {
                for value in field_0.iter() {
                    if !crate::Visitable::accept_ref(value, visitor) {
                        return false;
                    }
                }
                let _ = field_0;
            }
        }
        visitor.leave(self)
    }
}
// END GENERATED AST VISITOR IMPLEMENTATIONS
