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

//! `CREATE`/`ALTER`/`RENAME`/`DROP TABLE` statements and their restore.

use crate::expr::restore_keyword;
use crate::util::{back_quote, double_quotes, push_name_path};
use crate::{CiString, Expr, RestoreContext};
use serde::{Deserialize, Serialize};

mod alter;
pub use alter::cache::AlterTableCacheMode;
pub use alter::check::AlterCheck;
pub use alter::column_default::AlterColumnDefault;
pub use alter::drop_check::DropCheck;
pub use alter::drop_foreign_key::DropForeignKey;
pub use alter::drop_primary_key::DropPrimaryKey;
pub use alter::index_visibility::AlterIndexVisibility;
pub use alter::lock::{AlterTableLock, AlterTableLockMode};
pub use alter::rename_column::RenameColumn;
pub use alter::rename_index::RenameIndex;
pub use alter::ttl::AlterTableRemoveTtl;

#[path = "ddl/field_type.rs"]
mod field_type;
pub use field_type::{is_geometry_type_name, is_intrinsically_binary, type_code_of_name, ColumnType, ColumnTypeArg};

// A column definition is shared by CREATE TABLE and every column-bearing
// ALTER TABLE action. Its AST/restore behavior therefore owns a leaf of its
// own instead of coupling either statement envelope to the other.
#[path = "ddl/column.rs"]
mod column;
pub use column::{
    AutoRandomOption, ColumnDef, ColumnFormat, ColumnOption, ColumnStorage, InlineKeyKind,
    InlineKeyOption,
};

/// Go `ast.ColumnName`, as persisted inside DDL job arguments.
///
/// The parser-facing AST uses lighter source nodes, but DDL job metadata must
/// retain Go's three exported `CIStr` fields and their exact JSON names.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct ColumnName {
    /// Optional schema qualifier.
    pub schema: CiString,
    /// Optional table qualifier.
    pub table: CiString,
    /// Column identifier.
    pub name: CiString,
}

/// Go `ast.IndexPartSpecification`, as persisted in index job arguments.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct IndexPartSpecification {
    /// Column reference for an ordinary index part.
    pub column: Option<Box<ColumnName>>,
    /// Prefix length; zero means no prefix.
    pub length: i64,
    /// Descending direction marker.
    pub desc: bool,
    /// Expression payload for functional or multi-valued index parts.
    pub expr: Option<serde_json::Value>,
}

/// Go `ast.IndexOption`, as persisted in index job arguments.
///
/// `SplitOpt` and `Condition` are deliberately absent because pinned Go marks
/// both fields `json:"-"` on this structure.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct IndexOption {
    /// `KEY_BLOCK_SIZE`.
    pub key_block_size: u64,
    /// Go `IndexType` numeric value.
    pub tp: i64,
    /// Index comment.
    pub comment: String,
    /// `WITH PARSER`.
    pub full_text_parser: Option<Box<crate::FullTextParserSpec>>,
    /// The parser's name, as jobs of older servers have it.
    pub parser_name: CiString,
    /// Go `IndexVisibility` numeric value.
    pub visibility: i64,
    /// Go `PrimaryKeyType` numeric value.
    pub primary_key_tp: i64,
    /// Global-index marker.
    pub global: bool,
    /// Secondary engine attribute.
    pub secondary_engine_attr: String,
    /// On-demand columnar-replica marker.
    pub add_columnar_replica_on_demand: i64,
}

impl From<&IndexOptions> for IndexOption {
    fn from(options: &IndexOptions) -> Self {
        Self {
            key_block_size: options.key_block_size.unwrap_or(0),
            tp: options.index_type.unwrap_or(crate::IndexType::INVALID).0,
            comment: options.comment.clone().unwrap_or_default(),
            full_text_parser: options.full_text_parser.clone().map(Box::new),
            parser_name: CiString::default(),
            visibility: match options.visibility {
                None => 0,
                Some(crate::IndexVisibility::Visible) => 1,
                Some(crate::IndexVisibility::Invisible) => Self::INVISIBLE,
            },
            primary_key_tp: options.primary_key_storage.map_or(0, crate::PrimaryKeyStorage::tp),
            global: options.global,
            secondary_engine_attr: options.secondary_engine_attribute.clone().unwrap_or_default(),
            add_columnar_replica_on_demand: options.add_columnar_replica_on_demand,
        }
    }
}

impl IndexOption {
    /// Go `ast.IndexVisibilityInvisible`.
    pub const INVISIBLE: i64 = 2;

    /// Go `IndexOption.FillLegacyFullTextParserName`: names the parser for an
    /// older owner of the job, which knows STANDARD and MULTILINGUAL only.
    pub fn fill_legacy_full_text_parser_name(&mut self) {
        use crate::index_full_text::{full_text_parser_sql_name, full_text_parser_type};
        let Some(parser) = &self.full_text_parser else {
            return;
        };
        self.parser_name = match parser.parser_type.as_str() {
            known @ (full_text_parser_type::STANDARD_V1 | full_text_parser_type::MULTILINGUAL_V1) => {
                CiString::from(full_text_parser_sql_name(known))
            }
            _ => CiString::default(),
        };
    }

    /// The index's parser, as Go's
    /// `IndexOption.NormalizeLegacyFullTextParserName` leaves it: a job an
    /// older server submitted names it only.
    #[must_use]
    pub fn normalized_full_text_parser(&self) -> Option<std::borrow::Cow<'_, crate::FullTextParserSpec>> {
        use std::borrow::Cow;
        match &self.full_text_parser {
            Some(parser) => Some(Cow::Borrowed(parser)),
            None if self.parser_name.original().is_empty() => None,
            None => Some(Cow::Owned(crate::FullTextParserSpec::by_sql_name(self.parser_name.original()))),
        }
    }
}

/// Go `ast.ColumnPosition`, as persisted in column job arguments
/// (`TableColumnArgs.Pos`, `ModifyColumnArgs.Position`).
///
/// [`ColumnPosition`] is the statement form; this keeps Go's exported fields
/// and JSON names (`Tp`, `RelativeColumn`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct JobColumnPosition {
    /// Go `ColumnPositionType`: 0 none, 1 `FIRST`, 2 `AFTER`.
    pub tp: i64,
    /// The `AFTER` column.
    pub relative_column: Option<Box<ColumnName>>,
}

/// Go `ColumnName.String`: the lower-case path.
impl std::fmt::Display for ColumnName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if !self.schema.lowercase().is_empty() {
            write!(f, "{}.", self.schema.lowercase())?;
        }
        if !self.table.lowercase().is_empty() {
            write!(f, "{}.", self.table.lowercase())?;
        }
        f.write_str(self.name.lowercase())
    }
}

impl ColumnName {
    /// The column a written path names.
    #[must_use]
    pub fn from_path(path: &[crate::Name]) -> Self {
        let part = |from_end: usize| {
            path.len()
                .checked_sub(from_end)
                .map_or_else(CiString::default, |index| CiString::from(path[index].as_str()))
        };
        Self {
            schema: part(3),
            table: part(2),
            name: part(1),
        }
    }

    /// The path this column is written by.
    #[must_use]
    pub fn to_path(&self) -> crate::NamePath {
        [&self.schema, &self.table]
            .into_iter()
            .filter(|qualifier| !qualifier.original().is_empty())
            .chain([&self.name])
            .map(|part| part.original().to_owned())
            .collect()
    }
}

impl JobColumnPosition {
    /// Go `ast.ColumnPositionNone`.
    pub const NONE: i64 = 0;
    /// Go `ast.ColumnPositionFirst`.
    pub const FIRST: i64 = 1;
    /// Go `ast.ColumnPositionAfter`.
    pub const AFTER: i64 = 2;

    /// The parser's `&ast.ColumnPosition{...}` for a statement position.
    #[must_use]
    pub fn from_statement(position: &ColumnPosition) -> Self {
        match position {
            ColumnPosition::Default => Self::default(),
            ColumnPosition::First => Self {
                tp: Self::FIRST,
                relative_column: None,
            },
            ColumnPosition::After(name) => Self {
                tp: Self::AFTER,
                relative_column: Some(Box::new(ColumnName::from_path(name))),
            },
        }
    }

    /// The statement form the owner positions a column by.
    #[must_use]
    pub fn to_statement(&self) -> ColumnPosition {
        match (self.tp, &self.relative_column) {
            (Self::FIRST, _) => ColumnPosition::First,
            (Self::AFTER, Some(column)) => ColumnPosition::After(column.to_path()),
            _ => ColumnPosition::Default,
        }
    }
}

// CHECK constraints cross CREATE TABLE, ALTER TABLE, and column options, so
// their source-shaped payload and restore contract live at their own shared
// boundary rather than inside any statement or column envelope.
#[path = "ddl/check.rs"]
mod check;
pub use check::CheckConstraintDefinition;

// Table options form their own stable AST/restore domain shared by CREATE
// TABLE and ALTER TABLE. Keep that vocabulary out of this statement-family
// root so option work can proceed independently from the table envelopes.
#[path = "ddl/table_option.rs"]
mod table_option;
pub use table_option::{
    normalize_table_affinity_policy, TableOption, TABLE_AFFINITY_POLICY_AUTO,
    TABLE_AFFINITY_POLICY_FIXED,
};

// Creation-side SPLIT owns a different envelope from ALTER TABLE SPLIT: the
// table name is already carried by CREATE TABLE, and Go stores a list of
// these options directly on CreateTableStmt. Keep that boundary physical so
// future work on one form cannot accidentally reuse the other's target type.
#[path = "ddl/create_split.rs"]
mod create_split;
pub use create_split::CreateTableSplit;

// The CREATE TABLE envelope owns the statement-level ordering contract while
// its elements remain in their own shared leaves.
#[path = "ddl/create.rs"]
mod create;
pub use create::{
    CreateTableAsQuery, OnDuplicateKeyHandlingType, CreateTableStmt, CreateTableTemporary,
};

// Partition payloads are shared by CREATE/ALTER table grammar, but their
// representation and restoration form one stable subdomain of DDL rather
// than a growing tail in this statement-family module.
#[path = "ddl_partition.rs"]
mod partition;
pub use partition::{
    AddPartitionSpec, AlterPartitionAction, PartitionDefinition, PartitionDefinitionClause,
    PartitionIndexUpdate, PartitionInterval, PartitionMaintenanceOp, PartitionMethod,
    PartitionValue, SubPartitionDefinition, TablePartitioning,
};

// Index syntax is shared by standalone CREATE/DROP, CREATE TABLE constraints,
// and ALTER TABLE.  Keep its lossless source vocabulary in one leaf before
// those statement envelopes migrate to it.
#[path = "ddl_index.rs"]
mod index;
pub use index::{
    ForeignKeyConstraintDefinition, MatchType, ReferenceDef, IndexAlgorithm,
    IndexConstraintDefinition, IndexConstraintKind, IndexKind, IndexLock, IndexOnlineDdl,
    IndexOptions, IndexPreSplitRegions, IndexVisibility,
};

// `CREATE VIEW` has a distinct grammar envelope from table creation. Keep its
// algorithm/definer/security/query payload physically isolated so the view
// source family can evolve without reopening this shared DDL root.
#[path = "ddl/create_view.rs"]
mod create_view;
pub use create_view::{AlterViewStmt, CreateViewStmt};

/// A standalone `DROP INDEX [IF EXISTS] name ON table` statement.
///
/// This mirrors Go's `ast.DropIndexStmt` / `IndexLockAndAlgorithm` boundary:
/// `DEFAULT` algorithm and lock clauses are accepted but absent from the
/// canonical SQL, while non-default algorithm is restored before lock even if
/// source order was reversed. Execution remains deliberately unsupported
/// until the catalog can model index ownership and missing-index semantics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropIndexStmt {
    /// Whether Go parsed the `HYPO` modifier. Go deliberately omits this
    /// execution-only flag from `DropIndexStmt.Restore`, so canonical SQL is
    /// still `DROP INDEX ...`.
    pub is_hypo: bool,
    /// Whether a missing index is ignored.
    pub if_exists: bool,
    /// The local index name.
    pub name: String,
    /// The table that owns the index.
    pub table: crate::NamePath,
    /// The online DDL algorithm and lock mode.
    pub online: IndexOnlineDdl,
}

impl DropIndexStmt {
    pub(crate) fn restore_into_with_context(&self, out: &mut String, context: &RestoreContext) {
        out.push_str("DROP INDEX ");
        if self.if_exists {
            context.write_with_tidb_special_comment(out, "", |out| {
                out.push_str("IF EXISTS ");
            });
        }
        out.push_str(&back_quote(&self.name));
        out.push_str(" ON ");
        crate::select::restore_table_name(&self.table, out, context);
        if self.online != IndexOnlineDdl::default() {
            out.push(' ');
            self.online.restore_into(out);
        }
    }
}

/// A `RENAME TABLE old1 TO new1 [, old2 TO new2 ...]` statement — a
/// different top-level statement kind from `ALTER TABLE ... RENAME`, though
/// both rename a table. Pairs apply in written order (verified against real
/// TiDB with a 3-way swap: `a TO c, b TO a, c TO b` correctly swaps `a` and
/// `b`'s contents, matching straightforward sequential processing).
#[derive(Debug, Clone, PartialEq)]
pub struct RenameTableStmt {
    /// Each `(old_name, new_name)` pair, in written order.
    pub pairs: Vec<(crate::NamePath, crate::NamePath)>,
}

impl RenameTableStmt {
    pub(crate) fn restore_into(&self, out: &mut String, context: &crate::RestoreContext) {
        out.push_str("RENAME TABLE ");
        for (i, (old, new)) in self.pairs.iter().enumerate() {
            if i > 0 {
                out.push_str(", ");
            }
            crate::select::restore_table_name(old, out, context);
            out.push_str(" TO ");
            crate::select::restore_table_name(new, out, context);
        }
    }
}

/// A `DROP [GLOBAL] [TEMPORARY] TABLE [IF EXISTS] name [, ...] [RESTRICT |
/// CASCADE]` statement. `RESTRICT`/`CASCADE` parse but restore to nothing
/// (confirmed via `godump restore`) — real MySQL/TiDB enforce referential
/// integrity unconditionally regardless of which is written, so neither
/// changes behavior; they exist only for cross-database portability.
#[derive(Debug, Clone, PartialEq)]
pub struct DropTableStmt {
    /// The `TEMPORARY` / `GLOBAL TEMPORARY` modifier (restored before
    /// `TABLE`). Execution splits session-local targets from persisted ones.
    pub temporary: DropTemporary,
    /// Suppresses the "table doesn't exist" error for any name in `names`
    /// that isn't in the catalog — each name is still checked
    /// independently, so a mix of existing and missing names still drops
    /// the existing ones (see `Database::drop_table`'s own doc for the
    /// exact per-name semantics, confirmed via `gorun`).
    pub if_exists: bool,
    /// Each table's name path, in written order.
    pub names: Vec<crate::NamePath>,
}

/// The temporary-ness of a `DROP ... TABLE` (`DROP TABLE` vs `DROP
/// TEMPORARY TABLE` vs `DROP GLOBAL TEMPORARY TABLE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DropTemporary {
    /// A plain `DROP TABLE`.
    #[default]
    None,
    /// `DROP TEMPORARY TABLE`.
    Local,
    /// `DROP GLOBAL TEMPORARY TABLE`.
    Global,
}

impl DropTableStmt {
    pub(crate) fn restore_into(&self, out: &mut String, context: &crate::RestoreContext) {
        out.push_str(match self.temporary {
            DropTemporary::None => "DROP TABLE ",
            DropTemporary::Local => "DROP TEMPORARY TABLE ",
            DropTemporary::Global => "DROP GLOBAL TEMPORARY TABLE ",
        });
        if self.if_exists {
            out.push_str("IF EXISTS ");
        }
        for (i, name) in self.names.iter().enumerate() {
            if i > 0 {
                out.push_str(", ");
            }
            crate::select::restore_table_name(name, out, context);
        }
    }
}

/// One ordinary secondary-index key part, shared by standalone `CREATE
/// INDEX` and `ALTER TABLE ... ADD INDEX`.
#[derive(Debug, Clone, PartialEq)]
pub enum IndexPart {
    /// A named column with an optional prefix length and descending order.
    Column {
        /// The table, and database, written before the column. Go keeps and
        /// restores them but DDL reads the column's name alone.
        qualifier: crate::NamePath,
        /// Column identifier.
        name: String,
        /// Parsed prefix length. Go restores zero as absent.
        prefix_len: Option<i64>,
        /// Descending sort direction.
        desc: bool,
        /// The parsers a FULLTEXT index's column names itself.
        parsers: Vec<crate::FullTextParserSpec>,
    },
    /// A parenthesized functional or multi-valued expression.
    Expr {
        /// Expression payload.
        expr: Expr,
        /// Descending sort direction.
        desc: bool,
    },
}

impl IndexPart {
    /// The key part that names a whole column.
    #[must_use]
    pub fn column(name: impl Into<String>) -> Self {
        Self::Column {
            qualifier: crate::NamePath::default(),
            name: name.into(),
            prefix_len: None,
            desc: false,
            parsers: Vec::new(),
        }
    }

    /// Restores this key part, matching Go's public
    /// `ast.IndexPartSpecification.Restore`.
    pub fn restore(&self) -> String {
        let mut out = String::new();
        self.restore_into(&mut out);
        out
    }

    pub(crate) fn restore_into(&self, out: &mut String) {
        match self {
            Self::Column {
                qualifier,
                name,
                prefix_len,
                desc,
                parsers,
            } => {
                for part in qualifier {
                    out.push_str(&back_quote(part));
                    out.push('.');
                }
                out.push_str(&back_quote(name));
                if let Some(prefix_len) = prefix_len.filter(|prefix_len| *prefix_len > 0) {
                    out.push('(');
                    out.push_str(&prefix_len.to_string());
                    out.push(')');
                }
                if *desc {
                    out.push_str(" DESC");
                }
                if !parsers.is_empty() {
                    out.push_str(" WITH (");
                    for (index, parser) in parsers.iter().enumerate() {
                        if index > 0 {
                            out.push_str(", ");
                        }
                        parser.restore_into(out);
                    }
                    out.push(')');
                }
            }
            Self::Expr { expr, desc } => {
                out.push('(');
                expr.restore_into(out);
                out.push(')');
                if *desc {
                    out.push_str(" DESC");
                }
            }
        }
    }
}

/// Typed standalone `CREATE ... INDEX` payload.
///
/// The index class, options, and online DDL modifiers intentionally use the
/// same source-shaped vocabulary as the Go AST.  Keeping the envelope whole
/// avoids the old reduced booleans silently discarding valid `CREATE INDEX`
/// forms before the executor sees them.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateIndexStmt {
    /// Source index class.
    pub kind: IndexKind,
    /// `IF NOT EXISTS` modifier.
    pub if_not_exists: bool,
    /// Index identifier.
    pub name: String,
    /// Target table path.
    pub table: crate::NamePath,
    /// Ordered key parts.
    pub parts: Vec<IndexPart>,
    /// Source-visible index options.
    pub options: IndexOptions,
    /// Source-visible online DDL modifiers.
    pub online: IndexOnlineDdl,
}

impl CreateIndexStmt {
    pub(crate) fn restore_into_with_context(&self, out: &mut String, context: &RestoreContext) {
        out.push_str("CREATE ");
        out.push_str(self.kind.sql());
        out.push(' ');
        if self.if_not_exists {
            context.write_with_tidb_special_comment(out, "", |out| {
                out.push_str("IF NOT EXISTS ");
            });
        }
        out.push_str(&back_quote(&self.name));
        out.push_str(" ON ");
        crate::select::restore_table_name(&self.table, out, context);
        out.push(' ');
        push_index_parts(out, &self.parts);
        let options = self.options.restore_with_context(context);
        if !self.options.is_empty_for_statement_restore() {
            out.push(' ');
            out.push_str(&options);
        }
        let online = self.online.restore();
        if !online.is_empty() {
            out.push(' ');
            out.push_str(&online);
        }
    }
}

fn push_index_parts(out: &mut String, parts: &[IndexPart]) {
    out.push('(');
    for (index, part) in parts.iter().enumerate() {
        if index > 0 {
            out.push_str(", ");
        }
        part.restore_into(out);
    }
    out.push(')');
}

/// An `ALTER TABLE` statement: the table name and its ordered alteration
/// specifications. This is Go's `AlterTableStmt.Specs` ownership boundary;
/// each typed action documents its own execution capability.
#[derive(Debug, Clone, PartialEq)]
pub struct AlterTableStmt {
    /// The table name path.
    pub name: crate::NamePath,
    /// Alteration actions in source order.
    pub actions: Vec<AlterTableAction>,
}

/// A source-backed split boundary specification shared by standalone
/// `SPLIT ... TABLE` and `ALTER TABLE ... SPLIT ...` forms.
///
/// `BY` retains each supplied key tuple, whereas `BETWEEN` retains both
/// bounds and the requested number of regions.  This is intentionally syntax
/// only: turning expressions into encoded TiKV keys belongs to a real table
/// codec and placement-aware storage layer, not this AST.
#[derive(Debug, Clone, PartialEq)]
pub enum SplitOption {
    /// `BY (value [, value ...]) [, ...]`.
    By(Vec<Vec<Expr>>),
    /// `BETWEEN (lower...) AND (upper...) REGIONS count`.
    Between {
        /// The inclusive lower split-key tuple; Go permits an empty tuple.
        lower: Vec<Expr>,
        /// The inclusive upper split-key tuple; Go permits an empty tuple.
        upper: Vec<Expr>,
        /// Number of requested regions, parsed from an unsigned integer token.
        regions: i64,
    },
}

impl SplitOption {
    pub(crate) fn restore_into(&self, out: &mut String) {
        match self {
            Self::By(points) => {
                out.push_str("BY ");
                for (point_index, point) in points.iter().enumerate() {
                    if point_index != 0 {
                        out.push(',');
                    }
                    push_split_tuple(out, point);
                }
            }
            Self::Between {
                lower,
                upper,
                regions,
            } => {
                out.push_str("BETWEEN ");
                push_split_tuple(out, lower);
                out.push_str(" AND ");
                push_split_tuple(out, upper);
                out.push_str(" REGIONS ");
                out.push_str(&regions.to_string());
            }
        }
    }
}

/// The object whose keyspace an `ALTER TABLE ... SPLIT` operation addresses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SplitTarget {
    /// The altered table's record keyspace. Go accepts both `SPLIT TABLE`
    /// and bare `SPLIT`, but its ALTER restore omits `TABLE`.
    Table,
    /// The altered table's primary-index keyspace (`SPLIT PRIMARY KEY`).
    PrimaryKey,
    /// A named secondary index (`SPLIT INDEX name`).
    Index(String),
}

impl SplitTarget {
    fn restore_into(&self, out: &mut String) {
        match self {
            Self::Table => {}
            Self::PrimaryKey => out.push_str("PRIMARY KEY "),
            Self::Index(name) => {
                out.push_str("INDEX ");
                out.push_str(&back_quote(name));
                out.push(' ');
            }
        }
    }
}

/// The standalone `SPLIT [REGION FOR] [PARTITION] TABLE` statement.
///
/// It lives in the administrative envelope because Go's `SplitRegionStmt`
/// causes region-management work rather than catalog DDL.  The payload is
/// nevertheless typed so parsing never erases table/index/partition intent.
#[derive(Debug, Clone, PartialEq)]
pub struct SplitRegionStmt {
    /// Whether the input used the `REGION FOR` prefix.
    pub region_for: bool,
    /// Whether the input used the `PARTITION` prefix before `TABLE`.
    pub partition_syntax: bool,
    /// The target table name path.
    pub table: crate::NamePath,
    /// Optional partition names after the table name.
    pub partitions: Vec<String>,
    /// Optional secondary-index name.
    pub index: Option<String>,
    /// Either explicit points or an interpolated range.
    pub option: SplitOption,
}

impl SplitRegionStmt {
    pub(crate) fn restore_into(&self, out: &mut String, context: &crate::RestoreContext) {
        out.push_str("SPLIT ");
        if self.region_for {
            out.push_str("REGION FOR ");
        }
        if self.partition_syntax {
            out.push_str("PARTITION ");
        }
        out.push_str("TABLE ");
        crate::select::restore_table_name(&self.table, out, context);
        if !self.partitions.is_empty() {
            out.push_str(" PARTITION(");
            for (index, partition) in self.partitions.iter().enumerate() {
                if index != 0 {
                    out.push_str(", ");
                }
                out.push_str(&back_quote(partition));
            }
            out.push(')');
        }
        if let Some(index) = &self.index {
            out.push_str(" INDEX ");
            out.push_str(&back_quote(index));
        }
        out.push(' ');
        self.option.restore_into(out);
    }
}

/// Restores Go's `SplitOption` tuple form.  These are deliberately not
/// [`Expr::Row`]: Go restores split tuples with ordinary parentheses, not
/// `ROW(...)`, even when a tuple contains multiple values.
fn push_split_tuple(out: &mut String, values: &[Expr]) {
    out.push('(');
    for (index, value) in values.iter().enumerate() {
        if index != 0 {
            out.push(',');
        }
        value.restore_into(out);
    }
    out.push(')');
}

const FEATURE_AFFINITY_POLICY: &str = "affinity_policy";

/// Go `AlterTableStmt.Restore`'s error for a special-comment body that would
/// end the comment early.
const AFFINITY_POLICY_COMMENT_TERMINATOR: &str =
    "cannot restore ALTER TABLE AFFINITY_POLICY as a TiDB special comment: \
     statement contains a comment terminator";

/// Go `AlterTableSpec.Restore` uses the caller's quote flags and escapes
/// backslashes when required by the source SQL mode or explicitly requested.
fn restore_affinity_policy(
    out: &mut String,
    partition: Option<&str>,
    policy: &str,
    no_backslash_escapes: bool,
    context: &RestoreContext,
) {
    let mut ctx = tidb_parser_format::RestoreCtx::new(context.flags(), out);
    if let Some(partition) = partition {
        ctx.write_keyword("PARTITION ");
        ctx.write_name(partition);
        ctx.write_plain(" ");
    }
    ctx.write_keyword("AFFINITY_POLICY ");
    ctx.write_plain("= ");
    if !no_backslash_escapes {
        ctx.flags |= crate::RestoreFlags::STRING_ESCAPE_BACKSLASH;
    }
    ctx.write_string(policy);
}

impl AlterTableStmt {
    fn is_affinity_policy_statement(&self) -> bool {
        matches!(
            self.actions.last(),
            Some(
                AlterTableAction::SetAffinityPolicy { .. }
                    | AlterTableAction::Partition(AlterPartitionAction::SetAffinityPolicy { .. })
            )
        )
    }

    pub(crate) fn restore_into_with_context(&self, out: &mut String, context: &RestoreContext) {
        if context.flags().has_tidb_special_comment() && self.is_affinity_policy_statement() {
            let mut body = String::new();
            self.restore_body_with_context(&mut body, context);
            // A server skipping the comment stops at the first closing
            // delimiter, so Go's `AlterTableStmt.Restore` fails and writes
            // nothing.
            if body.contains("*/") {
                crate::format::note_restore_error(AFFINITY_POLICY_COMMENT_TERMINATOR);
                return;
            }
            context.write_with_tidb_special_comment(out, FEATURE_AFFINITY_POLICY, |out| {
                out.push_str(&body);
            });
            return;
        }
        self.restore_body_with_context(out, context);
    }

    fn restore_body_with_context(&self, out: &mut String, context: &RestoreContext) {
        if context.flags().has_skip_placement_rule_for_restore()
            && !self.actions.is_empty()
            && self.actions.iter().all(|action| {
                matches!(
                    action,
                    AlterTableAction::Partition(AlterPartitionAction::SetOptions { options, .. })
                        if options.iter().all(|option| matches!(option, TableOption::PlacementPolicy(_)))
                )
            })
        {
            return;
        }
        out.push_str("ALTER TABLE ");
        crate::select::restore_table_name(&self.name, out, context);
        let mut restored = 0;
        for action in &self.actions {
            if action.is_suppressed(context) {
                continue;
            }
            if restored == 0 || action.uses_space_separator() {
                out.push(' ');
            } else {
                out.push_str(", ");
            }
            action.restore_into_with_context(out, context);
            restored += 1;
        }
    }
}

/// `ATTRIBUTES [=] {DEFAULT | 'attributes'}` payload owned by one ALTER TABLE
/// specification. `None` is Go's explicit DEFAULT state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttributesSpec {
    /// Attribute text, or `None` for `DEFAULT`.
    pub attributes: Option<String>,
}

impl AttributesSpec {
    fn restore_into(&self, out: &mut String) {
        out.push_str("ATTRIBUTES=");
        match &self.attributes {
            Some(attributes) => {
                out.push('\'');
                out.push_str(&double_quotes(attributes));
                out.push('\'');
            }
            None => out.push_str("DEFAULT"),
        }
    }
}

/// `STATS_OPTIONS [=] {DEFAULT | 'options'}` payload owned by one ALTER
/// TABLE specification. It is distinct from CREATE TABLE's individual
/// `STATS_*` table options, matching Go's AST and visitor boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatsOptionsSpec {
    /// Statistics option text, or `None` for `DEFAULT`.
    pub options: Option<String>,
}

/// Online DDL algorithm selected by `ALTER TABLE ... ALGORITHM`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlterTableAlgorithm {
    /// Let TiDB select the algorithm.
    Default,
    /// Copy the table.
    Copy,
    /// Perform the change in place.
    Inplace,
    /// Metadata-only instant change.
    Instant,
}

impl AlterTableAlgorithm {
    fn sql(self) -> &'static str {
        match self {
            Self::Default => "DEFAULT",
            Self::Copy => "COPY",
            Self::Inplace => "INPLACE",
            Self::Instant => "INSTANT",
        }
    }
}

impl StatsOptionsSpec {
    fn restore_into(&self, out: &mut String) {
        out.push_str("STATS_OPTIONS=");
        match &self.options {
            Some(options) => {
                out.push('\'');
                out.push_str(&double_quotes(options));
                out.push('\'');
            }
            None => out.push_str("DEFAULT"),
        }
    }
}

impl AlterTableAction {
    fn is_suppressed(&self, context: &RestoreContext) -> bool {
        (context.flags().has_with_ttl_enable_off()
            && matches!(
                self,
                Self::SetTableOptions { options }
                    if options.iter().all(|option| matches!(option, TableOption::TtlEnable(_)))
            ))
            || (context.flags().has_skip_placement_rule_for_restore()
                && matches!(
                    self,
                    Self::SetTableOptions { options }
                        if options.iter().all(|option| matches!(option, TableOption::PlacementPolicy(_)))
                ))
            || (context.flags().has_skip_placement_rule_for_restore()
                && matches!(
                    self,
                    Self::Partition(AlterPartitionAction::SetOptions { options, .. })
                        if options.iter().all(|option| matches!(option, TableOption::PlacementPolicy(_)))
                ))
    }

    /// The specifications Go writes after a space rather than a comma.
    fn uses_space_separator(&self) -> bool {
        matches!(
            self,
            Self::SetAffinityPolicy { .. }
                | Self::TablespaceImport(_)
                | Self::Partition(
                    AlterPartitionAction::RemovePartitioning
                        | AlterPartitionAction::Repartition(_)
                        | AlterPartitionAction::SetAffinityPolicy { .. }
                )
        )
    }

    /// Restores this single alteration specification (without any `ALTER
    /// TABLE` prefix), matching Go's public `ast.AlterTableSpec.Restore`.
    pub fn restore(&self) -> String {
        let mut out = String::new();
        self.restore_into(&mut out);
        out
    }

    /// Restores this specification with an explicit formatting context.
    pub fn restore_with_context(&self, context: &RestoreContext) -> String {
        let mut out = String::new();
        self.restore_into_with_context(&mut out, context);
        out
    }

    pub(crate) fn restore_into(&self, out: &mut String) {
        match self {
            AlterTableAction::AddIndexConstraint(constraint) => {
                out.push_str("ADD ");
                constraint.restore_into(out);
            }
            AlterTableAction::AddForeignKey(constraint) => {
                out.push_str("ADD ");
                constraint.restore_into(out);
            }
            _ => self.restore_into_with_context(out, &RestoreContext::default()),
        }
    }

    pub(crate) fn restore_into_with_context(&self, out: &mut String, context: &RestoreContext) {
        match self {
            AlterTableAction::Partition(action) => {
                partition::restore_alter_action(out, action, context)
            }
            AlterTableAction::SetKeysEnabled(enabled) => {
                out.push_str(if *enabled {
                    "ENABLE KEYS"
                } else {
                    "DISABLE KEYS"
                });
            }
            AlterTableAction::AddColumn {
                if_not_exists,
                column,
                position,
            } => {
                out.push_str("ADD COLUMN ");
                if *if_not_exists {
                    context.write_with_tidb_special_comment(out, "", |out| {
                        out.push_str("IF NOT EXISTS ");
                    });
                }
                column.restore_into_with_context(out, context);
                push_column_position(out, position);
            }
            AlterTableAction::AddColumns {
                if_not_exists,
                columns,
                constraints,
            } => {
                out.push_str("ADD COLUMN ");
                if *if_not_exists {
                    // Go keeps this TiDB-only spelling in a special comment
                    // when restoring an ALTER TABLE specification.
                    context.write_with_tidb_special_comment(out, "", |out| {
                        out.push_str("IF NOT EXISTS ");
                    });
                }
                out.push('(');
                let mut first = true;
                for column in columns {
                    if !first {
                        out.push_str(", ");
                    }
                    first = false;
                    column.restore_into_with_context(out, context);
                }
                // Go's AlterTableSpec has separate NewColumns and
                // NewConstraints slices and restores all columns before all
                // constraints, even when the source interleaves them.
                for constraint in constraints {
                    if !first {
                        out.push_str(", ");
                    }
                    first = false;
                    match constraint {
                        TableConstraint::Index(index) => {
                            index.restore_into_with_context(out, context)
                        }
                        TableConstraint::Check(check) => {
                            check.restore_into_with_context(out, context)
                        }
                        TableConstraint::ForeignKey(foreign_key) => {
                            foreign_key.restore_into_with_context(out, context)
                        }
                    }
                }
                out.push(')');
            }
            AlterTableAction::DropColumn { if_exists, name } => {
                out.push_str("DROP COLUMN ");
                if *if_exists {
                    context.write_with_tidb_special_comment(out, "", |out| {
                        out.push_str("IF EXISTS ");
                    });
                }
                push_name_path(out, name);
            }
            AlterTableAction::DropPrimaryKey(action) => action.restore_into(out),
            AlterTableAction::DropIndex { name, if_exists } => {
                out.push_str("DROP INDEX ");
                if *if_exists {
                    context.write_with_tidb_special_comment(out, "", |out| {
                        out.push_str("IF EXISTS ");
                    });
                }
                out.push_str(&back_quote(name));
            }
            AlterTableAction::DropForeignKey(action) => {
                out.push_str("DROP FOREIGN KEY ");
                out.push_str(&back_quote(&action.name));
            }
            AlterTableAction::DropCheck(action) => {
                out.push_str("DROP CHECK ");
                out.push_str(&back_quote(&action.name));
            }
            AlterTableAction::Lock(action) => {
                out.push_str("LOCK = ");
                out.push_str(action.mode.sql());
            }
            AlterTableAction::AlterIndexVisibility(action) => {
                out.push_str("ALTER INDEX ");
                out.push_str(&back_quote(&action.name));
                out.push(' ');
                out.push_str(action.visibility.sql());
            }
            AlterTableAction::AlterCheck(action) => {
                out.push_str("ALTER CHECK ");
                out.push_str(&back_quote(&action.name));
                out.push_str(if action.enforced {
                    " ENFORCED"
                } else {
                    " NOT ENFORCED"
                });
            }
            AlterTableAction::AlterColumnDefault(action) => {
                out.push_str("ALTER COLUMN ");
                push_name_path(out, &action.name);
                match &action.default_value {
                    Some(default_value) => {
                        out.push_str(" SET DEFAULT ");
                        // Go writes everything but a literal in parentheses.
                        let signed = matches!(default_value, Expr::Unary(..));
                        out.push_str(if signed { "(" } else { "" });
                        default_value.restore_into(out);
                        out.push_str(if signed { ")" } else { "" });
                    }
                    None => out.push_str(" DROP DEFAULT"),
                }
            }
            AlterTableAction::RenameIndex(action) => {
                out.push_str("RENAME INDEX ");
                out.push_str(&back_quote(&action.from));
                out.push_str(" TO ");
                out.push_str(&back_quote(&action.to));
            }
            AlterTableAction::RenameColumn(action) => {
                out.push_str("RENAME COLUMN ");
                out.push_str(&back_quote(&action.from));
                out.push_str(" TO ");
                out.push_str(&back_quote(&action.to));
            }
            AlterTableAction::ModifyColumn {
                if_exists,
                column,
                position,
            } => {
                out.push_str("MODIFY COLUMN ");
                if *if_exists {
                    context.write_with_tidb_special_comment(out, "", |out| {
                        out.push_str("IF EXISTS ");
                    });
                }
                column.restore_into_with_context(out, context);
                push_column_position(out, position);
            }
            AlterTableAction::ChangeColumn {
                if_exists,
                old_name,
                column,
                position,
            } => {
                out.push_str("CHANGE COLUMN ");
                if *if_exists {
                    context.write_with_tidb_special_comment(out, "", |out| {
                        out.push_str("IF EXISTS ");
                    });
                }
                push_name_path(out, old_name);
                out.push(' ');
                column.restore_into_with_context(out, context);
                push_column_position(out, position);
            }
            AlterTableAction::OrderByColumns { items } => {
                out.push_str("ORDER BY ");
                for (index, item) in items.iter().enumerate() {
                    if index > 0 {
                        out.push(',');
                    }
                    item.restore_into(out);
                }
            }
            AlterTableAction::RenameTable { new_name } => {
                out.push_str("RENAME AS ");
                crate::select::restore_table_name(new_name, out, context);
            }
            AlterTableAction::SetTableOptions { options } => {
                // `AlterTableSpec.Restore` special-cases exactly the
                // charset+collation pair: unlike either `TableOption`
                // alone, it drops both `DEFAULT` prefixes and equals signs.
                // A longer sequence uses `TableOption.Restore` for every
                // item, so preserve the length-sensitive Go branch instead
                // of normalizing all option lists through one spelling.
                if let [TableOption::CharacterSet(charset), TableOption::Collate(collation)] =
                    options.as_slice()
                {
                    out.push_str("CHARACTER SET ");
                    out.push_str(&charset.to_ascii_uppercase());
                    out.push_str(" COLLATE ");
                    out.push_str(&collation.to_ascii_uppercase());
                    return;
                }
                let mut restored = 0;
                let mut has_ttl_definition = false;
                for option in options {
                    if context.flags().has_skip_placement_rule_for_restore()
                        && matches!(option, TableOption::PlacementPolicy(_))
                    {
                        continue;
                    }
                    if context.flags().has_with_ttl_enable_off()
                        && matches!(option, TableOption::TtlEnable(_))
                    {
                        continue;
                    }
                    if restored > 0 {
                        out.push(' ');
                    }
                    // Go's `parseAlterTableOptions` keeps adjacent options
                    // in one spec; its restore separates them with spaces,
                    // never commas.
                    option.restore_into_with_context(out, context);
                    restored += 1;
                    has_ttl_definition |= matches!(option, TableOption::Ttl { .. });
                }
                if context.flags().has_with_ttl_enable_off() && has_ttl_definition {
                    if restored > 0 {
                        out.push(' ');
                    }
                    TableOption::TtlEnable(false).restore_into_with_context(out, context);
                }
            }
            AlterTableAction::ConvertCharacterSet { charset, collation } => {
                // Go `AlterTableSpec.Restore` (AlterTableOption) and
                // `TableOption.Restore` write both names through
                // `ctx.WriteKeyWord`, so they follow the keyword-case flag.
                out.push_str("CONVERT TO CHARACTER SET ");
                restore_keyword(out, charset.as_deref().unwrap_or("DEFAULT"), context);
                if let Some(collation) = collation {
                    out.push_str(" COLLATE ");
                    restore_keyword(out, collation, context);
                }
            }
            AlterTableAction::Cache(mode) => out.push_str(mode.sql()),
            AlterTableAction::RemoveTtl(_) => {
                context.write_with_tidb_special_comment(out, "ttl", |out| {
                    out.push_str("REMOVE TTL");
                });
            }
            AlterTableAction::SetAttributes(spec) => spec.restore_into(out),
            AlterTableAction::SetAffinityPolicy {
                policy,
                no_backslash_escapes,
            } => restore_affinity_policy(out, None, policy, *no_backslash_escapes, context),
            AlterTableAction::SetStatsOptions(spec) => spec.restore_into(out),
            AlterTableAction::Algorithm(algorithm) => {
                out.push_str("ALGORITHM = ");
                out.push_str(algorithm.sql());
            }
            AlterTableAction::ReadOnly(read_only) => {
                out.push_str(if *read_only {
                    "READ ONLY"
                } else {
                    "READ WRITE"
                });
            }
            AlterTableAction::Force => {
                out.push_str("FORCE /* AlterTableForce is not supported */ ")
            }
            AlterTableAction::SecondaryLoad(load) => {
                out.push_str(if *load {
                    "SECONDARY_LOAD"
                } else {
                    "SECONDARY_UNLOAD"
                });
            }
            AlterTableAction::TablespaceImport(import) => {
                out.push_str(if *import {
                    "IMPORT TABLESPACE"
                } else {
                    "DISCARD TABLESPACE"
                });
            }
            AlterTableAction::AddStatistics {
                if_not_exists,
                name,
                stats_type,
                columns,
            } => {
                out.push_str("ADD STATS_EXTENDED ");
                if *if_not_exists {
                    out.push_str("IF NOT EXISTS ");
                }
                out.push_str(&back_quote(name));
                out.push(' ');
                out.push_str(match stats_type {
                    crate::ExtendedStatsType::Cardinality => "CARDINALITY(",
                    crate::ExtendedStatsType::Dependency => "DEPENDENCY(",
                    crate::ExtendedStatsType::Correlation => "CORRELATION(",
                });
                for (index, column) in columns.iter().enumerate() {
                    if index > 0 {
                        out.push_str(", ");
                    }
                    crate::util::push_name_path(out, column);
                }
                out.push(')');
            }
            AlterTableAction::DropStatistics { if_exists, name } => {
                out.push_str("DROP STATS_EXTENDED ");
                if *if_exists {
                    out.push_str("IF EXISTS ");
                }
                out.push_str(&back_quote(name));
            }
            AlterTableAction::WithValidation => out.push_str("WITH VALIDATION"),
            AlterTableAction::WithoutValidation => out.push_str("WITHOUT VALIDATION"),
            AlterTableAction::AddIndexConstraint(constraint) => {
                out.push_str("ADD ");
                constraint.restore_into_with_context(out, context);
            }
            AlterTableAction::AddForeignKey(constraint) => {
                out.push_str("ADD ");
                constraint.restore_into_with_context(out, context);
            }
            AlterTableAction::AddCheck(check) => {
                out.push_str("ADD ");
                check.restore_into_with_context(out, context);
            }
            AlterTableAction::SetTiFlashReplica { count, labels, .. } => {
                // Go's `TiFlashReplicaSpec.Hypo` is deliberately an
                // execution/planner-only marker: `AlterTableSpec.Restore`
                // canonicalizes both `SET TIFLASH` and `SET HYPO TIFLASH`
                // to this spelling.
                out.push_str("SET TIFLASH REPLICA ");
                out.push_str(&count.to_string());
                if !labels.is_empty() {
                    out.push_str(" LOCATION LABELS ");
                    for (index, label) in labels.iter().enumerate() {
                        if index > 0 {
                            out.push_str(", ");
                        }
                        out.push('\'');
                        out.push_str(&double_quotes(label));
                        out.push('\'');
                    }
                }
            }
            AlterTableAction::SplitRegion { target, option } => {
                out.push_str("SPLIT ");
                target.restore_into(out);
                option.restore_into(out);
            }
            AlterTableAction::MaskingPolicy(action) => action.restore_into(out),
        }
    }
}

/// One `ALTER TABLE` action.
#[derive(Debug, Clone, PartialEq)]
pub enum AlterTableAction {
    /// `REMOVE TTL`, represented separately from partition removal so the
    /// parser cannot consume it as `REMOVE PARTITIONING`.
    RemoveTtl(AlterTableRemoveTtl),
    /// `CACHE` or `NOCACHE`. Go stores these as dedicated ALTER TABLE
    /// specifications rather than table options, so retain the two-state
    /// syntax boundary without conflating it with SELECT SQL_CACHE.
    Cache(AlterTableCacheMode),
    /// Adjacent generic charset/collation table options, such as `CHARSET
    /// utf8mb4 COLLATE utf8mb4_bin`. Go's `parseAlterTableOptions` stores
    /// all of these in one `AlterTableOption` spec and restores them in
    /// written order without comma separators. This seed preserves that
    /// parser/restore contract but does not yet model table-level charset
    /// metadata in the executor.
    SetTableOptions {
        /// The source-order option sequence.
        options: Vec<TableOption>,
    },
    /// `CONVERT TO { CHARACTER SET | CHARSET | CHAR SET } charset [COLLATE
    /// collation]`. Unlike [`Self::SetTableOptions`], Go gives this a
    /// distinct `CONVERT TO` restore prefix and omits the equals sign.
    ConvertCharacterSet {
        /// `None` represents Go's `CHARACTER SET DEFAULT` form.
        charset: Option<String>,
        /// Optional target collation.
        collation: Option<String>,
    },
    /// `ATTRIBUTES [=] {DEFAULT | 'attributes'}`. This is a distinct Go
    /// `AlterTableAttributes` specification, rather than a generic table
    /// option; `None` retains Go's `DEFAULT` payload exactly.
    SetAttributes(AttributesSpec),
    /// `AFFINITY_POLICY [=] 'policy'` (Go `AlterTableAffinityPolicy`).
    SetAffinityPolicy {
        /// The policy value as written in the statement.
        policy: String,
        /// Whether `NO_BACKSLASH_ESCAPES` was active when parsed.
        no_backslash_escapes: bool,
    },
    /// `STATS_OPTIONS [=] {DEFAULT | 'options'}` with its distinct Go AST
    /// node and visitor boundary.
    SetStatsOptions(StatsOptionsSpec),
    /// `ALGORITHM [=] {DEFAULT|COPY|INPLACE|INSTANT}`.
    Algorithm(AlterTableAlgorithm),
    /// `READ ONLY` when true and `READ WRITE` when false.
    ReadOnly(bool),
    /// Bare `FORCE`; FORCE auto-ID options remain typed table options.
    Force,
    /// `SECONDARY_LOAD` when true and `SECONDARY_UNLOAD` when false.
    SecondaryLoad(bool),
    /// Table `IMPORT TABLESPACE` when true and `DISCARD TABLESPACE` when false.
    TablespaceImport(bool),
    /// `ADD STATS_EXTENDED [IF NOT EXISTS] name kind(columns...)`.
    AddStatistics {
        /// Source guard.
        if_not_exists: bool,
        /// Extended-statistics name.
        name: String,
        /// Cardinality, dependency, or correlation.
        stats_type: crate::ExtendedStatsType,
        /// Column names in source order.
        columns: Vec<crate::NamePath>,
    },
    /// `DROP STATS_EXTENDED [IF EXISTS] name`.
    DropStatistics {
        /// Source guard.
        if_exists: bool,
        /// Extended-statistics name.
        name: String,
    },
    /// `WITH VALIDATION`. Go represents this as a standalone ALTER TABLE
    /// specification that may be ordered with other specifications and
    /// accepts it with an unsupported-operation warning.
    WithValidation,
    /// `WITHOUT VALIDATION`. This is the explicit opt-out counterpart to
    /// [`Self::WithValidation`], preserved as a distinct Go specification so
    /// restore cannot lose the source choice.
    WithoutValidation,
    /// `ENABLE KEYS` or `DISABLE KEYS`. Go retains these as distinct
    /// payload-free ALTER specifications; one boolean keeps the same closed
    /// state space without two empty Rust variants. TiDB accepts both as
    /// MyISAM compatibility no-ops.
    SetKeysEnabled(bool),
    /// `ADD [COLUMN] col type [options...] [FIRST | AFTER col]`. `ADD`
    /// alone (without `COLUMN`) restores identically, matching the Go AST's
    /// normalization.
    AddColumn {
        /// Whether Go parsed `IF NOT EXISTS` for this individual column spec.
        if_not_exists: bool,
        /// The new column's definition.
        column: ColumnDef,
        /// Where to insert it; `Default` (the end) if unwritten.
        position: ColumnPosition,
    },
    /// `ADD [COLUMN] (table_element [, table_element ...])`. Go keeps this
    /// grouped form distinct from a single column with an optional position:
    /// its restore contract retains the surrounding parentheses and stores
    /// columns separately from table-level constraints.
    AddColumns {
        /// `IF NOT EXISTS`, retained for grouped ADD COLUMN lists.
        if_not_exists: bool,
        /// The grouped column definitions in source order.
        columns: Vec<ColumnDef>,
        /// Table-level index/check/foreign-key constraints from the same
        /// grouped source list. Go stores these separately from columns and
        /// restores them after every column definition.
        constraints: Vec<TableConstraint>,
    },
    /// `DROP [COLUMN] name`. `DROP` alone restores identically, matching the
    /// Go AST's normalization.
    DropColumn {
        /// Whether Go parsed `IF EXISTS` for this individual column spec.
        if_exists: bool,
        /// The column to remove.
        name: crate::NamePath,
    },
    /// `DROP PRIMARY KEY`. This remains a separate payload-free Go action,
    /// not a synthetic secondary-index removal.
    DropPrimaryKey(DropPrimaryKey),
    /// `DROP {INDEX|KEY} [IF EXISTS] name`. `KEY` restores as `INDEX`,
    /// matching Go's AST. This action has parser/restore fidelity only: the
    /// seed executor rejects it because it does not retain index names or
    /// model TiDB's missing-index and index-ownership behavior.
    DropIndex {
        /// Whether `IF EXISTS` was written.
        if_exists: bool,
        /// The secondary-index name.
        name: String,
    },
    /// `DROP FOREIGN KEY name`. Go's parser records only the existing
    /// foreign-key name; unlike `DROP INDEX`, its hand-written parser does
    /// not accept the AST's MariaDB-only `IF EXISTS` form.
    DropForeignKey(DropForeignKey),
    /// `DROP {CHECK|CONSTRAINT} name`. Go canonicalizes the latter spelling
    /// to `DROP CHECK` and stores only the existing constraint name.
    DropCheck(DropCheck),
    /// `LOCK [=] {DEFAULT|NONE|SHARED|EXCLUSIVE}`. Go restores every input
    /// spelling as `LOCK = mode` and permits it as one ordinary ALTER action.
    Lock(AlterTableLock),
    /// `ALTER INDEX name {VISIBLE|INVISIBLE}`. This is a distinct index
    /// metadata mutation in TiDB, so the parser retains its visibility
    /// target instead of reducing it to an untyped table option. The seed
    /// executor rejects it before mutation until its catalog stores index
    /// visibility.
    AlterIndexVisibility(AlterIndexVisibility),
    /// `ALTER {CHECK|CONSTRAINT} name {ENFORCED|NOT ENFORCED}`. Go restores
    /// both introducers as `ALTER CHECK`; this typed action deliberately
    /// models only enforcement-state changes, not CHECK declarations or
    /// column-default syntax.
    AlterCheck(AlterCheck),
    /// `ALTER [COLUMN] name {SET DEFAULT value|DROP DEFAULT}`. Unlike
    /// MODIFY/CHANGE, Go stores only the existing column name and its
    /// optional default expression; `None` represents `DROP DEFAULT`.
    AlterColumnDefault(AlterColumnDefault),
    /// `RENAME {KEY|INDEX} old TO new`. Go canonicalizes `KEY` to `INDEX`.
    RenameIndex(RenameIndex),
    /// `RENAME COLUMN old TO new`. Go preserves this as a dedicated
    /// payload-free column-name operation, separate from `CHANGE COLUMN`.
    RenameColumn(RenameColumn),
    /// `MODIFY [COLUMN] col type [options...] [FIRST | AFTER col]` — changes
    /// an existing column's type/options in place (`col` names the SAME
    /// column, never a rename); `MODIFY` alone restores identically to the
    /// `COLUMN`-qualified form.
    ModifyColumn {
        /// Whether a missing source column is ignored.
        if_exists: bool,
        /// The column's (unchanged) name and its new type/options.
        column: ColumnDef,
        /// Where to move it; `Default` leaves it at its current position.
        position: ColumnPosition,
    },
    /// `CHANGE [COLUMN] old_name col type [options...] [FIRST | AFTER col]`
    /// — like `MODIFY`, but also renames the column from `old_name` to
    /// `col`'s own name; `CHANGE` alone restores identically to the
    /// `COLUMN`-qualified form.
    ChangeColumn {
        /// Whether a missing source column is ignored.
        if_exists: bool,
        /// The column's current name.
        old_name: crate::NamePath,
        /// The new name (in `column.name`) and new type/options.
        column: ColumnDef,
        /// Where to move it; `Default` leaves it at its current position.
        position: ColumnPosition,
    },
    /// `ORDER BY col [, col ...]`. TiDB accepts this compatibility clause
    /// without validating or physically applying its column list.
    OrderByColumns {
        /// Ordered column names and optional descending directions.
        items: Vec<AlterOrderItem>,
    },
    /// `RENAME [TO | AS] name` — renames the table. All three forms (`TO`,
    /// `AS`, or neither) restore identically as `RENAME AS`, matching the
    /// Go AST's normalization.
    RenameTable {
        /// The table's new name path.
        new_name: crate::NamePath,
    },
    /// `ADD` followed by any Go index-bearing constraint class: primary,
    /// unique, ordinary, fulltext, vector, or columnar. All options remain
    /// structural rather than being silently reduced before execution.
    AddIndexConstraint(IndexConstraintDefinition),
    /// `ADD [CONSTRAINT name] FOREIGN KEY ... REFERENCES ...`, including
    /// prefix/expression key parts, `MATCH`, and `IF NOT EXISTS`.
    AddForeignKey(ForeignKeyConstraintDefinition),
    /// `ADD [CONSTRAINT [name]] CHECK (expr) [[NOT] ENFORCED]`. The
    /// constraint's parser/restore contract is represented faithfully, but
    /// execution rejects it before the DDL implicit-commit boundary: the
    /// seed catalog has neither constraint metadata nor write-time check
    /// enforcement.
    AddCheck(CheckConstraintDefinition),
    /// Partition grammar is owned by one typed subdomain rather than flat
    /// variants in the table-alter action list.
    Partition(AlterPartitionAction),
    /// `SET [HYPO] TIFLASH REPLICA count [LOCATION LABELS 'label', ...]`.
    /// Go retains `hypo` for planner semantics but intentionally omits it
    /// from AST restore; preserve that provenance without inventing replica
    /// metadata in the seed executor. Execution is rejected before the DDL
    /// implicit-commit boundary.
    SetTiFlashReplica {
        /// Whether the input used the planner-only `HYPO` form.
        hypo: bool,
        /// Requested TiFlash replica count.
        count: u64,
        /// Optional placement labels, in written order.
        labels: Vec<String>,
    },
    /// `SPLIT {TABLE | PRIMARY KEY | INDEX name} {BY ... | BETWEEN ...}`.
    ///
    /// This preserves Go's parser/restore contract only.  Actual region
    /// splitting requires TiKV key encoding, placement, scheduling, and
    /// scatter/wait behavior, so the executor rejects this action before any
    /// DDL transaction or catalog mutation.
    SplitRegion {
        /// The record or index keyspace selected by the statement.
        target: SplitTarget,
        /// The split points or range.
        option: SplitOption,
    },
    /// A masking-policy change owned by `ddl_masking_parser.go` rather than
    /// the generic table-DDL grammar.
    MaskingPolicy(Box<crate::AlterMaskingPolicyAction>),
}

/// One source-owned column item in `ALTER TABLE ... ORDER BY`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterOrderItem {
    /// Column path accepted by Go's `parseColumnName`.
    pub column: crate::NamePath,
    /// Whether the source requested descending order.
    pub desc: bool,
}

impl AlterOrderItem {
    fn restore_into(&self, out: &mut String) {
        push_name_path(out, &self.column);
        if self.desc {
            out.push_str(" DESC");
        }
    }
}

/// Go `ast.CompactTableStmt`: `ALTER TABLE name COMPACT [PARTITION p, ...]
/// [TIFLASH | TIKV REPLICA]`. A plain statement node in Go, not a DDL one:
/// the parser leaves the `ALTER TABLE` grammar at `COMPACT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactTableStmt {
    /// Go `Table`.
    pub table: crate::NamePath,
    /// Go `PartitionNames`.
    pub partition_names: Vec<String>,
    /// Go `ReplicaKind`.
    pub replica_kind: CompactReplicaKind,
}

impl CompactTableStmt {
    /// Go `CompactTableStmt.Restore`.
    pub(crate) fn restore_into(&self, out: &mut String, context: &crate::RestoreContext) {
        out.push_str("ALTER TABLE ");
        crate::select::restore_table_name(&self.table, out, context);
        out.push_str(" COMPACT");
        if !self.partition_names.is_empty() {
            out.push_str(" PARTITION ");
            for (index, partition) in self.partition_names.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(&back_quote(partition));
            }
        }
        match self.replica_kind {
            CompactReplicaKind::All => {}
            CompactReplicaKind::TiFlash => out.push_str(" TIFLASH REPLICA"),
            CompactReplicaKind::TiKv => out.push_str(" TIKV REPLICA"),
        }
    }
}

impl crate::Visitable for CompactTableStmt {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        if !crate::Visitable::accept(&mut self.replica_kind, visitor) {
            return false;
        }
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        if !crate::Visitable::accept_ref(&self.replica_kind, visitor) {
            return false;
        }
        visitor.leave(self)
    }
}

/// Go's `CompactReplicaKind` enum used by `ALTER TABLE ... COMPACT`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactReplicaKind {
    /// Compact both replica families (the omitted default).
    All,
    /// Compact only TiFlash replicas.
    TiFlash,
    /// Compact only TiKV replicas.
    TiKv,
}

/// Where an `ADD COLUMN` inserts the new column.
#[derive(Debug, Clone, PartialEq)]
pub enum ColumnPosition {
    /// No `FIRST`/`AFTER`: appended at the end.
    Default,
    /// `FIRST`: inserted as the new first column.
    First,
    /// `AFTER col`: inserted immediately after the named column.
    After(crate::NamePath),
}

impl ColumnPosition {
    /// Restores this position suffix (`FIRST`, ` AFTER \`col\``, or empty),
    /// matching Go's public `ast.ColumnPosition.Restore` (no leading
    /// separator — the enclosing specification writes it).
    pub fn restore(&self) -> String {
        let mut out = String::new();
        push_column_position(&mut out, self);
        // Statement rendering embeds one leading space; the Go node API does
        // not, so the boundary facade strips it.
        out.strip_prefix(' ').unwrap_or(&out).to_string()
    }
}

/// Restores an `ALTER TABLE` column position suffix: nothing for `Default`,
/// ` FIRST`, or ` AFTER \`col\``.
pub(crate) fn push_column_position(out: &mut String, position: &ColumnPosition) {
    match position {
        ColumnPosition::Default => {}
        ColumnPosition::First => out.push_str(" FIRST"),
        ColumnPosition::After(col) => {
            out.push_str(" AFTER ");
            push_name_path(out, col);
        }
    }
}

/// One table-level constraint declared inside a `CREATE TABLE`'s column-list
/// parens.
#[derive(Debug, Clone, PartialEq)]
pub enum TableConstraint {
    /// Every Go non-foreign-key index constraint, with class/options/key
    /// parts retained as one source-shaped payload.
    Index(IndexConstraintDefinition),
    /// `[CONSTRAINT [name]] CHECK (expr) [[NOT] ENFORCED]` — `enforced`
    /// defaults to `true` when neither keyword is written, matching the Go
    /// AST's restore (confirmed via `godump restore`, not assumed). Not
    /// enforced by this executor even when `enforced` is `true`: real
    /// TiDB itself only enforces `CHECK` when the GLOBAL-scope
    /// `tidb_enable_check_constraint` system variable is on, which
    /// defaults OFF — this seed executor has no notion of session/global
    /// variables at all, so "parsed and restored, never enforced" already
    /// matches TiDB's own out-of-the-box default behavior.
    Check(CheckConstraintDefinition),
    /// Full Go `FOREIGN KEY` constraint payload, including the asymmetric
    /// leading `CONSTRAINT` keyword even when unnamed.
    ForeignKey(ForeignKeyConstraintDefinition),
}

impl TableConstraint {
    /// Restores this table-level constraint, matching Go's public
    /// `ast.Constraint.Restore` (index/check/foreign-key payloads render
    /// without any enclosing prefix).
    pub fn restore(&self) -> String {
        match self {
            Self::Index(constraint) => constraint.restore(),
            Self::Check(constraint) => {
                let mut out = String::new();
                constraint.restore_into(&mut out);
                out
            }
            Self::ForeignKey(constraint) => constraint.restore(),
        }
    }

    /// Restores this constraint with an explicit formatting context.
    pub fn restore_with_context(&self, context: &RestoreContext) -> String {
        match self {
            Self::Index(constraint) => constraint.restore_with_context(context),
            Self::Check(constraint) => {
                let mut out = String::new();
                constraint.restore_into_with_context(&mut out, context);
                out
            }
            Self::ForeignKey(constraint) => constraint.restore_with_context(context),
        }
    }
}

// BEGIN GENERATED AST VISITOR IMPLEMENTATIONS

impl crate::Visitable for DropIndexStmt {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            is_hypo,
            if_exists,
            name,
            table,
            online,
        } = self;
        if !crate::Visitable::accept(online, visitor) {
            return false;
        }
        let _ = is_hypo;
        let _ = if_exists;
        let _ = name;
        let _ = table;
        let _ = online;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            is_hypo,
            if_exists,
            name,
            table,
            online,
        } = self;
        if !crate::Visitable::accept_ref(online, visitor) {
            return false;
        }
        let _ = is_hypo;
        let _ = if_exists;
        let _ = name;
        let _ = table;
        let _ = online;
        visitor.leave(self)
    }
}

impl crate::Visitable for RenameTableStmt {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self { pairs } = self;
        let _ = pairs;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self { pairs } = self;
        let _ = pairs;
        visitor.leave(self)
    }
}

impl crate::Visitable for DropTableStmt {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            temporary,
            if_exists,
            names,
        } = self;
        if !crate::Visitable::accept(temporary, visitor) {
            return false;
        }
        let _ = temporary;
        let _ = if_exists;
        let _ = names;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            temporary,
            if_exists,
            names,
        } = self;
        if !crate::Visitable::accept_ref(temporary, visitor) {
            return false;
        }
        let _ = temporary;
        let _ = if_exists;
        let _ = names;
        visitor.leave(self)
    }
}

impl crate::Visitable for DropTemporary {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::None => {}
            Self::Local => {}
            Self::Global => {}
        }
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::None => {}
            Self::Local => {}
            Self::Global => {}
        }
        visitor.leave(self)
    }
}

impl crate::Visitable for IndexPart {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Column {
                qualifier,
                name,
                prefix_len,
                desc,
                parsers,
            } => {
                let _ = parsers;
                let _ = qualifier;
                let _ = name;
                let _ = prefix_len;
                let _ = desc;
            }
            Self::Expr { expr, desc } => {
                if !crate::Visitable::accept(expr, visitor) {
                    return false;
                }
                let _ = expr;
                let _ = desc;
            }
        }
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Column {
                qualifier,
                name,
                prefix_len,
                desc,
                parsers,
            } => {
                let _ = parsers;
                let _ = qualifier;
                let _ = name;
                let _ = prefix_len;
                let _ = desc;
            }
            Self::Expr { expr, desc } => {
                if !crate::Visitable::accept_ref(expr, visitor) {
                    return false;
                }
                let _ = expr;
                let _ = desc;
            }
        }
        visitor.leave(self)
    }
}

impl crate::Visitable for CreateIndexStmt {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            kind,
            if_not_exists,
            name,
            table,
            parts,
            options,
            online,
        } = self;
        if !crate::Visitable::accept(kind, visitor) {
            return false;
        }
        for value in parts.iter_mut() {
            if !crate::Visitable::accept(value, visitor) {
                return false;
            }
        }
        if !crate::Visitable::accept(options, visitor) {
            return false;
        }
        if !crate::Visitable::accept(online, visitor) {
            return false;
        }
        let _ = kind;
        let _ = if_not_exists;
        let _ = name;
        let _ = table;
        let _ = parts;
        let _ = options;
        let _ = online;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            kind,
            if_not_exists,
            name,
            table,
            parts,
            options,
            online,
        } = self;
        if !crate::Visitable::accept_ref(kind, visitor) {
            return false;
        }
        for value in parts.iter() {
            if !crate::Visitable::accept_ref(value, visitor) {
                return false;
            }
        }
        if !crate::Visitable::accept_ref(options, visitor) {
            return false;
        }
        if !crate::Visitable::accept_ref(online, visitor) {
            return false;
        }
        let _ = kind;
        let _ = if_not_exists;
        let _ = name;
        let _ = table;
        let _ = parts;
        let _ = options;
        let _ = online;
        visitor.leave(self)
    }
}

impl crate::Visitable for AlterTableStmt {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self { name, actions } = self;
        for value in actions.iter_mut() {
            if !crate::Visitable::accept(value, visitor) {
                return false;
            }
        }
        let _ = name;
        let _ = actions;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self { name, actions } = self;
        for value in actions.iter() {
            if !crate::Visitable::accept_ref(value, visitor) {
                return false;
            }
        }
        let _ = name;
        let _ = actions;
        visitor.leave(self)
    }
}

impl crate::Visitable for SplitOption {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::By(field_0) => {
                for value in field_0.iter_mut() {
                    for value in value.iter_mut() {
                        if !crate::Visitable::accept(value, visitor) {
                            return false;
                        }
                    }
                }
                let _ = field_0;
            }
            Self::Between {
                lower,
                upper,
                regions,
            } => {
                for value in lower.iter_mut() {
                    if !crate::Visitable::accept(value, visitor) {
                        return false;
                    }
                }
                for value in upper.iter_mut() {
                    if !crate::Visitable::accept(value, visitor) {
                        return false;
                    }
                }
                let _ = lower;
                let _ = upper;
                let _ = regions;
            }
        }
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::By(field_0) => {
                for value in field_0.iter() {
                    for value in value.iter() {
                        if !crate::Visitable::accept_ref(value, visitor) {
                            return false;
                        }
                    }
                }
                let _ = field_0;
            }
            Self::Between {
                lower,
                upper,
                regions,
            } => {
                for value in lower.iter() {
                    if !crate::Visitable::accept_ref(value, visitor) {
                        return false;
                    }
                }
                for value in upper.iter() {
                    if !crate::Visitable::accept_ref(value, visitor) {
                        return false;
                    }
                }
                let _ = lower;
                let _ = upper;
                let _ = regions;
            }
        }
        visitor.leave(self)
    }
}

impl crate::Visitable for SplitTarget {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Table => {}
            Self::PrimaryKey => {}
            Self::Index(field_0) => {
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
            Self::Table => {}
            Self::PrimaryKey => {}
            Self::Index(field_0) => {
                let _ = field_0;
            }
        }
        visitor.leave(self)
    }
}

impl crate::Visitable for SplitRegionStmt {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            region_for,
            partition_syntax,
            table,
            partitions,
            index,
            option,
        } = self;
        if !crate::Visitable::accept(option, visitor) {
            return false;
        }
        let _ = region_for;
        let _ = partition_syntax;
        let _ = table;
        let _ = partitions;
        let _ = index;
        let _ = option;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            region_for,
            partition_syntax,
            table,
            partitions,
            index,
            option,
        } = self;
        if !crate::Visitable::accept_ref(option, visitor) {
            return false;
        }
        let _ = region_for;
        let _ = partition_syntax;
        let _ = table;
        let _ = partitions;
        let _ = index;
        let _ = option;
        visitor.leave(self)
    }
}

impl crate::Visitable for AttributesSpec {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self { attributes } = self;
        let _ = attributes;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self { attributes } = self;
        let _ = attributes;
        visitor.leave(self)
    }
}

impl crate::Visitable for StatsOptionsSpec {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self { options } = self;
        let _ = options;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self { options } = self;
        let _ = options;
        visitor.leave(self)
    }
}

impl crate::Visitable for AlterTableAlgorithm {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        visitor.leave(self)
    }
}

impl crate::Visitable for AlterTableAction {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::RemoveTtl(field_0) => {
                if !crate::Visitable::accept(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::Cache(field_0) => {
                if !crate::Visitable::accept(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::SetTableOptions { options } => {
                for value in options.iter_mut() {
                    if !crate::Visitable::accept(value, visitor) {
                        return false;
                    }
                }
                let _ = options;
            }
            Self::ConvertCharacterSet { charset, collation } => {
                let _ = charset;
                let _ = collation;
            }
            Self::SetAttributes(field_0) => {
                if !crate::Visitable::accept(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::SetAffinityPolicy {
                policy,
                no_backslash_escapes,
            } => {
                let _ = policy;
                let _ = no_backslash_escapes;
            }
            Self::SetStatsOptions(field_0) => {
                if !crate::Visitable::accept(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::Algorithm(field_0) => {
                if !crate::Visitable::accept(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::ReadOnly(field_0)
            | Self::SecondaryLoad(field_0)
            | Self::TablespaceImport(field_0) => {
                let _ = field_0;
            }
            Self::Force => {}
            Self::AddStatistics {
                if_not_exists,
                name,
                stats_type,
                columns,
            } => {
                if !crate::Visitable::accept(stats_type, visitor) {
                    return false;
                }
                let _ = if_not_exists;
                let _ = name;
                let _ = stats_type;
                let _ = columns;
            }
            Self::DropStatistics { if_exists, name } => {
                let _ = if_exists;
                let _ = name;
            }
            Self::WithValidation => {}
            Self::WithoutValidation => {}
            Self::SetKeysEnabled(field_0) => {
                let _ = field_0;
            }
            Self::AddColumn {
                if_not_exists,
                column,
                position,
            } => {
                if !crate::Visitable::accept(column, visitor) {
                    return false;
                }
                if !crate::Visitable::accept(position, visitor) {
                    return false;
                }
                let _ = if_not_exists;
                let _ = column;
                let _ = position;
            }
            Self::AddColumns {
                if_not_exists,
                columns,
                constraints,
            } => {
                for value in columns.iter_mut() {
                    if !crate::Visitable::accept(value, visitor) {
                        return false;
                    }
                }
                for value in constraints.iter_mut() {
                    if !crate::Visitable::accept(value, visitor) {
                        return false;
                    }
                }
                let _ = if_not_exists;
                let _ = columns;
                let _ = constraints;
            }
            Self::DropColumn { if_exists, name } => {
                let _ = if_exists;
                let _ = name;
            }
            Self::DropPrimaryKey(field_0) => {
                if !crate::Visitable::accept(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::DropIndex { if_exists, name } => {
                let _ = if_exists;
                let _ = name;
            }
            Self::DropForeignKey(field_0) => {
                if !crate::Visitable::accept(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::DropCheck(field_0) => {
                if !crate::Visitable::accept(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::Lock(field_0) => {
                if !crate::Visitable::accept(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::AlterIndexVisibility(field_0) => {
                if !crate::Visitable::accept(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::AlterCheck(field_0) => {
                if !crate::Visitable::accept(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::AlterColumnDefault(field_0) => {
                if !crate::Visitable::accept(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::RenameIndex(field_0) => {
                if !crate::Visitable::accept(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::RenameColumn(field_0) => {
                if !crate::Visitable::accept(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::ModifyColumn {
                if_exists,
                column,
                position,
            } => {
                if !crate::Visitable::accept(column, visitor) {
                    return false;
                }
                if !crate::Visitable::accept(position, visitor) {
                    return false;
                }
                let _ = if_exists;
                let _ = column;
                let _ = position;
            }
            Self::ChangeColumn {
                if_exists,
                old_name,
                column,
                position,
            } => {
                if !crate::Visitable::accept(column, visitor) {
                    return false;
                }
                if !crate::Visitable::accept(position, visitor) {
                    return false;
                }
                let _ = if_exists;
                let _ = old_name;
                let _ = column;
                let _ = position;
            }
            Self::OrderByColumns { items } => {
                for value in items.iter_mut() {
                    if !crate::Visitable::accept(value, visitor) {
                        return false;
                    }
                }
                let _ = items;
            }
            Self::RenameTable { new_name } => {
                let _ = new_name;
            }
            Self::AddIndexConstraint(field_0) => {
                if !crate::Visitable::accept(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::AddForeignKey(field_0) => {
                if !crate::Visitable::accept(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::AddCheck(field_0) => {
                if !crate::Visitable::accept(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::Partition(field_0) => {
                if !crate::Visitable::accept(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::SetTiFlashReplica {
                hypo,
                count,
                labels,
            } => {
                let _ = hypo;
                let _ = count;
                let _ = labels;
            }
            Self::SplitRegion { target, option } => {
                if !crate::Visitable::accept(target, visitor) {
                    return false;
                }
                if !crate::Visitable::accept(option, visitor) {
                    return false;
                }
                let _ = target;
                let _ = option;
            }
            Self::MaskingPolicy(field_0) => {
                if !crate::Visitable::accept(field_0.as_mut(), visitor) {
                    return false;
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
            Self::RemoveTtl(field_0) => {
                if !crate::Visitable::accept_ref(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::Cache(field_0) => {
                if !crate::Visitable::accept_ref(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::SetTableOptions { options } => {
                for value in options.iter() {
                    if !crate::Visitable::accept_ref(value, visitor) {
                        return false;
                    }
                }
                let _ = options;
            }
            Self::ConvertCharacterSet { charset, collation } => {
                let _ = charset;
                let _ = collation;
            }
            Self::SetAttributes(field_0) => {
                if !crate::Visitable::accept_ref(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::SetAffinityPolicy {
                policy,
                no_backslash_escapes,
            } => {
                let _ = policy;
                let _ = no_backslash_escapes;
            }
            Self::SetStatsOptions(field_0) => {
                if !crate::Visitable::accept_ref(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::Algorithm(field_0) => {
                if !crate::Visitable::accept_ref(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::ReadOnly(field_0)
            | Self::SecondaryLoad(field_0)
            | Self::TablespaceImport(field_0) => {
                let _ = field_0;
            }
            Self::Force => {}
            Self::AddStatistics {
                if_not_exists,
                name,
                stats_type,
                columns,
            } => {
                if !crate::Visitable::accept_ref(stats_type, visitor) {
                    return false;
                }
                let _ = if_not_exists;
                let _ = name;
                let _ = stats_type;
                let _ = columns;
            }
            Self::DropStatistics { if_exists, name } => {
                let _ = if_exists;
                let _ = name;
            }
            Self::WithValidation => {}
            Self::WithoutValidation => {}
            Self::SetKeysEnabled(field_0) => {
                let _ = field_0;
            }
            Self::AddColumn {
                if_not_exists,
                column,
                position,
            } => {
                if !crate::Visitable::accept_ref(column, visitor) {
                    return false;
                }
                if !crate::Visitable::accept_ref(position, visitor) {
                    return false;
                }
                let _ = if_not_exists;
                let _ = column;
                let _ = position;
            }
            Self::AddColumns {
                if_not_exists,
                columns,
                constraints,
            } => {
                for value in columns.iter() {
                    if !crate::Visitable::accept_ref(value, visitor) {
                        return false;
                    }
                }
                for value in constraints.iter() {
                    if !crate::Visitable::accept_ref(value, visitor) {
                        return false;
                    }
                }
                let _ = if_not_exists;
                let _ = columns;
                let _ = constraints;
            }
            Self::DropColumn { if_exists, name } => {
                let _ = if_exists;
                let _ = name;
            }
            Self::DropPrimaryKey(field_0) => {
                if !crate::Visitable::accept_ref(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::DropIndex { if_exists, name } => {
                let _ = if_exists;
                let _ = name;
            }
            Self::DropForeignKey(field_0) => {
                if !crate::Visitable::accept_ref(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::DropCheck(field_0) => {
                if !crate::Visitable::accept_ref(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::Lock(field_0) => {
                if !crate::Visitable::accept_ref(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::AlterIndexVisibility(field_0) => {
                if !crate::Visitable::accept_ref(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::AlterCheck(field_0) => {
                if !crate::Visitable::accept_ref(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::AlterColumnDefault(field_0) => {
                if !crate::Visitable::accept_ref(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::RenameIndex(field_0) => {
                if !crate::Visitable::accept_ref(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::RenameColumn(field_0) => {
                if !crate::Visitable::accept_ref(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::ModifyColumn {
                if_exists,
                column,
                position,
            } => {
                if !crate::Visitable::accept_ref(column, visitor) {
                    return false;
                }
                if !crate::Visitable::accept_ref(position, visitor) {
                    return false;
                }
                let _ = if_exists;
                let _ = column;
                let _ = position;
            }
            Self::ChangeColumn {
                if_exists,
                old_name,
                column,
                position,
            } => {
                if !crate::Visitable::accept_ref(column, visitor) {
                    return false;
                }
                if !crate::Visitable::accept_ref(position, visitor) {
                    return false;
                }
                let _ = if_exists;
                let _ = old_name;
                let _ = column;
                let _ = position;
            }
            Self::OrderByColumns { items } => {
                for value in items.iter() {
                    if !crate::Visitable::accept_ref(value, visitor) {
                        return false;
                    }
                }
                let _ = items;
            }
            Self::RenameTable { new_name } => {
                let _ = new_name;
            }
            Self::AddIndexConstraint(field_0) => {
                if !crate::Visitable::accept_ref(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::AddForeignKey(field_0) => {
                if !crate::Visitable::accept_ref(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::AddCheck(field_0) => {
                if !crate::Visitable::accept_ref(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::Partition(field_0) => {
                if !crate::Visitable::accept_ref(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::SetTiFlashReplica {
                hypo,
                count,
                labels,
            } => {
                let _ = hypo;
                let _ = count;
                let _ = labels;
            }
            Self::SplitRegion { target, option } => {
                if !crate::Visitable::accept_ref(target, visitor) {
                    return false;
                }
                if !crate::Visitable::accept_ref(option, visitor) {
                    return false;
                }
                let _ = target;
                let _ = option;
            }
            Self::MaskingPolicy(field_0) => {
                if !crate::Visitable::accept_ref(field_0.as_ref(), visitor) {
                    return false;
                }
                let _ = field_0;
            }
        }
        visitor.leave(self)
    }
}

impl crate::Visitable for AlterOrderItem {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self { column, desc } = self;
        let _ = column;
        let _ = desc;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self { column, desc } = self;
        let _ = column;
        let _ = desc;
        visitor.leave(self)
    }
}

impl crate::Visitable for CompactReplicaKind {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::All => {}
            Self::TiFlash => {}
            Self::TiKv => {}
        }
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::All => {}
            Self::TiFlash => {}
            Self::TiKv => {}
        }
        visitor.leave(self)
    }
}

impl crate::Visitable for ColumnPosition {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Default => {}
            Self::First => {}
            Self::After(field_0) => {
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
            Self::Default => {}
            Self::First => {}
            Self::After(field_0) => {
                let _ = field_0;
            }
        }
        visitor.leave(self)
    }
}

impl crate::Visitable for TableConstraint {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Index(field_0) => {
                if !crate::Visitable::accept(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::Check(field_0) => {
                if !crate::Visitable::accept(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::ForeignKey(field_0) => {
                if !crate::Visitable::accept(field_0, visitor) {
                    return false;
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
            Self::Index(field_0) => {
                if !crate::Visitable::accept_ref(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::Check(field_0) => {
                if !crate::Visitable::accept_ref(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::ForeignKey(field_0) => {
                if !crate::Visitable::accept_ref(field_0, visitor) {
                    return false;
                }
                let _ = field_0;
            }
        }
        visitor.leave(self)
    }
}
// END GENERATED AST VISITOR IMPLEMENTATIONS

#[cfg(test)]
mod tests {
    use super::DropIndexStmt;
    use crate::{IndexAlgorithm, IndexLock, IndexOnlineDdl};

    fn restore(statement: DropIndexStmt) -> String {
        let mut sql = String::new();
        statement.restore_into_with_context(&mut sql, &crate::RestoreContext::default());
        sql
    }

    #[test]
    fn drop_index_restore_matches_go_canonical_option_order() {
        assert_eq!(
            restore(DropIndexStmt {
                is_hypo: false,
                if_exists: true,
                name: "idx`name".to_owned(),
                table: crate::name_path(["app", "orders"]),
                online: IndexOnlineDdl {
                    algorithm: Some(IndexAlgorithm::Inplace),
                    lock: Some(IndexLock::Exclusive),
                },
            }),
            "DROP INDEX IF EXISTS `idx``name` ON `app`.`orders` ALGORITHM = INPLACE LOCK = EXCLUSIVE"
        );
        assert_eq!(
            restore(DropIndexStmt {
                is_hypo: false,
                if_exists: false,
                name: "idx".to_owned(),
                table: crate::name_path(["t"]),
                online: IndexOnlineDdl {
                    algorithm: None,
                    lock: Some(IndexLock::Shared),
                },
            }),
            "DROP INDEX `idx` ON `t` LOCK = SHARED"
        );
    }
}
