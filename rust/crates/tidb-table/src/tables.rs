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

//! A table stored as real TiKV-format key/value bytes, plus the scan executor
//! that reads it back -- the storage-backed leg of the deployment ladder.
//!
//! Rows are written with the transcreated codecs: record keys through
//! `tidb_tablecodec::table_key::encode_row_key_with_handle` (`t{tid}_r{handle}`)
//! and row values through `tidb_tablecodec::encode_table_row` (the v2 row
//! format). [`TableScanExec`] iterates the table's record-key range and
//! decodes each pair back into chunk rows -- the same
//! encode -> store -> scan -> decode path a real TiKV-backed table takes
//! (Go `pkg/executor` table reader over `tablecodec`).
//!
//! The bytes live behind the [`TableStorage`] seam (`crate::storage`), whose
//! four operations are `kv.Retriever.Get`/`Iter` and `kv.Mutator.Set`/`Delete`
//! -- the same contract a TiKV snapshot implements -- so every read and write
//! in this file is written against the storage interface rather than against a
//! container. The backend this tier installs is [`MemTableStorage`], an
//! in-process `tidb-kv` `MemStorage`.
//!
//! NOT MODELLED (documented): the in-process backend has no MVCC versions,
//! timestamps, locks, regions, or coprocessor pushdown, so a scan reads the
//! latest write immediately. Installing a transaction-backed backend does not
//! touch the codec or the scan loop; `crate::storage` lists what such a
//! backend still needs.

pub mod auto_increment;
pub mod auto_random;
pub mod cache;
pub mod index_entries;
pub(crate) mod index_states;
pub mod mutation_checker;
pub mod mview_log;
pub mod nonpublic_columns;
pub mod partition_reorg;
mod raw_row;
pub use partition_reorg::{PartitionDoubleWrite, PartitionIndexMode};
use tidb_hack::GoCaseCompare;
pub mod row_decoder;
pub mod scan_from_infos;
pub mod state_remote;
pub mod table_meta;

use tidb_autoid::{AutoIdError, AutoIdStoreError, DEFAULT_AUTO_ID_STEP};

pub use auto_increment::{AutoIncrement, TableAutoId};
pub use auto_random::{AutoRandom, AutoRandomError, AutoRandomSpec};
use tidb_autoid::AutoIdCall;

pub use index_entries::index_key_bounds;
pub use row_decoder::{DecodedRow, GeneratedColumnSelection, RowDecoder};
use table_meta::NonPublicIndex;
pub use table_meta::{Column, Index, RowDecodeContext, TableCharset, TableHandle};

use row_decoder::fill_handle_columns;
pub use row_decoder::{fill_row_checksum, PreparedPointGetRowDecoder};
use smallvec::SmallVec;
use std::{
    borrow::Cow,
    collections::HashSet,
    sync::{Arc, LazyLock, OnceLock},
};
pub use table_meta::PreparedPointGetDecodeContext;
pub use table_meta::NOT_NULL_FLAG;
use tidb_autoid::AutoIdAllocator;
use tidb_datatype::{new_collation_enabled, Datum, FieldType, SessionTimeZone};
use tidb_expr::expression::Expression;
use tidb_kv::storage::{StorageError, StorageIterator, TableStorage};
use tidb_tablecodec::table_key::{encode_row_key_with_handle, get_table_handle_key_range};

pub use index_entries::index_entry_handle;
pub use index_entries::IndexEntryForCheck;
pub use index_entries::IndexExistence;
use tidb_hack::GoToLower;
use tidb_kv::{CommonHandle, Key};
use tidb_tablecodec::encode_table_row_with_values;

/// Deduplicates index columns by table-column offset, preserving the first
/// occurrence and its pointer identity.
///
/// This is Go `tables.DedupIndexColumns`; an index condition can mention the
/// same column repeatedly, but downstream row extraction needs each offset at
/// most once and in its first-seen order.
#[must_use]
pub fn dedup_index_columns(
    columns: Vec<tidb_model::GoShared<tidb_model::IndexColumn>>,
) -> Vec<tidb_model::GoShared<tidb_model::IndexColumn>> {
    if columns.len() <= 1 {
        return columns;
    }

    let mut seen = HashSet::with_capacity(columns.len());
    columns
        .into_iter()
        .filter(|column| seen.insert(column.read().offset))
        .collect()
}

#[derive(Default)]
struct AstColumnPaths(Vec<Vec<String>>);

impl tidb_ast::Visitor for AstColumnPaths {
    fn enter(&mut self, node: &mut dyn std::any::Any) -> bool {
        if let Some(tidb_ast::Expr::Column(path)) = node.downcast_mut::<tidb_ast::Expr>() {
            self.0.push(path.clone());
            return true;
        }
        false
    }

    fn leave(&mut self, _node: &mut dyn std::any::Any) -> bool {
        true
    }
}

/// Extracts table columns referenced by a partial-index predicate.
///
/// Go `tables.ExtractColumnsFromCondition` optionally expands a virtual
/// generated column to its base-column dependencies, then still returns the
/// virtual column itself. Stored generated columns remain ordinary columns.
pub fn extract_columns_from_condition(
    index: &tidb_model::IndexInfo,
    table: &tidb_model::TableInfo,
    include_virtual_generated_dependencies: bool,
) -> Result<Vec<tidb_model::GoShared<tidb_model::IndexColumn>>, String> {
    if index.condition_expr_string.is_empty() {
        return Ok(Vec::new());
    }
    let expression = index.condition_expr().map_err(|error| error.message)?;
    let expression = tidb_model::generated_expr::simple_resolve_name(expression, table)
        .map_err(|error| error.to_string())?;
    extract_columns_from_expression(expression, table, include_virtual_generated_dependencies)
}

fn extract_columns_from_expression(
    mut expression: tidb_ast::Expr,
    table: &tidb_model::TableInfo,
    include_virtual_generated_dependencies: bool,
) -> Result<Vec<tidb_model::GoShared<tidb_model::IndexColumn>>, String> {
    use tidb_ast::Visitable;

    let mut paths = AstColumnPaths::default();
    expression.accept(&mut paths);
    let mut columns = Vec::new();
    for path in paths.0 {
        let name = path
            .last()
            .ok_or_else(|| "partial-index condition contains an empty column path".to_owned())?;
        let lowercase_name = tidb_ast::CiString::new(name).lowercase().to_owned();
        let (offset, column) = table
            .columns
            .iter_deref()
            .enumerate()
            .find(|(_, column)| column.read().name.lowercase() == lowercase_name)
            .ok_or_else(|| format!("unknown column '{name}' in partial-index condition"))?;
        let column = column.read();
        if include_virtual_generated_dependencies && column.is_virtual_generated() {
            let generated =
                tidb_model::generated_expr::parse_expression(&column.generated_expr_string)
                    .map_err(|error| error.message)?;
            let generated = tidb_model::generated_expr::simple_resolve_name(generated, table)
                .map_err(|error| error.to_string())?;
            columns.extend(extract_columns_from_expression(
                generated,
                table,
                include_virtual_generated_dependencies,
            )?);
        }
        columns.push(tidb_model::GoShared::new(tidb_model::IndexColumn {
            name: column.name.clone(),
            offset: offset as i64,
            ..Default::default()
        }));
    }
    Ok(columns)
}

/// Options shared by table mutations and index writes.
///
/// Go stores an opaque `context.Context` handle in `commonMutateOpt`, and its
/// source test observes that the SAME handle survives every derived option.
/// Rust keeps its native [`crate::StmtContext`] behind `Rc` for that reason:
/// an update can derive add-record and create-index options without replacing
/// the statement object with a value snapshot.
#[derive(Clone, Default)]
struct CommonMutateOptions {
    context: Option<std::rc::Rc<dyn tidb_tblctx::MutateContext>>,
}

/// Go `table.AddRecordOpt`, in the fields exercised by
/// `pkg/table/table_test.go::TestOptions`.
#[derive(Clone, Default)]
pub struct AddRecordOpt {
    common: CommonMutateOptions,
    is_update: bool,
    generate_record_id: bool,
    reserve_auto_id: usize,
}

impl AddRecordOpt {
    /// Creates the Go zero-value option set.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Go `WithCtx` for an add-record operation.
    #[must_use]
    pub fn with_ctx(mut self, context: std::rc::Rc<dyn tidb_tblctx::MutateContext>) -> Self {
        self.common.context = Some(context);
        self
    }

    /// Go `IsUpdate`: the add is the insert half of an update and therefore
    /// allocates a replacement row id when the table has no clustered handle.
    #[must_use]
    pub fn for_update(mut self) -> Self {
        self.is_update = true;
        self.generate_record_id = true;
        self
    }

    /// Go `WithReserveAutoIDHint`.
    #[must_use]
    pub fn with_reserve_auto_id_hint(mut self, count: usize) -> Self {
        self.reserve_auto_id = count;
        self
    }

    /// The statement context propagated by `WithCtx`.
    #[must_use]
    pub fn context(&self) -> Option<&std::rc::Rc<dyn tidb_tblctx::MutateContext>> {
        self.common.context.as_ref()
    }

    /// Whether this add belongs to an update.
    #[must_use]
    pub const fn is_update(&self) -> bool {
        self.is_update
    }

    /// Whether a new `_tidb_rowid` must be generated.
    #[must_use]
    pub const fn generate_record_id(&self) -> bool {
        self.generate_record_id
    }

    /// The auto-id batch size hinted by the caller.
    #[must_use]
    pub const fn reserve_auto_id(&self) -> usize {
        self.reserve_auto_id
    }

    /// Go `AddRecordOpt.GetCreateIdxOpt`.
    #[must_use]
    pub fn get_create_idx_opt(&self) -> CreateIdxOpt {
        CreateIdxOpt {
            common: self.common.clone(),
            ..CreateIdxOpt::default()
        }
    }
}

/// Go `table.UpdateRecordOpt`, including its conversions to the options used
/// by the delete/add and index halves of an update.
#[derive(Clone, Default)]
pub struct UpdateRecordOpt {
    common: CommonMutateOptions,
    skip_write_untouched_indices: bool,
}

impl UpdateRecordOpt {
    /// Creates the Go zero-value option set.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Go `WithCtx` for an update-record operation.
    #[must_use]
    pub fn with_ctx(mut self, context: std::rc::Rc<dyn tidb_tblctx::MutateContext>) -> Self {
        self.common.context = Some(context);
        self
    }

    /// The statement context propagated by `WithCtx`.
    #[must_use]
    pub fn context(&self) -> Option<&std::rc::Rc<dyn tidb_tblctx::MutateContext>> {
        self.common.context.as_ref()
    }

    /// Whether unchanged index entries may be left alone.
    #[must_use]
    pub const fn skip_write_untouched_indices(&self) -> bool {
        self.skip_write_untouched_indices
    }

    /// Go `UpdateRecordOpt.GetAddRecordOpt`.
    #[must_use]
    pub fn get_add_record_opt(&self) -> AddRecordOpt {
        AddRecordOpt {
            common: self.common.clone(),
            is_update: true,
            generate_record_id: true,
            reserve_auto_id: 0,
        }
    }

    /// Go `UpdateRecordOpt.GetAddRecordOptKeepRecordID`.
    #[must_use]
    pub fn get_add_record_opt_keep_record_id(&self) -> AddRecordOpt {
        AddRecordOpt {
            common: self.common.clone(),
            is_update: true,
            generate_record_id: false,
            reserve_auto_id: 0,
        }
    }

    /// Go `UpdateRecordOpt.GetCreateIdxOpt`.
    #[must_use]
    pub fn get_create_idx_opt(&self) -> CreateIdxOpt {
        CreateIdxOpt {
            common: self.common.clone(),
            ..CreateIdxOpt::default()
        }
    }
}

/// Go `table.CreateIdxOpt`.
#[derive(Clone, Default)]
pub struct CreateIdxOpt {
    common: CommonMutateOptions,
    ignore_assertion: bool,
    from_backfill: bool,
}

impl CreateIdxOpt {
    /// Creates the Go zero-value option set.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Go `WithCtx` for an index write.
    #[must_use]
    pub fn with_ctx(mut self, context: std::rc::Rc<dyn tidb_tblctx::MutateContext>) -> Self {
        self.common.context = Some(context);
        self
    }

    /// Go `WithIgnoreAssertion`.
    #[must_use]
    pub fn with_ignore_assertion(mut self) -> Self {
        self.ignore_assertion = true;
        self
    }

    /// Go `FromBackfill`.
    #[must_use]
    pub fn with_backfill_source(mut self) -> Self {
        self.from_backfill = true;
        self
    }

    /// The statement context propagated by `WithCtx`.
    #[must_use]
    pub fn context(&self) -> Option<&std::rc::Rc<dyn tidb_tblctx::MutateContext>> {
        self.common.context.as_ref()
    }

    /// Whether the index write skips transaction assertions.
    #[must_use]
    pub const fn ignore_assertion(&self) -> bool {
        self.ignore_assertion
    }

    /// Whether the index write comes from a DDL backfill worker.
    #[must_use]
    pub const fn from_backfill(&self) -> bool {
        self.from_backfill
    }
}

/// One enforced CHECK constraint compiled from persisted table metadata.
#[derive(Clone, Debug)]
struct KvCheckConstraint {
    name: String,
    expr: Expression,
    dependencies: Vec<String>,
    source: tidb_ast::Expr,
    build_zone: tidb_datatype::SessionTimeZone,
    build_like_default_escape: u8,
    zone_sensitive: bool,
    like_default_escape_sensitive: bool,
}

/// Go `CheckAndBuildIndexConditionString`'s restore flags
/// (`pkg/ddl/index.go`).
fn partial_index_condition_flags() -> tidb_parser_format::RestoreFlags {
    tidb_parser_format::RestoreFlags::STRING_SINGLE_QUOTES
        | tidb_parser_format::RestoreFlags::KEYWORD_LOWERCASE
        | tidb_parser_format::RestoreFlags::NAME_BACK_QUOTES
        | tidb_parser_format::RestoreFlags::SPACES_AROUND_BINARY_OPERATION
        | tidb_parser_format::RestoreFlags::WITHOUT_SCHEMA_NAME
        | tidb_parser_format::RestoreFlags::WITHOUT_TABLE_NAME
}

/// The lightweight evaluation context used by a partial-index predicate.
/// Index maintenance historically received only a session timezone rather
/// than the whole statement context; carrying the row and table columns here
/// preserves that narrow seam while still evaluating the compiled expression
/// through the same `tidb_expr` machinery as CHECK constraints.
struct IndexConditionContext<'a> {
    columns: &'a [crate::column::Column],
    row: &'a [Datum],
    zone: &'a SessionTimeZone,
}

impl tidb_exprctx::Columns for IndexConditionContext<'_> {
    fn get(&self, path: &[String]) -> Option<Datum> {
        let name = path.last()?;
        let offset = self
            .columns
            .iter()
            .position(|column| column.read().name.original().go_lower_eq(name))?;
        self.row.get(offset).cloned()
    }

    fn time_zone(&self) -> SessionTimeZone {
        self.zone.clone()
    }
}

#[derive(Debug, Default)]
struct TableAllocator(OnceLock<AutoIdAllocator>);

impl Clone for TableAllocator {
    fn clone(&self) -> Self {
        // Both table handles must share one reservation even if neither
        // has allocated an ID yet.
        (**self).clone().into()
    }
}

impl From<AutoIdAllocator> for TableAllocator {
    fn from(allocator: AutoIdAllocator) -> Self {
        Self(OnceLock::from(allocator))
    }
}

impl std::ops::Deref for TableAllocator {
    type Target = AutoIdAllocator;

    fn deref(&self) -> &Self::Target {
        self.0.get_or_init(AutoIdAllocator::new)
    }
}

impl std::ops::DerefMut for TableAllocator {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.0.get_or_init(AutoIdAllocator::new);
        self.0.get_mut().expect("table allocator initialized")
    }
}

/// A table whose rows live as TiKV-format bytes in a sorted key/value map.
#[derive(Clone, Debug)]
pub struct TableCommon {
    /// Go `table.Table.Meta()`: the `TableInfo` this table was loaded from
    /// (`TableFromMeta`), shared like Go's pointer and the one source of the
    /// table's scalar metadata; the fields below are what the loader derived
    /// from it. A table built from columns alone (a test fixture) carries
    /// its id here and what its setters record.
    meta: tidb_model::GoShared<tidb_model::TableInfo>,
    /// The table id (Go `TableInfo.ID`), the record-key prefix.
    pub(crate) table_id: i64,
    /// `(row count, average row length, data length, index length)` from Go
    /// `TableSizeStats.EstimateDataLength` for this catalog image.
    storage_statistics: (u64, u64, u64, u64),
    /// Per-physical-partition values used by Go
    /// `information_schema.PARTITIONS`. The logical table's aggregate stays
    /// in `storage_statistics`; these entries retain each partition's own
    /// row count and lengths.
    partition_storage_statistics: std::collections::BTreeMap<i64, (u64, u64, u64, u64)>,
    /// Go `TableCommon.Columns`: every column of `TableInfo.Columns` in
    /// metadata order, the ones a DDL is adding, dropping or changing
    /// included. A column's place here is its Go `ColumnInfo.Offset`: the
    /// slot a write row holds its value in, and what an index key part's
    /// offset addresses, public index or not. Go's DDL keeps the non-public
    /// columns after the public ones, so a public row is this list's public
    /// prefix.
    ///
    /// Behind an `Arc`, because this is METADATA and Go shares metadata by
    /// pointer: an `InfoSchema`'s `TableInfo` is immutable and every session
    /// holds the same one, with DDL building a NEW `TableInfo` rather than
    /// editing in place. Cloning a `TableCommon` -- which the narrow tier does
    /// per transaction and the wide node per catalog rebuild -- was deep-
    /// copying every column's name and collation strings, and the clone was
    /// the single heaviest write-path frame under sysbench. Mutators go
    /// through [`TableCommon::columns_mut`], whose `Arc::make_mut` is Go's
    /// build-a-new-TableInfo, one shared metadata copied only when a DDL
    /// actually changes it.
    pub(crate) columns: std::sync::Arc<Vec<crate::column::Column>>,
    /// Go `publicColumns`, the `Cols()` cache: the public columns of
    /// [`Self::columns`] in its order, hidden expression-index columns
    /// (`ColumnInfo.Hidden`) wherever DDL placed them, rebuilt by
    /// [`Self::reset_columns_cache`]. What every reader, planned expression
    /// and public row addresses.
    pub(crate) public_columns: std::sync::Arc<Vec<crate::column::Column>>,
    /// Go `hiddenColumns`, the `HiddenCols()` cache: the offsets in
    /// [`Self::public_columns`] of the columns whose Go `ColumnInfo.Hidden`
    /// is set, rebuilt by [`Self::reset_columns_cache`]. Go reads `Hidden`
    /// straight off each column, which a per-row lookup into the
    /// `TableInfo` would not afford.
    hidden_offsets: Vec<usize>,
    /// Go `visibleColumns`, the `VisibleCols()` cache: the offsets in
    /// [`Self::public_columns`] of the columns that are not hidden, rebuilt
    /// by [`Self::reset_columns_cache`].
    visible_offsets: std::borrow::Cow<'static, [usize]>,
    /// Go `writableColumns`, the `WritableCols()` cache: the offsets in
    /// [`Self::columns`] of the columns DML writes (every state but
    /// delete-only and delete-reorganization), rebuilt by
    /// [`Self::reset_columns_cache`].
    writable_offsets: std::borrow::Cow<'static, [usize]>,
    /// Go `model.IndexInfo.MVIndex`, carried as the SOURCE column each
    /// multi-valued index's single ARRAY key part was built over
    /// (`ColumnInfo.Dependences`, which DDL's `buildHiddenColumnInfoWithCheck`
    /// fills from the indexed expression). Keyed by index id. Empty unless a
    /// loader or DDL recorded a multi-valued part; an entry is what lets the
    /// planner rewrite `(v MEMBER OF (source))` onto this index's stored
    /// element keys.
    mv_key_part_sources: std::collections::BTreeMap<i64, String>,
    /// The statement budget a reader's own copy counts its scanned keys
    /// against (see [`Self::count_keys_read`]); `None` on catalog tables and
    /// on reads Go serves outside the coprocessor.
    keys_read: Option<tidb_kv::keys_read::KeysReadBudget>,
    /// Go `TableInfo.PKIsHandle`: the offset of the single integer primary-key
    /// column whose value IS the row handle, when the table has one.
    pub(crate) pk_handle_offset: Option<usize>,
    /// The table's indexes (Go `TableInfo.Indices`); `Arc`-shared like
    /// `columns`, for the same reason.
    pub(crate) indexes: std::sync::Arc<Vec<Index>>,
    /// Indexes a DDL is still adding or dropping; written by state only.
    nonpublic_indexes: std::sync::Arc<Vec<NonPublicIndex>>,
    /// Go `ColumnInfo.ChangingFieldType` of public columns, by offset: the
    /// type a MODIFY COLUMN that rewrites no rows is checking writes against.
    changing_field_types: std::collections::BTreeMap<usize, FieldType>,
    /// Go `IndexColumn.UseChangingType`, by index id: the key parts whose
    /// values are cast to their column's changing type.
    changing_index_parts: std::collections::BTreeMap<i64, Vec<usize>>,
    /// An ongoing partition reorganization, whose writes are mirrored.
    partition_reorg: Option<Box<PartitionDoubleWrite>>,
    /// Compiled `WHERE` predicates for partial indexes, keyed by the Go
    /// `IndexInfo.ID`. Keeping this sidecar separate from [`Index`] avoids
    /// widening every source-shaped index fixture while making the predicate
    /// available to every index write and backfill path.
    partial_index_conditions: std::collections::BTreeMap<i64, KvCheckConstraint>,
    /// Go `IndexInfo.ConditionExprString` as the in-process DDL installed it
    /// (restored with the DDL session's connection charset, then through the
    /// meta JSON reload). A predicate without one prints its restored source.
    pub(crate) partial_index_condition_texts: std::collections::BTreeMap<i64, String>,
    /// The AUTO_INCREMENT column's offset, if the table has one.
    auto_increment_offset: Option<usize>,
    /// Go's auto-id allocator, shared across the copies a transaction stages
    /// so that a consumed id is never returned (see [`AutoIdAllocator`]).
    auto_id: TableAllocator,
    pub(crate) row_id: Option<AutoIdAllocator>,
    /// The `AUTO_RANDOM` handle layout and its distinct TARID allocator.
    auto_random: Option<AutoRandomSpec>,
    auto_random_id: TableAllocator,
    /// Go `TableInfo.IsCommonHandle`: the clustered primary key's column
    /// offsets, whose encoding IS the row handle. Empty when the table has no
    /// clustered common handle.
    pub(crate) common_handle_offsets: Vec<usize>,
    /// Go `IndexColumn.Length` for each common-handle column.
    pub(crate) common_handle_prefix_lengths: Vec<i64>,
    /// During ALTER TABLE ... PARTITION BY / REMOVE PARTITIONING: the
    /// table's new ID (`PartitionInfo.NewTableID`) and the global indexes the
    /// job created (`DDLChangedIndex` true), whose entries are keyed under it.
    new_table_global_indexes: Option<(i64, Vec<i64>)>,
    /// The cluster's persisted new-collation mode, captured when this table
    /// object is built.
    ///
    /// Go keeps the same fact in `TableCommon.encoder` and hands it to every
    /// `index` it constructs. It is deliberately table state rather than a
    /// global read at each key/value call: one entry must never combine a
    /// legacy key with a new-collation restored-data value, or vice versa.
    pub(crate) use_new_collation: bool,
    /// Whether every loaded column is public. Point-read planning must not
    /// bypass the ordinary reader while a column is in a DDL transition.
    all_columns_public: bool,
    /// Go `TableCommon.writableConstraints`: enforced CHECK constraints not
    /// in delete-only/delete-reorganization state.
    check_constraints: std::sync::Arc<Vec<KvCheckConstraint>>,
    /// Go `TableInfo.Constraints`: the persisted CHECK metadata used by DDL,
    /// SHOW, CREATE LIKE, and dependency checks.
    check_constraint_infos: std::sync::Arc<Vec<tidb_model::table::ConstraintInfo>>,
    /// Go `TableInfo.Partition`: how the table's rows are spread over
    /// physical key prefixes, or `None` for an ordinary table whose rows all
    /// live under [`TableCommon::table_id`].
    ///
    /// This is the ONLY branch partitioning adds to the write path: every
    /// record key goes through [`TableCommon::record_physical_id`], which reads
    /// this field once and then has no cases left. See
    /// [`crate::partition_routing`].
    pub(crate) partition: Option<Box<crate::partition_routing::PartitionExpr>>,
    /// The physical ids a READ of this table may touch, when something has
    /// narrowed them: `PARTITION (p)` naming them explicitly, or pruning
    /// proving the rest cannot match. `None` is "every partition", which is
    /// also what an unpartitioned table always has.
    ///
    /// It lives on the table handle rather than beside the scan because
    /// EVERY read path -- the row cursor, the handle-range scan, the point
    /// get's partition probe -- already asks the table which ids its rows
    /// are under, so narrowing that one answer narrows all of them at once.
    /// A path that grew its own copy of the id list is exactly how a pruned
    /// read and an unpruned one come to disagree.
    ///
    /// Writes ignore it: a row's partition is a function of the ROW (Go's
    /// `locatePartition`), never of the statement's restriction.
    pub(crate) read_partitions: Option<Vec<i64>>,
    /// Go `cachedTable`'s runtime when the table is cached (`TableFromMeta`'s
    /// `newCachedTable`), shared by every clone of the table as Go shares the
    /// one table object of an infoschema.
    cached: Option<std::sync::Arc<cache::CachedTable>>,
}

/// Go point readers retain encoded values until Next decodes them. The batch
/// owns the storage result once; duplicate handles borrow the same bytes.
pub enum PointReadValues {
    Single(Option<Vec<u8>>),
    Batch {
        keys: Vec<Option<Key>>,
        values: std::collections::HashMap<Key, Vec<u8>>,
    },
}

/// Decoder metadata belongs to one reader's immutable table/statement image,
/// like Go NewRowDecoder. Mixed old/new rows initialize each path at most once.
pub struct PointRowDecoder {
    ordinary_columns: bool,
    v2: Option<(Vec<tidb_rowcodec::ColumnInfo>, Vec<i64>)>,
    general: Option<RowDecoder>,
}

impl PointRowDecoder {
    pub fn new(table: &TableCommon) -> Self {
        Self {
            ordinary_columns: !table
                .public_columns
                .iter()
                .any(|column| column.generated.is_some()),
            v2: None,
            general: None,
        }
    }

    pub fn decode(
        &mut self,
        table: &TableCommon,
        handle: &TableHandle,
        entry: &[u8],
        context: &RowDecodeContext,
    ) -> Result<Vec<Datum>, KvTableError> {
        if tidb_rowcodec::is_new_format(entry) && self.ordinary_columns {
            let (columns, handle_column_ids) = self.v2.get_or_insert_with(|| {
                let columns = table
                    .public_columns
                    .iter()
                    .enumerate()
                    .map(|(offset, column)| tidb_rowcodec::ColumnInfo {
                        id: column.read().id,
                        is_pk_handle: table.pk_handle_offset == Some(offset),
                        virtual_generated: false,
                        field_type: column.read().field_type.clone(),
                    })
                    .collect();
                let ids = table
                    .pk_handle_offset
                    .into_iter()
                    .chain(
                        table
                            .common_handle_offsets
                            .iter()
                            .copied()
                            .zip(&table.common_handle_prefix_lengths)
                            .filter(|(_, length)| **length == tidb_datatype::UNSPECIFIED_LENGTH)
                            .map(|(offset, _)| offset),
                    )
                    .filter_map(|offset| {
                        table
                            .public_columns
                            .get(offset)
                            .map(|column| column.read().id)
                    })
                    .collect();
                (columns, ids)
            });
            let codec_handle = match handle {
                TableHandle::Int(value) => tidb_rowcodec::Handle::Int(*value),
                TableHandle::Common(encoded) => {
                    let common = CommonHandle::new(encoded.clone())
                        .map_err(|error| KvTableError::Decode(format!("{error:?}")))?;
                    let parts = table
                        .common_handle_offsets
                        .iter()
                        .enumerate()
                        .filter(|(position, _)| {
                            table.common_handle_prefix_lengths.get(*position).copied()
                                == Some(tidb_datatype::UNSPECIFIED_LENGTH)
                        })
                        .filter_map(|(index, _)| common.encoded_column(index).map(<[u8]>::to_vec))
                        .collect();
                    tidb_rowcodec::Handle::Common(parts)
                }
            };
            let default_datum = |index: usize| {
                table.public_columns[index]
                    .origin_default_value(context.type_flags(), context.zone())
                    .map_err(|error| error.to_string())
            };
            return tidb_rowcodec::decode_row_to_datums(
                entry,
                columns,
                &tidb_rowcodec::DecodeRowOptions {
                    handle_column_ids,
                    handle: Some(&codec_handle),
                    default_datum: Some(&default_datum),
                    timezone: Some(context.zone()),
                    ..tidb_rowcodec::DecodeRowOptions::default()
                },
            )
            .map(|row| row.values)
            .map_err(|error| KvTableError::Decode(format!("{error:?}")));
        }
        if self.general.is_none() {
            self.general = Some(RowDecoder::for_table_read(
                table.public_columns.clone(),
                table.pk_handle_offset,
                table.common_handle_offsets.clone(),
                table.common_handle_prefix_lengths.clone(),
                None,
                table.use_new_collation,
                context.clone(),
            )?);
        }
        Ok(self
            .general
            .as_ref()
            .expect("initialized decoder")
            .decode_and_eval(handle, entry)?
            .into_parts()
            .0)
    }
}

impl PointReadValues {
    pub fn get(&self, index: usize) -> Option<&[u8]> {
        match self {
            Self::Single(value) => (index == 0).then_some(value.as_deref()).flatten(),
            Self::Batch { keys, values } => keys
                .get(index)?
                .as_ref()
                .and_then(|key| values.get(key))
                .map(Vec::as_slice),
        }
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn is_empty(&self) -> bool {
        match self {
            Self::Single(value) => value.is_none(),
            Self::Batch { keys, .. } => keys.is_empty(),
        }
    }
}

fn read_stored_record_one(
    store: &mut dyn TableStorage,
    physical_id: i64,
    handle: &TableHandle,
) -> Result<Option<(Key, Vec<u8>)>, KvTableError> {
    let key = Key::from_bytes(encode_row_key_with_handle(
        physical_id,
        &handle.record_handle(),
    ));
    read_stored_record_key(store, key)
}

fn read_stored_record_key(
    store: &mut dyn TableStorage,
    key: Key,
) -> Result<Option<(Key, Vec<u8>)>, KvTableError> {
    match store.get(&key) {
        Ok(entry) => Ok(Some((key, entry))),
        Err(StorageError::NotFound) => Ok(None),
        Err(error) => Err(KvTableError::from(error)),
    }
}

fn read_stored_record(
    store: &mut dyn TableStorage,
    physical_ids: Vec<i64>,
    handle: &TableHandle,
) -> Result<Option<(Key, Vec<u8>)>, KvTableError> {
    for id in physical_ids {
        let key = Key::from_bytes(encode_row_key_with_handle(id, &handle.record_handle()));
        if let Some(record) = read_stored_record_key(store, key)? {
            return Ok(Some(record));
        }
    }
    Ok(None)
}

/// The conflicting handle and its original constraint diagnostic travel together.
/// Go's duplicate-check path retains both instead of reading the same key again.
#[derive(Debug)]
pub struct RowConflict {
    pub handle: TableHandle,
    pub error: KvTableError,
    /// Whether the candidate's own record key collided (Go's
    /// `toBeCheckedRow.handleKey`) rather than one of its unique keys; REPLACE
    /// in `LOAD DATA` counts the two removals differently.
    pub on_record_key: bool,
    /// The candidate's key that collided (Go `keyValueWithDupInfo.newKey`):
    /// its record key, or the unique index entry's key.
    pub key: Vec<u8>,
}

/// A reader's range iterator under a statement budget: each entry it moves
/// past is one key its scan processed, unistore's `tableScanExec` /
/// `indexScanExec` row count. Over a staged overlay only the snapshot's
/// entries count (see [`StorageIterator::snapshot_entries_consumed`]): Go's
/// `UnionScan` merges the transaction's own rows in TiDB, and the coprocessor
/// under it never processed them.
struct KeysReadIterator {
    inner: Box<dyn StorageIterator>,
    budget: tidb_kv::keys_read::KeysReadBudget,
    /// The snapshot entries already charged to `budget`.
    charged: u64,
}

impl KeysReadIterator {
    fn charge_snapshot_entries(&mut self, consumed: u64) -> Result<(), StorageError> {
        let fresh = consumed.saturating_sub(self.charged);
        self.charged = self.charged.max(consumed);
        if fresh > 0 {
            self.budget.add(fresh)?;
        }
        Ok(())
    }
}

impl StorageIterator for KeysReadIterator {
    fn valid(&self) -> bool {
        self.inner.valid()
    }

    fn key(&self) -> &Key {
        self.inner.key()
    }

    fn value(&self) -> &[u8] {
        self.inner.value()
    }

    fn next(&mut self) -> Result<(), StorageError> {
        let Some(consumed) = self.inner.snapshot_entries_consumed() else {
            self.budget.add(1)?;
            return self.inner.next();
        };
        // The entries up to the one being moved past, then -- once the range
        // is exhausted -- any the advance consumed behind staged tombstones.
        self.charge_snapshot_entries(consumed)?;
        self.inner.next()?;
        if !self.inner.valid() {
            if let Some(consumed) = self.inner.snapshot_entries_consumed() {
                self.charge_snapshot_entries(consumed)?;
            }
        }
        Ok(())
    }

    fn snapshot_entries_consumed(&self) -> Option<u64> {
        self.inner.snapshot_entries_consumed()
    }

    fn close(&mut self) {
        self.inner.close();
    }
}

mod cache_size;
mod error;

/// The NULL half of Go `TableCommon.canSkip`: a NULL with no default and no
/// origin default is left out of the row value, since a read fills it back
/// as NULL.
fn skips_null_without_default(column: &tidb_model::ColumnInfo, value: &Datum) -> bool {
    value.is_null()
        && column.get_default_value().is_nil()
        && column.get_origin_default_value().is_nil()
}
pub use error::KvTableError;
use tidb_kv::staged_writes::{StagedWrites, TxnStaging};

/// Go `ShardIDFormat.Compose` for a SIGNED `BIGINT` handle, which is what
/// `_tidb_rowid` always is.
///
/// `NewShardIDFormat` computes `incrementalBits = RowIDBitLength - shardBits`
/// and then subtracts one more for the sign bit, so with
/// `SHARD_ROW_ID_BITS = 15` the shard occupies the top 15 value bits and the
/// counter keeps the low 48 -- which is why the corpus reads a row's shard as
/// `_tidb_rowid >> 48`.
///
/// Zero shard bits leave the id alone: an unsharded table's handle is the
/// counter itself.
fn compose_row_id_shard(shard_bits: u64, shard: i64, id: i64) -> i64 {
    if shard_bits == 0 {
        return id;
    }
    let incremental_bits = ROW_ID_BIT_LENGTH - shard_bits - 1;
    ((shard & ((1 << shard_bits) - 1)) << incremental_bits) | id
}

/// Go `autoid.RowIDBitLength`.
const ROW_ID_BIT_LENGTH: u64 = 64;

/// Go `col.State != StateDeleteOnly && != StateDeleteReorganization`: a
/// column DML writes its value into.
#[must_use]
pub(crate) fn is_column_writable(column: &crate::column::Column) -> bool {
    let state = column.read().state;
    state != tidb_model::SchemaState::DELETE_ONLY
        && state != tidb_model::SchemaState::DELETE_REORGANIZATION
}

/// [`TableCommon::columns_mut`]'s view of Go `TableCommon.Columns`; dropping
/// it rebuilds the derived column lists (Go `ResetColumnsCache`).
pub struct ColumnsMut<'a> {
    table: &'a mut TableCommon,
}

impl std::ops::Deref for ColumnsMut<'_> {
    type Target = Vec<crate::column::Column>;

    fn deref(&self) -> &Self::Target {
        &self.table.columns
    }
}

impl std::ops::DerefMut for ColumnsMut<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        std::sync::Arc::make_mut(&mut self.table.columns)
    }
}

impl Drop for ColumnsMut<'_> {
    fn drop(&mut self) {
        self.table.reset_columns_cache();
    }
}

static DENSE_COLUMN_OFFSETS: [usize; 256] = {
    let mut offsets = [0; 256];
    let mut index = 0;
    while index < offsets.len() {
        offsets[index] = index;
        index += 1;
    }
    offsets
};

fn reset_offsets<'a>(
    offsets: &'a mut std::borrow::Cow<'static, [usize]>,
    capacity: usize,
) -> &'a mut Vec<usize> {
    if matches!(offsets, std::borrow::Cow::Borrowed(_)) {
        *offsets = std::borrow::Cow::Owned(Vec::with_capacity(capacity));
    }
    let offsets = offsets.to_mut();
    offsets.clear();
    offsets.reserve(capacity);
    offsets
}

impl TableCommon {
    /// The mutable view a DDL takes of the shared column metadata
    /// ([`Self::columns`], Go `TableCommon.Columns`) -- Go's "build a new
    /// TableInfo": the first mutation after a share copies, an unshared
    /// table edits in place. The derived column lists are rebuilt when the
    /// view is dropped (Go `ResetColumnsCache`).
    pub fn columns_mut(&mut self) -> ColumnsMut<'_> {
        ColumnsMut { table: self }
    }

    /// Go `ResetColumnsCache`: the column lists derived from
    /// [`Self::columns`].
    pub fn reset_columns_cache(&mut self) {
        self.hidden_offsets.clear();
        let visible_offsets = reset_offsets(&mut self.visible_offsets, self.columns.len());
        let writable_offsets = reset_offsets(&mut self.writable_offsets, self.columns.len());
        let mut public_count = 0;
        for (offset, column) in self.columns.iter().enumerate() {
            let info = column.read();
            if info.state == tidb_model::SchemaState::PUBLIC {
                if info.hidden {
                    self.hidden_offsets.push(public_count);
                } else {
                    visible_offsets.push(public_count);
                }
                public_count += 1;
            }
            if info.state != tidb_model::SchemaState::DELETE_ONLY
                && info.state != tidb_model::SchemaState::DELETE_REORGANIZATION
            {
                writable_offsets.push(offset);
            }
        }
        self.public_columns = if public_count == self.columns.len() {
            std::sync::Arc::clone(&self.columns)
        } else {
            std::sync::Arc::new(
                self.columns
                    .iter()
                    .filter(|column| column.read().state == tidb_model::SchemaState::PUBLIC)
                    .cloned()
                    .collect(),
            )
        };
    }

    /// Go `Meta().ID`: the table's id.
    #[must_use]
    pub const fn table_id(&self) -> i64 {
        self.table_id
    }

    /// Re-keys the table under another physical id (a partition's).
    pub fn set_table_id(&mut self, id: i64) {
        self.table_id = id;
    }

    /// The shared public column list (Go `Cols()`).
    #[must_use]
    pub fn columns_arc(&self) -> &std::sync::Arc<Vec<crate::column::Column>> {
        &self.public_columns
    }

    /// The shared index list.
    #[must_use]
    pub fn indexes_arc(&self) -> &std::sync::Arc<Vec<Index>> {
        &self.indexes
    }

    /// The shared index list, for copy-on-write edits.
    pub fn indexes_arc_mut(&mut self) -> &mut std::sync::Arc<Vec<Index>> {
        &mut self.indexes
    }

    /// Clears Go `TableInfo.PKIsHandle`: the table's rows are keyed by the
    /// implicit row id instead.
    pub fn clear_pk_handle(&mut self) {
        if self.meta.read().pk_is_handle {
            self.update_meta(|meta| meta.pk_is_handle = false);
        }
    }

    /// The auto-increment allocator.
    #[must_use]
    pub fn auto_id(&self) -> &AutoIdAllocator {
        &self.auto_id
    }

    /// The auto-increment allocator, mutably.
    pub fn auto_id_mut(&mut self) -> &mut AutoIdAllocator {
        &mut self.auto_id
    }

    /// The hidden row-id allocator.
    #[must_use]
    pub fn row_id(&self) -> Option<&AutoIdAllocator> {
        self.row_id.as_ref()
    }

    /// The hidden row-id allocator, mutably.
    pub fn row_id_mut(&mut self) -> &mut Option<AutoIdAllocator> {
        &mut self.row_id
    }

    /// The auto-random allocator.
    #[must_use]
    pub fn auto_random_id(&self) -> &AutoIdAllocator {
        &self.auto_random_id
    }

    /// The auto-random allocator, mutably.
    pub fn auto_random_id_mut(&mut self) -> &mut AutoIdAllocator {
        &mut self.auto_random_id
    }

    /// Partial-index condition texts by index id.
    #[must_use]
    pub fn partial_index_condition_texts(&self) -> &std::collections::BTreeMap<i64, String> {
        &self.partial_index_condition_texts
    }

    /// Partial-index condition texts, mutably.
    pub fn partial_index_condition_texts_mut(
        &mut self,
    ) -> &mut std::collections::BTreeMap<i64, String> {
        &mut self.partial_index_condition_texts
    }

    /// The partitions a read is restricted to, if any.
    #[must_use]
    pub fn read_partitions(&self) -> Option<&[i64]> {
        self.read_partitions.as_deref()
    }

    /// The partition restriction, mutably.
    pub fn read_partitions_mut(&mut self) -> &mut Option<Vec<i64>> {
        &mut self.read_partitions
    }

    /// The partition spec, mutably.
    pub fn partition_mut(&mut self) -> &mut Option<Box<crate::partition_routing::PartitionExpr>> {
        &mut self.partition
    }

    /// Whether the table uses the new-collation encoding, mutably.
    pub fn use_new_collation_mut(&mut self) -> &mut bool {
        &mut self.use_new_collation
    }

    /// Go `Cols()`: the public columns in metadata order, hidden
    /// expression-index columns included.
    #[must_use]
    pub fn columns(&self) -> &[crate::column::Column] {
        &self.public_columns
    }

    /// [`Self::columns`] as the shared list itself (Go `Cols()` returns the
    /// table's cached slice, not a copy).
    #[must_use]
    pub fn shared_columns(&self) -> std::sync::Arc<Vec<crate::column::Column>> {
        std::sync::Arc::clone(&self.public_columns)
    }

    /// Go `DeletableCols()`: every column, Go `TableCommon.Columns`, in
    /// `TableInfo.Columns` order. A column's position is its offset.
    #[must_use]
    pub fn deletable_columns(&self) -> &[crate::column::Column] {
        &self.columns
    }

    /// Go `WritableCols()`: the columns DML writes, every state but
    /// delete-only and delete-reorganization, with their offsets in
    /// [`Self::columns`].
    pub fn writable_columns(
        &self,
    ) -> impl ExactSizeIterator<Item = (usize, &crate::column::Column)> {
        self.writable_offsets
            .iter()
            .map(|offset| (*offset, &self.columns[*offset]))
    }

    /// Whether a DDL holds any column in a non-public state.
    #[must_use]
    pub fn has_nonpublic_columns(&self) -> bool {
        self.columns.len() != self.public_columns.len()
    }

    pub fn indexes_mut(&mut self) -> &mut Vec<Index> {
        std::sync::Arc::make_mut(&mut self.indexes)
    }

    /// Builds an empty table from columns alone (a test fixture's or a
    /// synthesized table's). Its rows live in the statement's store, as Go's
    /// table reaches them through `sctx.Txn()`.
    #[must_use]
    pub fn new(table_id: i64, columns: Vec<crate::column::Column>) -> Self {
        Self::with_collation(table_id, columns, new_collation_enabled())
    }

    /// [`Self::new`] with an already captured persisted collation mode.
    ///
    /// This mirrors Go `TableFromMetaWithCollate`: loaders and DDL backfills
    /// that already own the cluster/job setting pass it once, and every key
    /// and index value generated by the table uses that immutable copy.
    #[must_use]
    pub fn with_collation(
        table_id: i64,
        columns: Vec<crate::column::Column>,
        use_new_collation: bool,
    ) -> Self {
        // A table built from columns alone: its `TableInfo` lists them in
        // order, each `Offset` its place, as Go's DDL leaves them.
        for (offset, column) in columns.iter().enumerate() {
            let mut info = column.info.write();
            info.offset = offset as i64;
            info.state = tidb_model::SchemaState::PUBLIC;
            sync_fixture_generation(&mut info, column.generated.as_ref());
        }
        let meta = tidb_model::TableInfo {
            id: table_id,
            columns: tidb_model::GoSharedPointerSlice::from_handles(
                columns
                    .iter()
                    .map(|column| Some(column.info.clone()))
                    .collect(),
            ),
            ..tidb_model::TableInfo::default()
        };
        Self::over_meta(meta, columns, use_new_collation)
    }

    /// Go `TableFromMeta`'s table over the `TableInfo` it was loaded from:
    /// `columns` are `meta`'s public columns, sharing its `ColumnInfo`s.
    #[must_use]
    pub fn loaded(meta: tidb_model::TableInfo, columns: Vec<crate::column::Column>) -> Self {
        Self::over_meta(meta, columns, new_collation_enabled())
    }

    /// Constructs a loaded table whose columns were checked in metadata
    /// order and are all public and visible.
    pub(crate) fn loaded_public_columns(
        meta: tidb_model::TableInfo,
        columns: Vec<crate::column::Column>,
        pk_handle_offset: Option<usize>,
    ) -> Self {
        let table_id = meta.id;
        Self::loaded_public_columns_from_handle(
            tidb_model::GoShared::new(meta),
            table_id,
            columns,
            pk_handle_offset,
        )
    }

    pub(crate) fn loaded_public_columns_from_handle(
        meta: tidb_model::GoShared<tidb_model::TableInfo>,
        table_id: i64,
        columns: Vec<crate::column::Column>,
        pk_handle_offset: Option<usize>,
    ) -> Self {
        let count = columns.len();
        let mut table = Self::new_over_meta(meta, table_id, columns, new_collation_enabled(), true);
        let offsets = DENSE_COLUMN_OFFSETS.get(..count).map_or_else(
            || std::borrow::Cow::Owned((0..count).collect()),
            std::borrow::Cow::Borrowed,
        );
        table.visible_offsets = offsets.clone();
        table.writable_offsets = offsets;
        table.pk_handle_offset = pk_handle_offset;
        table
    }

    fn over_meta(
        meta: tidb_model::TableInfo,
        columns: Vec<crate::column::Column>,
        use_new_collation: bool,
    ) -> Self {
        let table_id = meta.id;
        let mut table = Self::new_over_meta(
            tidb_model::GoShared::new(meta),
            table_id,
            columns,
            use_new_collation,
            false,
        );
        table.refresh_from_meta();
        table
    }

    fn new_over_meta(
        meta: tidb_model::GoShared<tidb_model::TableInfo>,
        table_id: i64,
        columns: Vec<crate::column::Column>,
        use_new_collation: bool,
        all_columns_public: bool,
    ) -> Self {
        static EMPTY_COLUMNS: LazyLock<Arc<Vec<crate::column::Column>>> =
            LazyLock::new(Arc::default);
        static EMPTY_INDEXES: LazyLock<Arc<Vec<Index>>> = LazyLock::new(Arc::default);
        static EMPTY_NONPUBLIC_INDEXES: LazyLock<Arc<Vec<NonPublicIndex>>> =
            LazyLock::new(Arc::default);
        static EMPTY_CHECKS: LazyLock<Arc<Vec<KvCheckConstraint>>> = LazyLock::new(Arc::default);
        static EMPTY_CHECK_INFOS: LazyLock<Arc<Vec<tidb_model::table::ConstraintInfo>>> =
            LazyLock::new(Arc::default);
        let columns = Arc::new(columns);
        let public_columns = Arc::clone(if all_columns_public {
            &columns
        } else {
            &EMPTY_COLUMNS
        });
        let allocator = || {
            if all_columns_public {
                TableAllocator::default()
            } else {
                AutoIdAllocator::new().into()
            }
        };
        TableCommon {
            meta,
            table_id,
            storage_statistics: (0, 0, 0, 0),
            partition_storage_statistics: std::collections::BTreeMap::new(),
            public_columns,
            columns,
            hidden_offsets: Vec::new(),
            visible_offsets: std::borrow::Cow::Borrowed(&[]),
            writable_offsets: std::borrow::Cow::Borrowed(&[]),
            mv_key_part_sources: std::collections::BTreeMap::new(),
            keys_read: None,
            pk_handle_offset: None,
            indexes: Arc::clone(&EMPTY_INDEXES),
            nonpublic_indexes: Arc::clone(&EMPTY_NONPUBLIC_INDEXES),
            changing_field_types: std::collections::BTreeMap::new(),
            changing_index_parts: std::collections::BTreeMap::new(),
            partition_reorg: None,
            partial_index_conditions: std::collections::BTreeMap::new(),
            partial_index_condition_texts: std::collections::BTreeMap::new(),
            common_handle_offsets: Vec::new(),
            common_handle_prefix_lengths: Vec::new(),
            auto_increment_offset: None,
            auto_id: allocator(),
            row_id: None,
            auto_random: None,
            auto_random_id: allocator(),
            new_table_global_indexes: None,
            use_new_collation,
            all_columns_public: true,
            check_constraints: Arc::clone(&EMPTY_CHECKS),
            check_constraint_infos: Arc::clone(&EMPTY_CHECK_INFOS),
            partition: None,
            read_partitions: None,
            cached: None,
        }
    }

    /// Publishes Go's four `information_schema.tables` statistics values.
    pub fn set_storage_statistics(&mut self, statistics: (u64, u64, u64, u64)) {
        self.storage_statistics = statistics;
    }

    /// Go `TableSizeStats.EstimateDataLength` for this catalog image.
    #[must_use]
    pub const fn storage_statistics(&self) -> (u64, u64, u64, u64) {
        self.storage_statistics
    }

    /// Publishes one physical partition's Go row/length estimates.
    pub fn set_partition_storage_statistics(
        &mut self,
        physical_id: i64,
        statistics: (u64, u64, u64, u64),
    ) {
        self.partition_storage_statistics
            .insert(physical_id, statistics);
    }

    /// Go `TableSizeStats.GetTableRows` plus
    /// `GetDataAndIndexLength` for one physical partition.
    #[must_use]
    pub fn partition_storage_statistics(&self, physical_id: i64) -> (u64, u64, u64, u64) {
        self.partition_storage_statistics
            .get(&physical_id)
            .copied()
            .unwrap_or_default()
    }

    /// Clears statement-derived information-schema size values.
    pub fn clear_storage_statistics(&mut self) {
        self.storage_statistics = (0, 0, 0, 0);
        self.partition_storage_statistics.clear();
    }

    /// Rebinds a freshly loaded table to a collation mode its outer plan
    /// already captured.
    ///
    /// The consuming form keeps this a construction step. The DDL backfill
    /// needs it because the shared catalog loader has already materialised all
    /// other table fields before the job-specific `UseNewCollate` is applied.
    #[must_use]
    pub fn with_new_collation_mode(mut self, use_new_collation: bool) -> Self {
        self.use_new_collation = use_new_collation;
        self
    }

    /// Whether persisted keys and expressions use the captured new-collation
    /// encoding mode (Go `table.Table.UseNewCollate`).
    #[must_use]
    pub const fn use_new_collation(&self) -> bool {
        self.use_new_collation
    }

    /// Carries the source catalog's column publication state into planning.
    pub fn set_all_columns_public(&mut self, public: bool) {
        self.all_columns_public = public;
    }

    /// Go isPointGetConvertableSchema's public-column prerequisite.
    pub const fn all_columns_public(&self) -> bool {
        self.all_columns_public
    }

    /// Go `session.HasDirtyContent(tid)`: whether the CURRENT transaction (or,
    /// in autocommit, the current statement) has staged a row write to this
    /// table. `staged` is that transaction's shared [`StagedWrites`] -- see
    /// the statement context's `staged_writes`.
    ///
    /// Its readers are the planner-side gate Go spells `tableHasDirtyContent`
    /// (`pkg/planner/core/util.go:156`), which decides whether a `UnionScan`
    /// sits above the reader; see the executor's `IndexRangeSourceExec`
    /// for the row ORDER that operator imposes.
    #[must_use]
    pub fn has_dirty_content(&self, staged: &StagedWrites) -> bool {
        staged.has_dirty_content(self.table_id)
    }

    /// An adapter over `contains`: Go `memBufSnap.Get(checkKey)`'s answer for one row handle: does the
    /// current transaction hold a staged write under this record key? A
    /// staged DELETE stages a tombstone and still answers true, exactly as
    /// Go's probe succeeds on the tombstone value.
    #[must_use]
    pub fn record_key_is_staged(
        &self,
        staged: &StagedWrites,
        physical_id: i64,
        handle: &TableHandle,
    ) -> bool {
        let key = encode_row_key_with_handle(physical_id, &handle.record_handle());
        staged.contains(self.table_id, &key)
    }

    /// Records how this table is partitioned (Go's `TableInfo.Partition`),
    /// which is what makes its record keys carry a partition id.
    pub fn set_partition(&mut self, partition: crate::partition_routing::PartitionExpr) {
        self.partition = Some(Box::new(partition));
    }

    /// The table's partitioning, or `None` for an ordinary table.
    #[must_use]
    pub fn partition(&self) -> Option<&crate::partition_routing::PartitionExpr> {
        self.partition.as_deref()
    }

    /// Go `TableInfo.PlacementPolicyRef`, by name.
    #[must_use]
    pub fn placement_policy(&self) -> Option<tidb_model::PolicyRefInfo> {
        self.meta
            .read()
            .placement_policy_ref
            .as_ref()
            .map(|policy| policy.read().clone())
    }

    /// How many rows each partition holds, in definition order, or an empty
    /// vector for an unpartitioned table.
    ///
    /// This is what Go reports as `information_schema.partitions.TABLE_ROWS`.
    /// It sees where a row was routed WITHOUT going through the read path, so
    /// it and `SELECT ... PARTITION (p)` pin the routing against real TiDB's
    /// captured answers independently -- a router and a selection that were
    /// wrong the same way would still disagree with one of the two.
    ///
    /// # Errors
    ///
    /// [`KvTableError::Storage`] when the backend refuses a scan.
    pub fn partition_row_counts(
        &self,
        store: &mut dyn TableStorage,
    ) -> Result<Vec<(String, usize)>, KvTableError> {
        if self.partition.is_none() {
            return Ok(Vec::new());
        }
        let Some(pi) = self.meta.read().get_partition_info() else {
            return Ok(Vec::new());
        };
        let definitions = pi.read().definitions.snapshot();
        let mut counts = Vec::with_capacity(definitions.len());
        for definition in &definitions {
            let (low, high) = get_table_handle_key_range(definition.id);
            let mut upper = high;
            upper.push(0);
            let mut iterator = store
                .iter(Some(&Key::from_bytes(low)), Some(&Key::from_bytes(upper)))
                .map_err(KvTableError::from)?;
            let mut rows = 0;
            while iterator.valid() {
                rows += 1;
                iterator.next().map_err(KvTableError::from)?;
            }
            iterator.close();
            counts.push((definition.name.original().to_owned(), rows));
        }
        Ok(counts)
    }

    /// The table's record-row count: the embedded-tier equivalent of the
    /// row count Go's session stats-delta flush maintains in
    /// `mysql.stats_meta`. A table written but never ANALYZEd plans from
    /// this real count with the pseudo distribution (Go
    /// `GetStatsTable` rule 3), so the planner needs the same number the
    /// flushed delta would have produced.
    pub fn stats_row_count(&self, store: &mut dyn TableStorage) -> Result<i64, KvTableError> {
        self.stats_row_count_for_physical_id(store, self.table_id)
    }

    /// Reads the record count for one physical table ID, including a single
    /// partition's keyspace. Stats-meta rows are keyed by these IDs.
    pub fn stats_row_count_for_physical_id(
        &self,
        store: &mut dyn TableStorage,
        physical_table_id: i64,
    ) -> Result<i64, KvTableError> {
        let (low, high) = get_table_handle_key_range(physical_table_id);
        let mut upper = high;
        upper.push(0);
        let mut iterator = store
            .iter(Some(&Key::from_bytes(low)), Some(&Key::from_bytes(upper)))
            .map_err(KvTableError::from)?;
        let mut rows = 0i64;
        while iterator.valid() {
            rows += 1;
            iterator.next().map_err(KvTableError::from)?;
        }
        iterator.close();
        Ok(rows)
    }

    /// The physical table id `row`'s record key is written under: the
    /// partition it routes into, or the table itself.
    ///
    /// This is the whole of "an unpartitioned table is a table with one
    /// partition whose id is its own" -- every write site calls this instead
    /// of reading `table_id`, so none of them carries a partitioning branch.
    pub fn record_physical_id(
        &self,
        row: &[Datum],
        ctx: &dyn tidb_exprctx::Columns,
    ) -> Result<i64, KvTableError> {
        if self.partition.is_none() {
            return Ok(self.table_id);
        }
        // Go `locatePartition`: `pi.Definitions[idx].ID`.
        let (_, id) = self.locate_partition_idx(row, ctx).map_err(routing_error)?;
        Ok(id)
    }

    /// Go `locatePartitionIdx`, with the definition the ordinal names in
    /// `TableInfo.Partition.Definitions`.
    fn locate_partition_idx(
        &self,
        row: &[Datum],
        ctx: &dyn tidb_exprctx::Columns,
    ) -> Result<(usize, i64), crate::partition_routing::RoutingError> {
        let partition = self
            .partition
            .as_deref()
            .expect("locate_partition_idx on an unpartitioned table");
        let pi = self
            .meta
            .read()
            .get_partition_info()
            .expect("a partitioned table's TableInfo carries its PartitionInfo");
        let pi = pi.read();
        // Go passes `pi.Num`; the definition count is the same number for
        // every enabled partitioning this tier writes.
        pi.definitions.with_visible(|definitions| {
            let idx = partition.locate_partition_common(
                definitions.len() as u64,
                row,
                &self.public_columns,
                ctx,
            )?;
            Ok((idx, definitions[idx].id))
        })
    }

    /// Encodes the selected row's lock identity without rereading storage.
    pub fn row_lock_key(
        &self,
        handle: &TableHandle,
        row: &[Datum],
        ctx: &dyn tidb_exprctx::Columns,
    ) -> Result<Vec<u8>, KvTableError> {
        Ok(encode_row_key_with_handle(
            self.record_physical_id(row, ctx)?,
            &handle.record_handle(),
        ))
    }

    /// Verifies the partition selected for one INSERT row.
    ///
    /// Reads may narrow their physical key ranges, but an INSERT must still
    /// route the completed row normally and then reject it when that route is
    /// outside the statement's named set.  Keeping this beside
    /// [`Self::record_physical_id`] gives VALUES and INSERT...SELECT the same
    /// generated-column-aware decision.
    pub fn validate_insert_partitions(
        &self,
        row: &[Datum],
        selected: &[i64],
        ctx: &dyn tidb_exprctx::Columns,
    ) -> Result<(), KvTableError> {
        if selected.contains(&self.record_physical_id(row, ctx)?) {
            Ok(())
        } else {
            Err(KvTableError::Mysql(tidb_terror::MysqlError::from_terror(
                &crate::table_errors::ERR_ROW_DOES_NOT_MATCH_GIVEN_PARTITION_SET
                    .gen_with_stack_by_args(&[]),
            )))
        }
    }

    /// Verifies both ends of one partition-qualified UPDATE.
    ///
    /// Go's `partitionTableWithGivenSets.UpdateRecord` rejects a row that was
    /// read outside the selection as well as one whose new values would move
    /// it outside.  The former is normally guaranteed by the read path; the
    /// latter is the write-boundary check that prevents a selected `p0` row
    /// from silently becoming a `p1` row.
    pub fn validate_update_partitions(
        &self,
        old_row: &[Datum],
        new_row: &[Datum],
        selected: &[i64],
        ctx: &dyn tidb_exprctx::Columns,
    ) -> Result<(), KvTableError> {
        self.validate_insert_partitions(old_row, selected, ctx)?;
        self.validate_insert_partitions(new_row, selected, ctx)
    }

    /// The definition ordinal and physical table id each HANDLE routes to.
    ///
    /// This is Go `BatchPointGetPlan.getPartitionIdxs` before its caller
    /// removes handles outside the statement's explicit/pruned partition
    /// set. Keeping the route aligned with the handle list lets the executor
    /// issue one physical row read per handle instead of probing every
    /// partition.
    pub fn handle_partition_routes(
        &self,
        handles: &[TableHandle],
        zone: &SessionTimeZone,
        ctx: &dyn tidb_exprctx::Columns,
    ) -> Vec<Option<(usize, i64)>> {
        if self.partition.is_none() {
            return vec![None; handles.len()];
        }
        handles
            .iter()
            .map(|handle| {
                let mut row = vec![Datum::Null; self.public_columns.len()];
                self.fill_handle_columns(&mut row, handle, zone).ok()?;
                self.row_partition_route(&row, ctx)
            })
            .collect()
    }

    /// Routes a complete or key-only source row to its readable partition.
    ///
    /// Go's common-handle batch point get uses `IndexValues`, not the encoded
    /// handle, because a collation sort key may not contain the original SQL
    /// value. Integer-handle callers can still build the row from the handle.
    pub fn row_partition_route(
        &self,
        row: &[Datum],
        ctx: &dyn tidb_exprctx::Columns,
    ) -> Option<(usize, i64)> {
        self.partition.as_ref()?;
        let (ordinal, id) = self.locate_partition_idx(row, ctx).ok()?;
        self.record_physical_ids()
            .contains(&id)
            .then_some((ordinal, id))
    }

    /// Go `BatchPointGetPlan.AccessObject().Partitions`: the partitions a set
    /// of HANDLES routes into, named as declared and in DEFINITION order,
    /// deduplicated.
    ///
    /// Empty for an unpartitioned table, which is what makes the caller's
    /// annotation unconditional: `partition:` is printed exactly when there
    /// is something to print.
    ///
    /// Go builds one zero-valued row per handle, copies ONLY the handle
    /// column into it (`physical_batch_point_get.go:900`), and evaluates the
    /// partition expression over that -- so a partition expression reading a
    /// column the handle does not determine sees NULL, exactly as here. A
    /// handle that routes nowhere (`ErrNoPartitionForGivenValue`) is Go's
    /// `pIdx = -1`, which drops the handle from the plan altogether; it
    /// contributes no partition name either way, which is all this answers.
    ///
    /// # Recorded (`tests/integrationtest/r/planner/core/partition_pruner.result`)
    ///
    /// ```text
    /// create table t (a int primary key, b int, key (b))
    ///   partition by hash(a) (partition P0, partition p1, partition P2);
    /// explain format = 'brief' select * from t where a IN (1, 2);
    ///   Batch_Point_Get  2.00  root  table:t, partition:p1,P2  handle:[1 2], ...
    /// ```
    ///
    /// The names keep the case they were DECLARED in (`p1,P2`), not the case
    /// the statement wrote, and the order is the definition order rather than
    /// the handle order -- Go sorts the ordinals before naming them.
    #[must_use]
    pub fn handle_partition_names(
        &self,
        handles: &[TableHandle],
        zone: &SessionTimeZone,
        ctx: &dyn tidb_exprctx::Columns,
    ) -> Vec<String> {
        if self.partition.is_none() {
            return Vec::new();
        }
        let Some(pi) = self.meta.read().get_partition_info() else {
            return Vec::new();
        };
        let names = pi
            .read()
            .definitions
            .map_visible(|definition| definition.name.original().to_owned());
        let mut ordinals: Vec<usize> = Vec::new();
        for (ordinal, _) in self
            .handle_partition_routes(handles, zone, ctx)
            .into_iter()
            .flatten()
        {
            if !ordinals.contains(&ordinal) {
                ordinals.push(ordinal);
            }
        }
        ordinals.sort_unstable();
        ordinals
            .into_iter()
            .filter_map(|ordinal| names.get(ordinal).cloned())
            .collect()
    }

    /// Every physical table id a READ of this table has to touch, ascending.
    ///
    /// A read that has only a HANDLE cannot route -- the partition is a
    /// function of the ROW -- so it probes these in turn. For an ordinary
    /// table that is the single-element list holding the table id, which is
    /// why the probe needs no unpartitioned special case. When something has
    /// narrowed the read (`PARTITION (p)`, pruning) it is that narrower list;
    /// see [`TableCommon::read_partitions`].
    pub fn record_physical_ids(&self) -> Vec<i64> {
        if let Some(ids) = &self.read_partitions {
            return ids.clone();
        }
        self.partition_physical_ids()
    }

    /// Go `PartitionInfo.Definitions[*].ID` of a partitioned table, or the
    /// table id of an ordinary one.
    fn partition_physical_ids(&self) -> Vec<i64> {
        match self.meta.read().get_partition_info() {
            Some(pi) if self.partition.is_some() => pi
                .read()
                .definitions
                .map_visible(|definition| definition.id),
            _ => vec![self.table_id],
        }
    }

    /// The id a READ of this table looks its STATISTICS up under: Go's
    /// `DataSource.PhysicalTableID`, which
    /// `ds.StatisticTable = stats.GetStatsTable(ds.SCtx(), ds.TableInfo,
    /// ds.PhysicalTableID)` (`planner/core/stats.go`) passes straight
    /// through.
    ///
    /// A read narrowed to ONE physical table is that table -- an ordinary
    /// table, or a single partition under static pruning, where Go builds a
    /// DataSource per partition and `ANALYZE` stores a histogram per physical
    /// id without merging a logical one. A read spanning several is the
    /// logical table, which is the id dynamic pruning analyzes and stores its
    /// merged histogram under.
    ///
    /// Reading a partition's rows while asking the LOGICAL id for their
    /// distribution is why `analyze table tstring all columns` left
    /// `select * from tstring where a<='b'` printing `stats:pseudo` over a
    /// partition TiDB has real statistics for.
    pub fn stats_physical_id(&self) -> i64 {
        match self.record_physical_ids().as_slice() {
            [only] => *only,
            _ => self.table_id,
        }
    }

    /// Restricts every READ of this handle to `ids`, which must be physical
    /// partition ids of this table in ascending order.
    ///
    /// Narrowing is CUMULATIVE: a second call intersects with the first, so
    /// `SELECT ... FROM t PARTITION (p1) WHERE a < 10` reads neither more
    /// than `p1` nor more than the predicate admits, whichever order the two
    /// restrictions arrive in.
    pub fn restrict_read_to_partitions(&mut self, ids: &[i64]) {
        let narrowed = match &self.read_partitions {
            Some(existing) => existing
                .iter()
                .copied()
                .filter(|id| ids.contains(id))
                .collect(),
            None => ids.to_vec(),
        };
        self.read_partitions = Some(narrowed);
    }

    /// Go FindIndexByColumnsForForeignKey, also used by ALTER validation.
    /// The outer Option distinguishes a missing access path from an integer
    /// clustered record key, which needs no secondary index.
    pub fn foreign_key_lookup_index(&self, columns: &[usize]) -> Option<Option<i64>> {
        if columns.len() == 1 && self.pk_handle_offset == Some(columns[0]) {
            return Some(None);
        }
        self.indexes
            .iter()
            .find(|index| {
                index.column_offsets.starts_with(columns)
                    && columns.iter().enumerate().all(|(position, offset)| {
                        let length = index.prefix_length(position);
                        length == tidb_datatype::UNSPECIFIED_LENGTH
                            || length >= self.public_columns[*offset].read().field_type.flen()
                    })
                    && self.partial_index_safe_for_columns(index, columns)
            })
            .map(|index| Some(index.read().id))
    }

    /// The stored record for `handle` -- its key AND its bytes -- found by
    /// probing the partitions, or `None` when none holds it.
    ///
    /// The bytes come back with the key because every caller that wants the
    /// key wants either the row or nothing, and fetching them separately
    /// would double the round trips a point read costs -- which the access-
    /// path tests count.
    pub fn stored_record(
        &self,
        store: &mut dyn TableStorage,
        handle: &TableHandle,
    ) -> Result<Option<(Key, Vec<u8>)>, KvTableError> {
        if self.read_partitions.is_none() && self.partition.is_none() {
            return read_stored_record_one(store, self.table_id, handle);
        }
        read_stored_record(store, self.record_physical_ids(), handle)
    }

    /// The record key each of `handles` names, Go `EncodeRowKeyWithHandle(tID,
    /// handle)` with `tID` the routed partition (`planPhysIDs`) or the table.
    /// `None` when a partitioned table's handle is not routed to one
    /// partition, so no single key can be named before reading.
    pub fn record_lock_keys(
        &self,
        handles: &[TableHandle],
        physical_ids: Option<&[i64]>,
    ) -> Option<Vec<Key>> {
        match physical_ids {
            Some(ids) if ids.len() == handles.len() => Some(
                handles
                    .iter()
                    .zip(ids)
                    .map(|(handle, id)| {
                        Key::from_bytes(encode_row_key_with_handle(*id, &handle.record_handle()))
                    })
                    .collect(),
            ),
            Some(_) => None,
            None if self.read_partitions.is_none() && self.partition.is_none() => Some(
                handles
                    .iter()
                    .map(|handle| {
                        Key::from_bytes(encode_row_key_with_handle(
                            self.table_id,
                            &handle.record_handle(),
                        ))
                    })
                    .collect(),
            ),
            None => None,
        }
    }

    /// [`TableCommon::stored_record`] without the bytes.
    fn stored_record_key(
        &self,
        store: &mut dyn TableStorage,
        handle: &TableHandle,
    ) -> Result<Option<Key>, KvTableError> {
        Ok(self.stored_record(store, handle)?.map(|(key, _)| key))
    }

    /// One stored record per requested handle, in request order; `None`
    /// where the row is absent.
    ///
    /// Reads through one batched storage call across physical partitions -- Go's
    /// `BatchPointGetExec.initialize` fetching every handle with a single
    /// `BatchGet` -- instead of one point read per handle. A handle whose
    /// row is absent yields `None`, Go's point get that finds nothing.
    pub fn stored_records_batched(
        &self,
        store: &mut dyn TableStorage,
        handles: &[TableHandle],
        physical_ids: Option<&[i64]>,
    ) -> Result<PointReadValues, KvTableError> {
        let mut rows = vec![None; handles.len()];
        // The storage layer groups keys by region and schedules those reads
        // together. Splitting here by physical table would serialize otherwise
        // independent partitions. Keep the output position beside each key.
        let mut keys = Vec::with_capacity(handles.len());
        let mut positions = Vec::with_capacity(handles.len());
        let partition_ids = self.record_physical_ids();
        for (index, handle) in handles.iter().enumerate() {
            let record_handle = handle.record_handle();
            match physical_ids.and_then(|ids| ids.get(index).copied()) {
                Some(id) => {
                    keys.push(Key::from_bytes(encode_row_key_with_handle(
                        id,
                        &record_handle,
                    )));
                    positions.push(index);
                }
                None => {
                    // Unrouted handles retain stored_record's ascending
                    // candidate order; never use the logical table prefix.
                    for id in &partition_ids {
                        keys.push(Key::from_bytes(encode_row_key_with_handle(
                            *id,
                            &record_handle,
                        )));
                        positions.push(index);
                    }
                }
            }
        }
        if keys.is_empty() {
            return Ok(PointReadValues::Batch {
                keys: rows,
                values: Default::default(),
            });
        }
        let found = store.batch_get(&keys).map_err(KvTableError::from)?;
        for (index, key) in positions.into_iter().zip(keys) {
            // The first matching candidate answers an unrouted handle.
            if rows[index].is_none() {
                if found.contains_key(&key) {
                    rows[index] = Some(key);
                }
            }
        }
        Ok(PointReadValues::Batch {
            keys: rows,
            values: found,
        })
    }

    /// Go `TableInfo.MaxForeignKeyID`: the counter an UNNAMED constraint is
    /// named after (`fk_1`, `fk_2`, ...). It only ever rises, so dropping
    /// `fk_1` and adding another unnamed constraint yields `fk_2` rather than
    /// reusing the freed name.
    pub fn max_foreign_key_id(&self) -> i64 {
        self.meta.read().max_foreign_key_id
    }

    /// Go `TableInfo.Charset`/`Collate`: the table's default character set
    /// and collation, which its unqualified string columns inherit.
    #[must_use]
    pub fn charset(&self) -> TableCharset {
        let meta = self.meta.read();
        TableCharset {
            charset: tidb_charset::Charset::from_name(&meta.charset)
                .unwrap_or(TableCharset::default().charset),
            collation: tidb_charset::Collation::from_name(&meta.collate)
                .unwrap_or(TableCharset::default().collation),
        }
    }

    pub fn row_id_allocator(&self) -> &AutoIdAllocator {
        self.row_id.as_ref().unwrap_or_else(|| self.auto_id())
    }

    /// Go `t.Allocators(ctx).Get(autoid.AutoIncrementType)`: a GLOBAL
    /// temporary table answers its session transaction's allocator
    /// (`MutateContext.AlternativeAllocators`), any other table its own.
    pub fn auto_id_allocator_in(
        &self,
        ctx: Option<&dyn tidb_tblctx::MutateContext>,
    ) -> std::borrow::Cow<'_, AutoIdAllocator> {
        match ctx.and_then(|ctx| ctx.alternative_allocators(&self.meta.read())) {
            Some(allocator) => std::borrow::Cow::Owned(allocator),
            None => std::borrow::Cow::Borrowed(&self.auto_id),
        }
    }

    /// Go `t.Allocators(ctx).Get(autoid.RowIDAllocType)`; see
    /// [`Self::auto_id_allocator_in`].
    pub fn row_id_allocator_in(
        &self,
        ctx: Option<&dyn tidb_tblctx::MutateContext>,
    ) -> std::borrow::Cow<'_, AutoIdAllocator> {
        match ctx.and_then(|ctx| ctx.alternative_allocators(&self.meta.read())) {
            Some(allocator) => std::borrow::Cow::Owned(allocator),
            None => std::borrow::Cow::Borrowed(self.row_id_allocator()),
        }
    }

    /// Installs Go's separate RowIDAllocType for a SepAutoInc table.
    pub fn set_row_id(&mut self, allocator: TableAutoId) {
        self.row_id = Some(allocator.0);
    }

    /// Go `TableInfo.AutoIDCache`: how many ids one reservation takes, zero
    /// when the table set none.
    #[must_use]
    pub fn auto_id_cache(&self) -> i64 {
        self.meta.read().auto_id_cache
    }

    /// Gives a LOCAL temporary table the allocator Go's
    /// `temptable.CreateLocalTemporaryTable` builds for it from its
    /// `TableInfo`: in-memory and session-owned, one id at a time.
    pub fn use_local_temporary_auto_id(&mut self) {
        self.auto_id =
            AutoIdAllocator::temporary(self.auto_id.unsigned, self.meta.read().auto_inc_id).into();
        self.row_id = None;
    }

    /// Counts the keys this copy's range scans and handle lookups process
    /// against the statement's budget, as Go's coprocessor reads add each
    /// response's `ScanDetail.ProcessedKeys`. Reader executors install it on
    /// their own copy; point gets, foreign-key checks and DDL reads stay
    /// outside it, as they stay outside Go's coprocessor.
    pub fn count_keys_read(
        &mut self,
        store: &dyn TableStorage,
        budget: &tidb_kv::keys_read::KeysReadBudget,
    ) {
        // A union scan's mem reader walks the membuffer, which no
        // coprocessor processes.
        if !store.reads_processed_keys() {
            return;
        }
        self.keys_read = Some(budget.clone());
    }

    /// Opens one scan range, counting the keys it moves past when this copy
    /// carries a statement budget.
    pub fn scan_iterator(
        &self,
        store: &mut dyn TableStorage,
        low: &Key,
        high: &Key,
        descending: bool,
    ) -> Result<Box<dyn StorageIterator>, tidb_kv::storage::StorageError> {
        let iterator = if descending {
            store.iter_reverse(Some(high), Some(low))?
        } else {
            store.iter(Some(low), Some(high))?
        };
        Ok(match &self.keys_read {
            Some(budget) => Box::new(KeysReadIterator {
                inner: iterator,
                budget: budget.clone(),
                charged: 0,
            }),
            None => iterator,
        })
    }

    /// Adds the rows a handle lookup found, the keys Go's table-side
    /// coprocessor scan processes.
    pub fn note_keys_read(&self, keys: u64) -> Result<(), tidb_kv::storage::StorageError> {
        match &self.keys_read {
            Some(budget) if keys > 0 => budget.add(keys),
            _ => Ok(()),
        }
    }

    /// Go `TableInfo.TempTableType`.
    #[must_use]
    pub fn temp_table_type(&self) -> tidb_model::TempTableType {
        self.meta.read().temp_table_type
    }

    /// Go `TableInfo.TableCacheStatusType`.
    #[must_use]
    pub fn cache_status(&self) -> tidb_model::TableCacheStatusType {
        self.meta.read().table_cache_status_type
    }

    /// Whether this table is temporary at all, in either scope -- Go's
    /// `tbl.Meta().TempTableType != model.TempTableNone`, which is the exact
    /// test every 8006 refusal makes.
    #[must_use]
    pub fn is_temporary(&self) -> bool {
        self.temp_table_type().0 != tidb_model::TempTableType::NONE.0
    }

    /// The table's `TTL` configuration, when it has one.
    #[must_use]
    pub fn ttl_info(&self) -> Option<tidb_model::TTLInfo> {
        self.meta
            .read()
            .ttl_info
            .as_ref()
            .map(|info| info.read().clone())
    }

    /// Go `TableInfo.ShardRowIDBits`.
    #[must_use]
    pub fn shard_row_id_bits(&self) -> u64 {
        self.meta.read().shard_row_id_bits
    }

    /// Go `TableInfo.PreSplitRegions`.
    #[must_use]
    pub fn pre_split_regions(&self) -> u64 {
        self.meta.read().pre_split_regions
    }

    /// Go `TableInfo.UpdateTS`.
    #[must_use]
    pub fn update_ts(&self) -> u64 {
        self.meta.read().update_ts
    }

    /// The table-level comment served by metadata statements.
    #[must_use]
    pub fn comment(&self) -> String {
        self.meta.read().comment.clone()
    }

    /// The table's `COMPRESSION` setting. Go records whatever string the
    /// option carries and `SHOW CREATE TABLE` prints it only when non-empty.
    #[must_use]
    pub fn compression(&self) -> String {
        self.meta.read().compression.clone()
    }

    /// Marks the columns whose encoding is the clustered row handle, which Go
    /// records as `TableInfo.IsCommonHandle`.
    pub fn set_common_handle_offsets(&mut self, offsets: Vec<usize>) {
        if offsets.is_empty() {
            if self.meta.read().is_common_handle {
                self.update_meta(|meta| meta.is_common_handle = false);
            }
            return;
        }
        self.record_fixture_primary_key(&offsets);
        // A table built from columns alone lists its clustered PRIMARY KEY in
        // `TableInfo.Indices` over these columns, as every Go clustered table
        // does.
        let columns = self.fixture_index_columns(&offsets, &[]);
        let primary = self
            .meta
            .read()
            .indices
            .iter_deref()
            .position(|index| index.read().primary);
        let matches = primary.is_some() && self.common_handle_offsets == offsets;
        if !matches {
            self.update_meta_cloned(|meta| match primary {
                Some(position) => {
                    meta.indices
                        .get(position)
                        .expect("the PRIMARY KEY")
                        .write()
                        .columns = columns.into();
                }
                None => meta.indices.push_go(tidb_model::IndexInfo {
                    name: tidb_ast::CiString::new("PRIMARY"),
                    columns: columns.into(),
                    state: tidb_model::SchemaState::PUBLIC,
                    unique: true,
                    primary: true,
                    ..tidb_model::IndexInfo::default()
                }),
            });
        }
        if !self.meta.read().is_common_handle {
            self.update_meta(|meta| meta.is_common_handle = true);
        }
    }

    /// Records Go `IndexColumn.Length` for each common-handle component.
    pub fn set_common_handle_prefix_lengths(&mut self, lengths: Vec<i64>) {
        assert_eq!(lengths.len(), self.common_handle_offsets.len());
        if self.common_handle_prefix_lengths == lengths {
            return;
        }
        self.update_meta_cloned(|meta| {
            if let Some(primary) = meta.indices.iter_deref().find(|index| index.read().primary) {
                for (column, length) in primary.read().columns.iter_deref().zip(&lengths) {
                    column.write().length = *length;
                }
            }
        });
    }

    /// Sets Go `TableInfo.CommonHandleVersion` of a table built from
    /// columns.
    pub fn set_common_handle_version(&mut self, version: u16) {
        self.update_meta(|meta| meta.common_handle_version = version);
    }

    /// Go `TableInfo.CommonHandleVersion`.
    #[must_use]
    pub fn common_handle_version(&self) -> u16 {
        self.meta.read().common_handle_version
    }

    /// Go `TableInfo.TableSplitPolicy`.
    #[must_use]
    pub fn table_split_policy(&self) -> Option<tidb_model::RegionSplitPolicy> {
        self.meta
            .read()
            .table_split_policy
            .as_ref()
            .map(|policy| policy.read().clone())
    }

    /// Go `IndexInfo.RegionSplitPolicy` of the index `index_id`.
    #[must_use]
    pub fn index_split_policy(&self, index_id: i64) -> Option<tidb_model::RegionSplitPolicy> {
        self.meta.read().indices.iter_deref().find_map(|index| {
            let index = index.read();
            (index.id == index_id)
                .then(|| {
                    index
                        .region_split_policy
                        .as_ref()
                        .map(|policy| policy.read().clone())
                })
                .flatten()
        })
    }

    /// Sets Go `TableInfo.ExchangePartitionInfo`: (the other table's ID, the
    /// exchanged partition's ID).
    pub fn set_exchange_partition_info(&mut self, info: Option<(i64, i64)>) {
        self.update_meta(|meta| {
            meta.exchange_partition_info = info.map(|(table_id, def_id)| {
                tidb_model::GoShared::new(tidb_model::table::ExchangePartitionInfo {
                    exchange_partition_table_id: table_id,
                    exchange_partition_def_id: def_id,
                    ..Default::default()
                })
            });
        });
    }

    /// Go `TableInfo.ExchangePartitionInfo`: (the other table's ID, the
    /// exchanged partition's ID).
    #[must_use]
    pub fn exchange_partition_info(&self) -> Option<(i64, i64)> {
        self.meta
            .read()
            .exchange_partition_info
            .as_ref()
            .map(|info| {
                let info = info.read();
                (
                    info.exchange_partition_table_id,
                    info.exchange_partition_def_id,
                )
            })
    }

    /// Sets the new table ID a PARTITION BY / REMOVE PARTITIONING gives the
    /// table, and the global indexes it created under that ID.
    pub fn set_new_table_global_indexes(&mut self, indexes: Option<(i64, Vec<i64>)>) {
        self.new_table_global_indexes = indexes;
    }

    /// Go `index.GenIndexKey`'s table ID for a global index: the table's,
    /// or the new one for an index a PARTITION BY / REMOVE PARTITIONING
    /// created.
    #[must_use]
    pub(crate) fn global_index_table_id(&self, index_id: i64) -> i64 {
        match &self.new_table_global_indexes {
            Some((new_table_id, indexes)) if indexes.contains(&index_id) => *new_table_id,
            _ => self.table_id,
        }
    }

    /// The physical table `row` routes into (Go `locatePartition`), the
    /// table itself when it is not partitioned.
    ///
    /// # Errors
    ///
    /// A row no partition accepts.
    pub fn locate_partition(
        &self,
        row: &[Datum],
        ctx: &dyn tidb_exprctx::Columns,
    ) -> Result<i64, KvTableError> {
        self.record_physical_id(row, ctx)
    }

    /// Go `TableInfo.Affinity`.
    #[must_use]
    pub fn affinity(&self) -> Option<tidb_model::TableAffinityInfo> {
        self.meta
            .read()
            .affinity
            .as_ref()
            .map(|affinity| affinity.read().clone())
    }

    /// Whether Go `TableInfo.Affinity` is non-nil.
    #[must_use]
    pub fn has_affinity(&self) -> bool {
        self.meta.read().affinity.is_some()
    }

    /// Go `TableInfo.EngineAttribute`.
    #[must_use]
    pub fn engine_attribute(&self) -> String {
        self.meta.read().engine_attribute.clone()
    }

    /// Go `TableInfo.StorageClassString`.
    #[must_use]
    pub fn storage_class_string(&self) -> String {
        self.meta.read().storage_class_string()
    }

    /// Go `TableInfo.TiFlashReplica`.
    #[must_use]
    pub fn tiflash_replica(&self) -> Option<tidb_model::TiFlashReplicaInfo> {
        self.meta
            .read()
            .tiflash_replica
            .as_ref()
            .map(|replica| replica.read().clone())
    }

    /// The clustered primary key's column offsets, empty when there is none.
    #[must_use]
    pub fn common_handle_offsets(&self) -> &[usize] {
        &self.common_handle_offsets
    }

    /// Prefix lengths for the clustered primary-key columns.
    #[must_use]
    pub fn common_handle_prefix_lengths(&self) -> &[i64] {
        &self.common_handle_prefix_lengths
    }

    /// Encodes one complete clustered composite primary-key tuple as its
    /// record handle.
    ///
    /// Index-join probes use this path because part of the tuple may come
    /// from constants and the remainder from an outer row; routing the tuple
    /// through the table's collation mode and `CommonHandle` padding keeps it
    /// byte-identical to the handle created by an INSERT.
    pub fn common_handle_of_values(
        &self,
        values: &[Datum],
        zone: &SessionTimeZone,
    ) -> Result<TableHandle, KvTableError> {
        if self.common_handle_offsets.len() != values.len() {
            return Err(KvTableError::Encode(
                "a common handle probe does not cover every key column".to_owned(),
            ));
        }
        self.common_handle_from_values(values, zone)
    }

    /// Go `TableInfo.PKIsHandle` for one column: whether this offset IS the
    /// integer primary key that serves as the row handle, and so is
    /// addressable without an index of its own.
    #[must_use]
    pub fn is_clustered_handle_column(&self, offset: usize) -> bool {
        self.pk_handle_offset == Some(offset)
    }

    /// The column offsets the handle carries, which the row value omits
    /// (Go `CanSkip`: a PK handle column and a full-length common-handle
    /// column are both skipped from the encoded row).
    fn handle_column_offsets(&self) -> Vec<usize> {
        match self.pk_handle_offset {
            Some(offset) => vec![offset],
            None => self.common_handle_offsets.clone(),
        }
    }

    /// Go `updateRecord`'s `handleChanged`: a column the handle is built
    /// from (`IsPKHandleColumn` / `IsCommonHandleColumn`) changed.
    #[must_use]
    pub fn handle_columns_changed(&self, old: &[Datum], new: &[Datum]) -> bool {
        self.handle_column_offsets()
            .into_iter()
            .any(|offset| old.get(offset) != new.get(offset))
    }

    /// Builds one enforced, writable CHECK constraint from persisted metadata.
    pub fn add_check_constraint(
        &mut self,
        name: impl Into<String>,
        expression: &tidb_ast::Expr,
        zone: &tidb_datatype::SessionTimeZone,
    ) -> Result<(), KvTableError> {
        self.add_check_constraint_with_like_default_escape(name, expression, zone, b'\\')
    }

    /// Statement-aware form of [`Self::add_check_constraint`].
    pub(crate) fn add_check_constraint_with_like_default_escape(
        &mut self,
        name: impl Into<String>,
        expression: &tidb_ast::Expr,
        zone: &tidb_datatype::SessionTimeZone,
        like_default_escape: u8,
    ) -> Result<(), KvTableError> {
        let name = name.into();
        let compiled =
            self.compile_check_constraint(&name, expression, zone, like_default_escape)?;
        std::sync::Arc::make_mut(&mut self.check_constraints).push(compiled);
        Ok(())
    }

    /// Replaces Go `TableInfo.Constraints` and rebuilds the ordinary writable
    /// constraint list from that metadata.
    pub fn set_check_constraint_infos(
        &mut self,
        infos: Vec<tidb_model::table::ConstraintInfo>,
        zone: &tidb_datatype::SessionTimeZone,
        like_default_escape: u8,
    ) -> Result<(), KvTableError> {
        let mut compiled = Vec::new();
        for info in &infos {
            if !info.enforced
                || info.state == tidb_model::SchemaState::DELETE_ONLY
                || info.state == tidb_model::SchemaState::DELETE_REORGANIZATION
            {
                continue;
            }
            let expression = tidb_model::generated_expr::parse_expression(&info.expr_string)
                .map_err(|error| KvTableError::CheckConstraint {
                    name: info.name.original().to_owned(),
                    detail: format!("{error:?}"),
                    eval: None,
                })?;
            compiled.push(self.compile_check_constraint(
                info.name.original(),
                &expression,
                zone,
                like_default_escape,
            )?);
        }
        // Go's `TableInfo.MaxConstraintID` is an allocator high-water mark,
        // not the largest ID still present.  In particular, dropping the
        // newest constraint must not make its ID reusable.
        let max_id = infos.iter().map(|info| info.id).max().unwrap_or(0);
        if max_id > self.meta.read().max_constraint_id {
            self.update_meta(|meta| meta.max_constraint_id = meta.max_constraint_id.max(max_id));
        }
        self.check_constraint_infos = std::sync::Arc::new(infos);
        self.check_constraints = std::sync::Arc::new(compiled);
        Ok(())
    }

    /// Go `TableInfo.Constraints`.
    #[must_use]
    pub fn constraints(&self) -> &[tidb_model::table::ConstraintInfo] {
        &self.check_constraint_infos
    }

    fn compile_check_constraint(
        &self,
        name: &str,
        expression: &tidb_ast::Expr,
        zone: &tidb_datatype::SessionTimeZone,
        like_default_escape: u8,
    ) -> Result<KvCheckConstraint, KvTableError> {
        let names = self
            .public_columns
            .iter()
            .map(|column| column.read().name.original().to_owned())
            .collect::<Vec<_>>();
        let types = self
            .public_columns
            .iter()
            .map(|column| column.read().field_type.clone())
            .collect::<Vec<_>>();
        let resolver = crate::generated_column::TableColumnResolver::with_like_default_escape(
            &names,
            &types,
            zone.clone(),
            like_default_escape,
        );
        let expr = tidb_expr::column_resolver::rewrite_expr_resolved(expression, &resolver)
            .map_err(|error| KvTableError::CheckConstraint {
                name: name.to_owned(),
                detail: format!("{error:?}"),
                eval: None,
            })?;
        if let Some(missing) = resolver.missing_name() {
            return Err(KvTableError::CheckConstraint {
                name: name.to_owned(),
                detail: format!("unknown column '{missing}'"),
                eval: None,
            });
        }
        Ok(KvCheckConstraint {
            name: name.to_owned(),
            expr,
            dependencies: resolver.dependency_names(),
            source: expression.clone(),
            build_zone: zone.clone(),
            build_like_default_escape: like_default_escape,
            zone_sensitive: resolver.zone_was_read(),
            like_default_escape_sensitive: resolver.like_default_escape_was_read(),
        })
    }

    /// Go `CheckRowConstraintWithDatum` over this table's writable constraints.
    pub fn check_row_constraint_with_datum(
        &self,
        row: &[Datum],
        ctx: &dyn tidb_exprctx::Columns,
    ) -> Result<(), KvTableError> {
        for constraint in self.check_constraints.iter() {
            let rebuilt;
            let expression = if (constraint.zone_sensitive
                && constraint.build_zone != ctx.time_zone())
                || (constraint.like_default_escape_sensitive
                    && constraint.build_like_default_escape != ctx.like_default_escape())
            {
                let names = self
                    .public_columns
                    .iter()
                    .map(|column| column.read().name.original().to_owned())
                    .collect::<Vec<_>>();
                let types = self
                    .public_columns
                    .iter()
                    .map(|column| column.read().field_type.clone())
                    .collect::<Vec<_>>();
                let resolver =
                    crate::generated_column::TableColumnResolver::with_like_default_escape(
                        &names,
                        &types,
                        ctx.time_zone(),
                        ctx.like_default_escape(),
                    );
                rebuilt = tidb_expr::column_resolver::rewrite_expr_resolved(
                    &constraint.source,
                    &resolver,
                )
                .map_err(|error| KvTableError::CheckConstraint {
                    name: constraint.name.clone(),
                    detail: format!("{error:?}"),
                    eval: None,
                })?;
                &rebuilt
            } else {
                &constraint.expr
            };
            let value = crate::generated_column::eval_over_dependencies(
                expression,
                &constraint.dependencies,
                &*self.public_columns,
                row,
                ctx,
            )
            .map_err(|error| KvTableError::CheckConstraint {
                name: constraint.name.clone(),
                detail: format!("{error:?}"),
                eval: Some(error),
            })?;
            match tidb_expr::truthy_of(&value).map_err(|error| KvTableError::CheckConstraint {
                name: constraint.name.clone(),
                detail: format!("{error:?}"),
                eval: Some(error),
            })? {
                Some(false) => {
                    return Err(KvTableError::Mysql(tidb_terror::MysqlError::from_terror(
                        &crate::table_errors::ERR_CHECK_CONSTRAINT_VIOLATED
                            .fast_gen_by_args(&[(constraint.name.clone()).into()]),
                    )));
                }
                Some(true) | None => {}
            }
        }
        Ok(())
    }

    /// Go `AllocHandleIDs`: `n` row ids (`_tidb_rowid`) as the batch
    /// `(base, max]` from the table's RowIDAllocType allocator (independent
    /// of the service-backed AUTO_INCREMENT authority for SepAutoInc), both
    /// ends composed with the shard covering the batch when the table
    /// declares `SHARD_ROW_ID_BITS`
    /// (`GetRowIDShardGenerator().GetCurrentShard(n)`).
    pub fn alloc_handle_ids(
        &self,
        ctx: Option<&dyn tidb_tblctx::MutateContext>,
        n: u64,
    ) -> Result<(i64, i64), KvTableError> {
        let (base, max) = self
            .row_id_allocator_in(ctx)
            .alloc_batch_in(
                &tidb_autoid::AutoIdCall::with_timeout(std::time::Duration::from_secs(30)),
                n,
                1,
                1,
            )
            .map_err(|error| match error {
                AutoIdError::Store(detail) => KvTableError::Encode(detail.0),
                _ => KvTableError::Mysql(tidb_terror::MysqlError::from_terror(
                    &tidb_autoid::autoid_errors::ERR_AUTOINC_READ_FAILED
                        .gen_with_stack_by_args(&[]),
                )),
            })?;
        let (base, max) = (base as i64, max as i64);
        let shard_bits = self.shard_row_id_bits();
        if shard_bits == 0 {
            return Ok((base, max));
        }
        let shard = ctx.map_or(0, |ctx| ctx.next_row_id_shard(n) as i64);
        Ok((
            compose_row_id_shard(shard_bits, shard, base),
            compose_row_id_shard(shard_bits, shard, max),
        ))
    }

    /// The handle a row's values produce.
    ///
    /// A table with no clustered handle gets Go's `_tidb_rowid`, and that
    /// counter is not a second one: `autoid.NewAllocatorsFromTblInfo` builds
    /// ONE `RowIDAllocType` allocator when `hasRowID || (hasAutoIncID &&
    /// !tblInfo.SepAutoInc())`, and unless `AUTO_ID_CACHE=1` splits them
    /// (`SepAutoInc`), the AUTO_INCREMENT column has no allocator of its own
    /// and draws from that same one. Captured through `gorun`: on `CREATE
    /// TABLE nc (id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY NONCLUSTERED,
    /// v INT)` three single-row inserts give ids 1, 3, 5 with `_tidb_rowid`
    /// 2, 4, 6, and ONE three-row insert gives ids 1, 2, 3 with `_tidb_rowid`
    /// 4, 5, 6 -- the statement allocates every column id while building its
    /// rows and every handle while writing them, which is the order this
    /// tier's INSERT already has.
    ///
    /// The shared counter is also the whole of the domain end here: a
    /// non-clustered row consumes TWO ids, so such a table runs out one row
    /// before a clustered one does, and the `1467` it reports is the
    /// allocator's own rule rather than a second bound.
    pub fn handle_of_row(
        &mut self,
        row: &[Datum],
        zone: &SessionTimeZone,
        reserve_auto_id: u64,
        ctx: Option<&dyn tidb_tblctx::MutateContext>,
    ) -> Result<TableHandle, KvTableError> {
        if !self.common_handle_offsets.is_empty() {
            let null = Datum::Null;
            let values = self
                .common_handle_offsets
                .iter()
                .map(|offset| row.get(*offset).unwrap_or(&null));
            return self.encode_common_handle(values, zone);
        }
        match self.pk_handle_offset {
            Some(offset) => match row.get(offset) {
                Some(Datum::Int(value)) => Ok(TableHandle::Int(*value)),
                Some(Datum::UInt(value)) => Ok(TableHandle::Int(*value as i64)),
                Some(Datum::Null) | None => Err(KvTableError::Encode(
                    "the primary key column has no value".to_owned(),
                )),
                Some(other) => Err(KvTableError::Encode(format!(
                    "a handle primary key needs an integer value, got {other:?}"
                ))),
            },
            None => {
                // Go `AddRecord`: "Reserve a batch of auto ID in the
                // statement context. The reserved ID could be used in the
                // future within this statement, by the following AddRecord()
                // operation. Make the IDs continuous benefit for the
                // performance of TiKV."
                let reserved = ctx.and_then(|ctx| ctx.get_reserved_row_id_alloc());
                if reserve_auto_id > 0 {
                    if let Some(reserved) = reserved {
                        let (base, max) = self.alloc_handle_ids(ctx, reserve_auto_id)?;
                        reserved
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .reset(base, max);
                    }
                }
                // Go `AllocHandle`: "First try to alloc if the statement has
                // reserved auto ID."
                if let Some(reserved) = reserved {
                    let consumed = reserved
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .consume();
                    if let Some(row_id) = consumed {
                        return Ok(TableHandle::Int(row_id));
                    }
                }
                let (_, row_id) = self.alloc_handle_ids(ctx, 1)?;
                Ok(TableHandle::Int(row_id))
            }
        }
    }

    /// Builds the clustered handle named by primary-key values in primary-key
    /// order.
    ///
    /// Go's `BatchPointGetPlan.PrunePartitionsAndValues` takes the values of a
    /// row-valued `IN` over a common primary key through
    /// `EncodeUniqueIndexValuesForKey` and `kv.NewCommonHandle`.  Keeping the
    /// encoding beside [`Self::handle_of_row`] ensures a planned read and a
    /// write produce byte-identical record keys, including the short-key
    /// padding required by `kv.NewCommonHandle`.
    pub fn common_handle_from_values(
        &self,
        values: &[Datum],
        zone: &SessionTimeZone,
    ) -> Result<TableHandle, KvTableError> {
        if values.len() != self.common_handle_offsets.len() {
            return Err(KvTableError::Encode(format!(
                "a common handle needs {} values, got {}",
                self.common_handle_offsets.len(),
                values.len()
            )));
        }
        self.encode_common_handle(values.iter(), zone)
    }

    fn encode_common_handle<'a>(
        &self,
        values: impl Clone + Iterator<Item = &'a Datum>,
        zone: &SessionTimeZone,
    ) -> Result<TableHandle, KvTableError> {
        for &offset in &self.common_handle_offsets {
            if self.public_columns.get(offset).is_none() {
                return Err(KvTableError::Encode(
                    "a common-handle column is outside the table schema".to_owned(),
                ));
            }
        }
        // Go `AddRecord` runs `tablecodec.TruncateIndexValues` over the
        // primary key before `codec.EncodeKey`: a prefix key column stores
        // only its leading part in the handle.
        let lengths = self
            .common_handle_prefix_lengths
            .iter()
            .copied()
            .take(self.common_handle_offsets.len());
        let encoder = tidb_codec::Encoder::new(self.use_new_collation);
        let mut encoded = Vec::new();
        let result = if lengths
            .clone()
            .any(|length| length != tidb_datatype::UNSPECIFIED_LENGTH)
        {
            let projected: SmallVec<[_; 4]> = values
                .enumerate()
                .map(|(position, value)| {
                    let length = self
                        .common_handle_prefix_lengths
                        .get(position)
                        .copied()
                        .unwrap_or(tidb_datatype::UNSPECIFIED_LENGTH);
                    if length == tidb_datatype::UNSPECIFIED_LENGTH {
                        return Cow::Borrowed(value);
                    }
                    let column = self.public_columns[self.common_handle_offsets[position]].read();
                    tidb_tablecodec::datum_with_prefix_len(value, length, &column.field_type)
                })
                .collect();
            encoder.append_key_refs_in_timezone(
                zone,
                &mut encoded,
                projected.iter().map(Cow::as_ref),
            )
        } else {
            encoder.append_key_refs_in_timezone(zone, &mut encoded, values)
        };
        result.map_err(|e| KvTableError::Encode(format!("{e:?}")))?;
        // Go `kv.NewCommonHandle` pads a short encoding out to nine bytes,
        // and so does the record-key codec this handle is about to be written
        // through. A DECIMAL primary key is the short case: `5` encodes to
        // four bytes.
        let padded = CommonHandle::normalize_encoding(Cow::Owned(encoded))
            .map_err(|e| KvTableError::Encode(format!("{e:?}")))?;
        Ok(TableHandle::Common(padded.into_owned()))
    }

    /// The row value bytes, omitting lossless handle columns, in the format
    /// `config` names, with the row checksum over `handle` when it asks for
    /// one (Go `EncodeRowBuffer.WriteMemBufferEncoded`).
    pub fn encode_row_value(
        &self,
        row: &[Datum],
        zone: &SessionTimeZone,
        config: tidb_tblctx::RowEncodingConfig,
        handle: &TableHandle,
    ) -> Result<Vec<u8>, KvTableError> {
        self.encode_row_value_omitting(row, &[], zone, config, handle)
    }

    /// [`Self::encode_row_value`] without the non-public columns `absent`
    /// names: Go `updateColumnWorker.getRowRecord` re-encodes only the
    /// columns its raw row has (`DecodeTheExistedColumnMap`), so a column the
    /// row never stored keeps reading its origin default.
    pub fn encode_row_value_omitting(
        &self,
        row: &[Datum],
        absent: &[i64],
        zone: &SessionTimeZone,
        config: tidb_tblctx::RowEncodingConfig,
        handle: &TableHandle,
    ) -> Result<Vec<u8>, KvTableError> {
        let null = Datum::Null;
        let mut ids = SmallVec::<[_; 8]>::with_capacity(self.public_columns.len());
        let mut values = SmallVec::<[_; 8]>::with_capacity(self.public_columns.len());
        for (offset, column) in self.public_columns.iter().enumerate() {
            if self.pk_handle_offset == Some(offset) || crate::generated_column::is_virtual(column)
            {
                continue;
            }
            // A common-handle sort key is not the original value when its
            // collation loses information. Go keeps exactly those handle
            // columns in the row bytes and rebuilds only lossless handles
            // from the record key.
            let handle_position = self
                .common_handle_offsets
                .iter()
                .position(|handle_offset| *handle_offset == offset);
            let full_common_handle = handle_position.is_some_and(|position| {
                self.common_handle_prefix_lengths.get(position).copied()
                    == Some(tidb_datatype::UNSPECIFIED_LENGTH)
            });
            let info = column.read();
            if full_common_handle
                && !info
                    .field_type
                    .need_restored_data_with_collation(self.use_new_collation)
            {
                continue;
            }
            let value = row.get(offset).unwrap_or(&null);
            if skips_null_without_default(&info, value) {
                continue;
            }
            ids.push(info.id);
            values.push(value);
        }
        // Go `AddRecord` / `updateRecord`: a write row past the public
        // columns carries the writable non-public ones too, each at its
        // offset.
        if row.len() > self.public_columns.len() {
            for (offset, column) in self.writable_columns() {
                let info = column.read();
                if info.state == tidb_model::SchemaState::PUBLIC || absent.contains(&info.id) {
                    continue;
                }
                let Some(value) = row.get(offset) else {
                    continue;
                };
                if !skips_null_without_default(&info, value) {
                    ids.push(info.id);
                    values.push(value);
                }
            }
        }
        // Go `rowcodec.RawChecksum{Handle: handle}`.
        let checksum = config.is_row_level_checksum_enabled.then(|| {
            tidb_rowcodec::RowChecksumPolicy::RawHandle(match handle {
                TableHandle::Int(value) => tidb_rowcodec::Handle::Int(*value),
                TableHandle::Common(bytes) => tidb_rowcodec::Handle::Common(vec![bytes.clone()]),
            })
        });
        encode_table_row_with_values(
            Some(zone),
            &values,
            &ids,
            config.row_format_v2,
            checksum.as_ref(),
        )
        .map_err(|e| KvTableError::Encode(format!("{e:?}")))
    }

    /// Restores the handle columns into a decoded row, which Go does by
    /// reading `h.IntValue()` or `h.EncodedCol(i)` rather than the value.
    fn fill_handle_columns(
        &self,
        row: &mut [Datum],
        handle: &TableHandle,
        zone: &SessionTimeZone,
    ) -> Result<(), KvTableError> {
        fill_handle_columns(
            &self.public_columns,
            self.pk_handle_offset,
            &self.common_handle_offsets,
            &self.common_handle_prefix_lengths,
            row,
            handle,
            zone,
            self.use_new_collation,
        )
    }

    /// Go `temptable.TruncateLocalTemporaryTable` / `newTemporaryTableFrom
    /// TableInfo`: the replacement is the `TableInfo` cloned under a new
    /// global id (`StatePublic`), with `NewAllocatorFromTempTblInfo`'s
    /// in-memory allocator; its rows start empty.
    pub fn truncate_local_temporary_table(&mut self, table_id: i64) {
        debug_assert_eq!(self.temp_table_type(), tidb_model::TempTableType::LOCAL);
        self.update_meta_cloned(|meta| {
            meta.id = table_id;
            meta.state = tidb_model::SchemaState::PUBLIC;
        });
        self.table_id = table_id;
        self.use_local_temporary_auto_id();
        self.auto_random_id = AutoIdAllocator::new().into();
    }

    /// Sets the table's name, used to qualify a duplicate-key error.
    pub fn set_name(&mut self, name: &str) {
        let name = {
            let meta = self.meta.read();
            if meta.name.original() == name
                && name.is_ascii()
                && name
                    .bytes()
                    .map(|byte| byte.to_ascii_lowercase())
                    .eq(meta.name.lowercase().bytes())
            {
                return;
            }
            let name = tidb_ast::CiString::new(name);
            if meta.name.original() == name.original() && meta.name == name {
                return;
            }
            name
        };
        self.update_meta(|meta| meta.name = name);
    }

    /// Go `table.Table.Meta()`: the pointer every reader shares.
    #[must_use]
    pub fn meta(&self) -> tidb_model::GoShared<tidb_model::TableInfo> {
        self.meta.clone()
    }

    /// Borrows the table metadata without retaining a separate shared handle.
    pub fn read_meta(&self) -> std::sync::RwLockReadGuard<'_, tidb_model::TableInfo> {
        self.meta.read()
    }

    /// [`Self::update_meta`] over Go `TableInfo.Clone`, for a change that
    /// writes through the column or index pointers.
    /// Changes the table's `TableInfo` in place, for a test that needs
    /// metadata only a DDL this port lacks would write.
    #[cfg(any(test, feature = "test-util"))]
    pub fn update_meta_for_test(&mut self, change: impl FnOnce(&mut tidb_model::TableInfo)) {
        self.update_meta_cloned(change);
    }

    fn update_meta_cloned(&mut self, change: impl FnOnce(&mut tidb_model::TableInfo)) {
        let mut meta = self.meta.read().clone_like_go();
        change(&mut meta);
        self.meta = tidb_model::GoShared::new(meta);
        self.refresh_from_meta();
    }

    /// Changes this table's `TableInfo` copy-on-write: a cloned table (an
    /// older catalog image) keeps the pointer it had.
    pub(crate) fn update_meta(&mut self, change: impl FnOnce(&mut tidb_model::TableInfo)) {
        let mut meta = self.meta.read().clone();
        change(&mut meta);
        self.meta = tidb_model::GoShared::new(meta);
        self.refresh_from_meta();
    }

    /// The table's name as created (Go `TableInfo.Name.O`), empty when the
    /// table was built without one.
    #[must_use]
    pub fn name(&self) -> String {
        self.meta.read().name.original().to_owned()
    }

    /// Go's key name in a duplicate-entry error: `table.index`.
    pub fn qualified_key(&self, index_name: &str) -> String {
        let meta = self.meta.read();
        match meta.name.original() {
            "" => index_name.to_owned(),
            name => format!("{name}.{index_name}"),
        }
    }

    /// Removes the index's physical key ranges without evaluating rows. Go's
    /// delete-range worker has the same key ownership; this existing direct
    /// DDL path stages deletion in its transaction, pending durable GC jobs.
    pub fn drop_index(
        &mut self,
        store: &mut dyn TableStorage,
        name: &str,
    ) -> Result<bool, KvTableError> {
        let Some(position) = self
            .indexes
            .iter()
            .position(|index| index.read().name.original().go_lower_eq(name))
        else {
            return Ok(false);
        };
        let index = &self.indexes[position];
        let index_id = index.read().id;
        // DDL owns all physical partitions, even on a read-restricted view.
        let physical_ids = if index.read().global {
            vec![self.table_id]
        } else {
            self.partition_physical_ids()
        };
        let stage = store.staging();
        let result = (|| -> Result<(), KvTableError> {
            for physical_id in physical_ids {
                let (low, high) = crate::tables::index_key_bounds(physical_id, index_id);
                let mut iterator =
                    store.iter(Some(&Key::from_bytes(low)), Some(&Key::from_bytes(high)))?;
                while iterator.valid() {
                    let key = iterator.key().clone();
                    iterator.next()?;
                    store.delete(key)?;
                }
                iterator.close();
            }
            Ok(())
        })();
        if let Err(error) = result {
            store.cleanup(stage);
            return Err(error);
        }
        store.release(stage);
        self.indexes_mut().remove(position);
        self.remove_partial_index_condition(index_id);
        let position = self
            .meta
            .read()
            .indices
            .iter_deref()
            .position(|index| index.read().id == index_id);
        if let Some(position) = position {
            self.update_meta(|meta| meta.indices.delete_go(position, position + 1));
        }
        Ok(true)
    }

    /// The next index ID, Go `TableInfo.MaxIndexID + 1`: IDs retired by
    /// earlier schema changes included.
    #[must_use]
    pub fn next_index_id(&self) -> i64 {
        self.meta.read().max_index_id + 1
    }

    /// Go `VisibleCols()`: the columns a user can name or see (Go `Cols()`
    /// without the `Hidden` ones), with their offsets in [`Self::columns`].
    #[must_use]
    pub fn visible_columns(&self) -> Vec<(usize, &crate::column::Column)> {
        self.visible_offsets
            .iter()
            .map(|offset| (*offset, &self.public_columns[*offset]))
            .collect()
    }

    /// The offsets of [`Self::visible_columns`].
    #[must_use]
    pub fn visible_offsets(&self) -> &[usize] {
        &self.visible_offsets
    }

    /// The visible columns' values of a stored `row`, in order: the row a
    /// statement's visible schema describes.
    #[must_use]
    pub fn visible_row(&self, row: &[Datum]) -> Vec<Datum> {
        row.iter()
            .enumerate()
            .filter(|(offset, _)| !self.is_hidden(*offset))
            .map(|(_, value)| value.clone())
            .collect()
    }

    /// The stored row whose visible columns hold `visible`, in order, and
    /// whose hidden columns are NULL until their generation fills them.
    #[must_use]
    pub fn stored_row(&self, visible: Vec<Datum>) -> Vec<Datum> {
        let mut row = vec![Datum::Null; self.public_columns.len().max(visible.len())];
        let mut offsets = (0..row.len()).filter(|offset| !self.is_hidden(*offset));
        for value in visible {
            let offset = offsets
                .next()
                .expect("a stored row has room for every visible value");
            row[offset] = value;
        }
        row
    }

    /// Columns carried by Go's logical `DataSource`, including hidden
    /// expression-index columns. Index-join key metadata addresses index
    /// offsets in this complete physical row layout.
    #[must_use]
    pub fn logical_columns(&self) -> &[crate::column::Column] {
        &self.public_columns
    }

    /// How many columns a user can name or see.
    #[must_use]
    pub fn visible_column_count(&self) -> usize {
        self.visible_offsets.len()
    }

    /// Columns Go's logical `DataSource` allocates before appending its
    /// synthetic handle and commit-ts columns. Unlike user-facing wildcard
    /// expansion, this includes hidden expression-index columns.
    #[must_use]
    pub fn logical_data_source_column_count(&self) -> usize {
        self.public_columns.len()
    }

    /// Go `ColumnInfo.Hidden` of the column at `offset`.
    #[must_use]
    pub fn is_hidden(&self, offset: usize) -> bool {
        self.hidden_offsets.contains(&offset)
    }

    /// Points every column and index at the `ColumnInfo` / `IndexInfo` the
    /// `TableInfo` now holds (a copy-on-write change of the `TableInfo` makes
    /// new ones), and re-reads [`Self::hidden_offsets`] off the columns.
    fn refresh_from_meta(&mut self) {
        let meta = self.meta.clone();
        let meta = meta.read();
        // Loaded columns already share the stored pointers in the same order.
        // Look up columns by ID only when the metadata may have changed.
        let columns_match = meta.columns.len() == self.columns.len()
            && meta
                .columns
                .iter_handles()
                .zip(self.columns.iter())
                .all(|(info, column)| info.is_some_and(|info| info.ptr_eq(&column.info)));
        let stale = !columns_match
            && self.columns.iter().any(|column| {
                meta.find_column_by_id(column.read().id)
                    .is_some_and(|info| !info.ptr_eq(&column.info))
            });
        if stale {
            for column in std::sync::Arc::make_mut(&mut self.columns) {
                let id = column.read().id;
                if let Some(info) = meta.find_column_by_id(id) {
                    column.info = info;
                }
            }
        }
        self.reset_columns_cache();
        // Go `table.Index` wraps the `IndexInfo` the `TableInfo` holds.
        let stale_index = |index: &Index| {
            meta.find_index_by_id(index.read().id)
                .is_some_and(|info| !info.ptr_eq(&index.info))
        };
        if self.indexes.iter().any(stale_index) {
            for index in self.indexes_mut() {
                let id = index.read().id;
                if let Some(info) = meta.find_index_by_id(id) {
                    index.info = info;
                }
            }
        }
        if self
            .nonpublic_indexes
            .iter()
            .any(|nonpublic| stale_index(&nonpublic.index))
        {
            for nonpublic in std::sync::Arc::make_mut(&mut self.nonpublic_indexes) {
                let id = nonpublic.index.read().id;
                if let Some(info) = meta.find_index_by_id(id) {
                    nonpublic.index.info = info;
                }
            }
        }
        // Go reads the handle off the `TableInfo`: `PKIsHandle` names the
        // `PriKeyFlag` column, `IsCommonHandle` the PRIMARY KEY's parts.
        let position_of_id = |id: i64| {
            self.public_columns
                .iter()
                .position(|column| column.read().id == id)
        };
        self.pk_handle_offset = meta
            .pk_is_handle
            .then(|| meta.get_pk_col_info())
            .flatten()
            .and_then(|info| position_of_id(info.read().id));
        let primary = meta
            .is_common_handle
            .then(|| meta.indices.iter_deref().find(|index| index.read().primary))
            .flatten();
        let (offsets, lengths) = primary
            .map(|primary| {
                primary
                    .read()
                    .columns
                    .iter_deref()
                    .filter_map(|part| {
                        let part = part.read();
                        let offset = self
                            .public_columns
                            .iter()
                            .position(|column| column.read().name == part.name)?;
                        Some((offset, part.length))
                    })
                    .unzip()
            })
            .unwrap_or_default();
        self.common_handle_offsets = offsets;
        self.common_handle_prefix_lengths = lengths;
    }

    /// Appends a hidden column -- the one an expression index key part is
    /// rewritten into, which Go `AddIndex` appends to `TableInfo.Columns` --
    /// and returns its offset.
    pub fn add_hidden_column(&mut self, column: crate::column::Column) -> usize {
        // Public, so before any column a DDL holds non-public.
        let offset = self.public_columns.len();
        let before = self.columns.get(offset).map(|column| column.read().id);
        self.record_fixture_column(&column, before, true);
        self.columns_mut().insert(offset, column);
        self.refresh_from_meta();
        offset
    }

    /// Adds a column at `position`, which is Go's ALTER TABLE ADD COLUMN.
    ///
    /// The column takes a fresh id, so rows written earlier simply do not
    /// carry it and read back its origin default. Index and handle offsets
    /// shift with the insertion, since they address columns by position.
    ///
    /// `position` is the column's place in `TableInfo.Columns` (Go
    /// `LocateOffsetToMove`); one past the end appends it, after any hidden
    /// expression-index column, as Go's `ADD COLUMN` without a position does.
    pub fn add_column(&mut self, position: usize, column: crate::column::Column) {
        let position = position.min(self.public_columns.len());
        let before = self.columns.get(position).map(|column| column.read().id);
        self.record_fixture_column(&column, before, false);
        self.columns_mut().insert(position, column);
        self.refresh_from_meta();
        let shift = |offset: &mut usize| {
            if *offset >= position {
                *offset += 1;
            }
        };
        if let Some(offset) = self.auto_increment_offset.as_mut() {
            shift(offset);
        }
        if let Some(spec) = self.auto_random.as_mut() {
            shift(&mut spec.offset);
        }
        for index in self.indexes_mut() {
            for offset in &mut index.column_offsets {
                shift(offset);
            }
        }
    }

    /// The next free column id, which Go allocates from `TableInfo.MaxColumnID`
    /// so a dropped id is never reused.
    #[must_use]
    pub fn next_column_id(&self) -> i64 {
        self.meta.read().max_column_id + 1
    }

    /// Removes the column at `offset`, shifting the offsets above it.
    ///
    /// The rows keep the dropped column's bytes, which are simply never read
    /// again because nothing lists that id -- Go likewise leaves the old row
    /// values in place until the table is rewritten.
    pub fn drop_column(&mut self, offset: usize) {
        let id = self.public_columns[offset].read().id;
        let position = self
            .meta
            .read()
            .columns
            .iter_deref()
            .position(|info| info.read().id == id);
        if let Some(position) = position {
            // Go `onDropColumn`: the column moves to the end, then leaves.
            self.update_meta_cloned(|meta| {
                let last = meta.columns.len() - 1;
                meta.move_column_info(position as isize, last as isize);
                meta.columns.delete_go(last, last + 1);
            });
        }
        self.columns_mut().remove(offset);
        self.refresh_from_meta();
        let shift = |value: &mut usize| {
            if *value > offset {
                *value -= 1;
            }
        };
        if let Some(value) = self.auto_increment_offset.as_mut() {
            shift(value);
        }
        if let Some(spec) = self.auto_random.as_mut() {
            shift(&mut spec.offset);
        }
        for index in self.indexes_mut() {
            for value in &mut index.column_offsets {
                shift(value);
            }
        }
    }

    /// The handles of the rows a candidate row would collide with: the
    /// clustered key first, then every unique index it duplicates.
    ///
    /// Go's `REPLACE` and `ON DUPLICATE KEY UPDATE` both start here
    /// (`addRecord` reports the conflicting handle rather than only the
    /// error), which is why a single REPLACE can delete more than one row --
    /// captured: replacing a row that duplicates one row's primary key and
    /// another row's unique key deletes BOTH.
    ///
    /// An UPDATE reports a conflict as Go's table layer does (`addIndices`,
    /// `getDuplicateError`): the key's values, a prefix column cut to its
    /// prefix.
    pub fn row_conflicts(
        &mut self,
        store: &mut dyn TableStorage,
        row: &[Datum],
        ctx: &dyn tidb_exprctx::Columns,
    ) -> Result<Vec<RowConflict>, KvTableError> {
        self.row_conflicts_reported_as(store, row, None, ctx, DuplicateText::TableLayer)
    }

    /// An INSERT's conflicts, reported as Go's batch checker does
    /// (`getKeysNeedCheckOneRow`); its candidate handle key also includes an
    /// explicitly supplied heap ID.
    pub fn row_conflicts_with_row_id(
        &mut self,
        store: &mut dyn TableStorage,
        row: &[Datum],
        row_id: Option<i64>,
        ctx: &dyn tidb_exprctx::Columns,
    ) -> Result<Vec<RowConflict>, KvTableError> {
        self.row_conflicts_reported_as(store, row, row_id, ctx, DuplicateText::BatchChecker)
    }

    fn row_conflicts_reported_as(
        &mut self,
        store: &mut dyn TableStorage,
        row: &[Datum],
        row_id: Option<i64>,
        ctx: &dyn tidb_exprctx::Columns,
        text: DuplicateText,
    ) -> Result<Vec<RowConflict>, KvTableError> {
        let zone = ctx.time_zone();
        let physical_id = self.record_physical_id(row, ctx)?;
        let mut found: Vec<RowConflict> = Vec::new();
        let clustered = self.pk_handle_offset.is_some() || !self.common_handle_offsets.is_empty();
        let candidate_handle = if clustered {
            Some(self.handle_of_row(row, &zone, 0, None)?)
        } else {
            row_id.map(TableHandle::Int)
        };
        if let Some(handle) = candidate_handle {
            if read_stored_record_one(&mut *store, physical_id, &handle)?.is_some() {
                // Go `getKeysNeedCheckOneRow`: a common handle reports its
                // columns' row values through `dataToStrings`, an integer
                // handle its value.
                let value = match (text, self.pk_handle_offset) {
                    (DuplicateText::TableLayer, _) if clustered => clustered_key_text(self, row),
                    (DuplicateText::BatchChecker, Some(offset)) => {
                        datum_text(row.get(offset).unwrap_or(&Datum::Null))
                    }
                    (DuplicateText::BatchChecker, None) if clustered => batch_check_key_text(
                        self.common_handle_offsets
                            .iter()
                            .map(|offset| row.get(*offset).unwrap_or(&Datum::Null)),
                    ),
                    _ => row_id.expect("explicit heap handle").to_string(),
                };
                found.push(RowConflict {
                    key: encode_row_key_with_handle(physical_id, &handle.record_handle()),
                    handle,
                    error: KvTableError::Mysql(tidb_terror::MysqlError::from_terror(
                        &tidb_kv::kv_errors::ERR_KEY_EXISTS.fast_gen_by_args(&[
                            value.into(),
                            (self.qualified_key("PRIMARY")).into(),
                        ]),
                    )),
                    on_record_key: true,
                });
            }
        }
        // Go walks `t.Indices()` keeping the writable ones: an index a DDL is
        // still adding counts too.
        for (index, nonpublic) in self.writable_unique_check_indexes() {
            if !index.read().unique
                || index.clustered_primary
                || !self.index_condition_holds(&index, row, &zone)?
            {
                continue;
            }
            // A distinct entry's key does not carry the handle, so the
            // candidate handle below is only a placeholder for the key build.
            // A multi-valued index checks every element key (Go
            // `getKeysNeedCheckOneRow` iterates `GenIndexKVIter`).
            for (key, distinct) in
                self.index_keys_for_row(&index, row, &TableHandle::Int(0), physical_id, &zone)?
            {
                if !distinct {
                    continue;
                }
                let key = match &nonpublic {
                    Some(nonpublic) => nonpublic.check_key(key)?,
                    None => key,
                };
                let Some(handle) = self.fetch_duplicated_handle(store, &key)? else {
                    continue;
                };
                if !found.iter().any(|conflict| conflict.handle == handle) {
                    found.push(RowConflict {
                        handle,
                        error: KvTableError::Mysql(tidb_terror::MysqlError::from_terror(
                            &tidb_kv::kv_errors::ERR_KEY_EXISTS.fast_gen_by_args(&[
                                // Both renderings read the key's values: Go's
                                // batch checker formats `FetchValues` after
                                // `GenIndexKVIter`'s `Next` cut them in place.
                                match text {
                                    DuplicateText::BatchChecker => batch_check_key_text(
                                        self.projected_index_values(&index, row),
                                    ),
                                    DuplicateText::TableLayer => {
                                        self.index_duplicate_value_text(&index, row)
                                    }
                                }
                                .into(),
                                self.qualified_key(index.read().name.original()).into(),
                            ]),
                        )),
                        on_record_key: false,
                        key,
                    });
                }
            }
        }
        Ok(found)
    }

    /// Go `getKeysNeedCheckOneRow`'s keys for one INSERT row: the record key
    /// of its handle (a clustered handle, or an explicitly supplied heap ID)
    /// and the key of every distinct unique-index entry it would file.
    fn insert_check_keys(
        &mut self,
        row: &[Datum],
        row_id: Option<i64>,
        ctx: &dyn tidb_exprctx::Columns,
    ) -> Result<(Option<Key>, Vec<Key>), KvTableError> {
        let zone = ctx.time_zone();
        let physical_id = self.record_physical_id(row, ctx)?;
        let clustered = self.pk_handle_offset.is_some() || !self.common_handle_offsets.is_empty();
        let handle = if clustered {
            Some(self.handle_of_row(row, &zone, 0, None)?)
        } else {
            row_id.map(TableHandle::Int)
        };
        let handle_key = handle.map(|handle| {
            Key::from_bytes(encode_row_key_with_handle(
                physical_id,
                &handle.record_handle(),
            ))
        });
        let mut unique_keys = Vec::new();
        for (index, nonpublic) in self.writable_unique_check_indexes() {
            if !index.read().unique
                || index.clustered_primary
                || !self.index_condition_holds(&index, row, &zone)?
            {
                continue;
            }
            for (key, distinct) in
                self.index_keys_for_row(&index, row, &TableHandle::Int(0), physical_id, &zone)?
            {
                if distinct {
                    unique_keys.push(Key::from_bytes(match &nonpublic {
                        Some(nonpublic) => nonpublic.check_key(key)?,
                        None => key,
                    }));
                }
            }
        }
        Ok((handle_key, unique_keys))
    }

    /// Go `prefetchUniqueIndices`: one `BatchGet` of every row's handle and
    /// unique keys, filling the snapshot cache the rows' own duplicate
    /// checks then read. Returns the entries found.
    pub fn prefetch_unique_indices(
        &mut self,
        store: &mut dyn TableStorage,
        rows: &[(&[Datum], Option<i64>)],
        ctx: &dyn tidb_exprctx::Columns,
    ) -> Result<std::collections::HashMap<Key, Vec<u8>>, KvTableError> {
        let _region = tidb_tracing::start_thread_region_ex("prefetchUniqueIndices");
        let mut keys = Vec::new();
        for (row, row_id) in rows {
            // A row whose keys cannot be built (Go `getKeysNeedCheckOneRow`
            // marks an unroutable row `ignored`) is left to its own check,
            // which reports it; the prefetch only fills the cache.
            let Ok((handle_key, unique_keys)) = self.insert_check_keys(row, *row_id, ctx) else {
                continue;
            };
            keys.extend(handle_key);
            keys.extend(unique_keys);
        }
        // Go `tikvTxn.BatchGet`, the driver transaction's read.
        let _batch_get = tidb_tracing::start_thread_region_ex("tikvTxn.BatchGet");
        store.batch_get(&keys).map_err(KvTableError::from)
    }

    /// Go `prefetchConflictedOldRows`: one `BatchGet` of the rows the found
    /// unique keys point at, which an ON DUPLICATE KEY UPDATE or a REPLACE
    /// reads next.
    pub fn prefetch_conflicted_old_rows(
        &mut self,
        store: &mut dyn TableStorage,
        rows: &[(&[Datum], Option<i64>)],
        values: &std::collections::HashMap<Key, Vec<u8>>,
        ctx: &dyn tidb_exprctx::Columns,
    ) -> Result<(), KvTableError> {
        let _region = tidb_tracing::start_thread_region_ex("prefetchConflictedOldRows");
        let mut keys = Vec::new();
        for (row, row_id) in rows {
            let Ok(physical_id) = self.record_physical_id(row, ctx) else {
                continue;
            };
            let Ok((_, unique_keys)) = self.insert_check_keys(row, *row_id, ctx) else {
                continue;
            };
            for key in unique_keys {
                let Some(value) = values.get(&key) else {
                    continue;
                };
                // If it is a temp index, the value cannot be decoded by
                // DecodeHandleInIndexValue. Since this function is an
                // optimization, we can skip prefetching the rows referenced by
                // temp indexes.
                if tidb_tablecodec::table_key::is_temp_index_key(key.as_ref()) {
                    continue;
                }
                let handle = tidb_tablecodec::decode_handle_in_index_value(value)
                    .map_err(|e| KvTableError::Decode(format!("{e:?}")))?
                    .ok_or_else(|| {
                        KvTableError::Decode("index value contains no handle".to_owned())
                    })?;
                let handle = index_entries::convert_handle(&handle);
                keys.push(Key::from_bytes(encode_row_key_with_handle(
                    physical_id,
                    &handle.record_handle(),
                )));
            }
        }
        let _batch_get = tidb_tracing::start_thread_region_ex("tikvTxn.BatchGet");
        store.batch_get(&keys).map_err(KvTableError::from)?;
        Ok(())
    }

    /// Checks a batch of ordinary clustered INSERT record keys with one
    /// storage request. `None` means the table shape cannot use this fast
    /// path: a secondary unique index, a partitioned table, or a heap table
    /// still needs the row-by-row conflict machinery because it has more keys
    /// (or a handle allocated as a side effect) to resolve.
    ///
    /// The caller uses the `true` result only for a normal INSERT whose rows
    /// all have distinct, currently absent clustered keys. In that case the
    /// per-row `addRecord` existence probe would repeat this same check. A
    /// staged key from an earlier statement is included by `batch_get`, so an
    /// explicit transaction falls back rather than hiding a duplicate.
    pub fn all_clustered_insert_keys_absent(
        &mut self,
        store: &mut dyn TableStorage,
        rows: &[Vec<Datum>],
        ctx: &dyn tidb_exprctx::Columns,
    ) -> Result<Option<bool>, KvTableError> {
        if rows.is_empty()
            || (self.pk_handle_offset.is_none() && self.common_handle_offsets.is_empty())
            || self.partition.is_some()
            || self.indexes.iter().any(|index| !index.clustered_primary)
            || !self.nonpublic_indexes.is_empty()
            || self.record_physical_ids().len() != 1
        {
            return Ok(None);
        }
        let zone = ctx.time_zone();
        let physical_id = self.record_physical_ids()[0];
        let mut seen = HashSet::with_capacity(rows.len());
        let mut keys = Vec::with_capacity(rows.len());
        for row in rows {
            let handle = self.handle_of_row(row, &zone, 0, None)?;
            let key = Key::from_bytes(encode_row_key_with_handle(
                physical_id,
                &handle.record_handle(),
            ));
            if !seen.insert(key.as_bytes().to_vec()) {
                // Two rows in one VALUES list would otherwise overwrite one
                // another if the per-row probe were skipped.
                return Ok(Some(false));
            }
            keys.push(key);
        }
        let found = store.batch_get(&keys).map_err(KvTableError::from)?;
        Ok(Some(found.is_empty()))
    }

    /// Adds an index, whose entries every later write maintains. A
    /// `clustered_primary` index is recorded for the planner but skipped by
    /// every entry write: its key IS the record handle.
    pub fn add_index(&mut self, index: Index, clustered_primary: bool) {
        let mut index = index;
        if clustered_primary {
            index.clustered_primary = true;
        }
        self.record_mv_key_part_source(&index);
        self.record_fixture_index(&index);
        self.indexes_mut().push(index);
    }

    /// A table built from columns alone (a test fixture) records each column
    /// it gains in its `TableInfo`, as a Go fixture's `TableInfo` lists it. A
    /// table `TableFromMeta` loaded already holds every column there.
    ///
    /// Go `ADD COLUMN` appends the column and moves it before `before`
    /// (`MoveColumnInfo`); `None` leaves it last.
    fn record_fixture_column(
        &mut self,
        column: &crate::column::Column,
        before: Option<i64>,
        hidden: bool,
    ) {
        let id = column.read().id;
        let meta = self.meta.read();
        if meta.cols().iter_deref().any(|info| info.read().id == id) {
            return;
        }
        let from = meta.columns.len();
        let to = before.and_then(|id| {
            meta.columns
                .iter_deref()
                .position(|info| info.read().id == id)
        });
        drop(meta);
        {
            let mut info = column.info.write();
            info.offset = from as i64;
            info.state = tidb_model::SchemaState::PUBLIC;
            info.hidden = hidden;
            sync_fixture_generation(&mut info, column.generated.as_ref());
        }
        let shared = column.info.clone();
        self.update_meta_cloned(|meta| {
            meta.columns.push_handle_go(Some(shared));
            if let Some(to) = to {
                meta.move_column_info(from as isize, to as isize);
            }
        });
    }

    /// [`Self::record_fixture_column`] for an index. A fixture's PRIMARY KEY
    /// replaces the one [`Self::set_common_handle_offsets`] recorded for it.
    fn record_fixture_index(&mut self, index: &Index) {
        let meta = self.meta.read();
        if meta
            .indices
            .iter_deref()
            .any(|info| info.read().id == index.read().id)
        {
            return;
        }
        let recorded_primary = index
            .read()
            .primary
            .then(|| {
                meta.indices
                    .iter_deref()
                    .position(|info| info.read().primary && info.read().id == 0)
            })
            .flatten();
        drop(meta);
        // Go's DDL names and places each key part, publishes the index and
        // records MVIndex; the table's `TableInfo` then lists this very
        // `IndexInfo`.
        let columns = self.fixture_index_columns(&index.column_offsets, &index.prefix_lengths());
        let mv_index = self.mv_key_part_source(index.read().id).is_some();
        {
            let mut info = index.info.write();
            info.columns = columns.into();
            info.state = tidb_model::SchemaState::PUBLIC;
            info.mv_index |= mv_index;
        }
        let shared = index.info.clone();
        self.update_meta(|meta| {
            if let Some(position) = recorded_primary {
                meta.indices.delete_go(position, position + 1);
            }
            meta.indices.push_handle_go(Some(shared));
        });
    }

    /// Go `IndexInfo.Columns` over the columns at `offsets`, each named and
    /// placed as `TableInfo.Columns` lists it.
    fn fixture_index_columns(
        &self,
        offsets: &[usize],
        prefix_lengths: &[i64],
    ) -> Vec<tidb_model::IndexColumn> {
        let meta = self.meta.read();
        offsets
            .iter()
            .enumerate()
            .map(|(position, offset)| {
                // A fixture may declare an index over columns it never added.
                let info = self.public_columns.get(*offset).and_then(|column| {
                    meta.columns
                        .iter_deref()
                        .find(|info| info.read().id == column.read().id)
                });
                tidb_model::IndexColumn {
                    name: info
                        .as_ref()
                        .map(|info| info.read().name.clone())
                        .unwrap_or_default(),
                    offset: info
                        .as_ref()
                        .map_or(*offset as i64, |info| info.read().offset),
                    length: prefix_lengths
                        .get(position)
                        .copied()
                        .unwrap_or(tidb_datatype::UNSPECIFIED_LENGTH as i64),
                    ..tidb_model::IndexColumn::default()
                }
            })
            .collect()
    }

    /// Go's handle columns carry `PriKeyFlag` in `TableInfo.Columns`; a
    /// table built from columns alone records it there.
    fn record_fixture_primary_key(&mut self, offsets: &[usize]) {
        let flag = u64::from(tidb_datatype::FieldTypeFlags::PRI_KEY);
        let ids = offsets
            .iter()
            .filter_map(|offset| {
                self.public_columns
                    .get(*offset)
                    .map(|column| column.read().id)
            })
            .collect::<Vec<_>>();
        let missing = ids.iter().any(|id| {
            self.meta
                .read()
                .find_column_by_id(*id)
                .is_some_and(|info| info.read().get_flag() & flag == 0)
        });
        if missing {
            self.update_meta_cloned(|meta| {
                for id in &ids {
                    if let Some(info) = meta.find_column_by_id(*id) {
                        info.write().add_flag(flag);
                    }
                }
            });
        }
    }

    /// Adds an index a DDL is still adding or dropping, which only the write
    /// path maintains (by its state, as Go's `TableFromMeta` keeps every
    /// index that is not `StateNone`).
    pub fn add_nonpublic_index(
        &mut self,
        index: Index,
        state: tidb_model::SchemaState,
        backfill_state: tidb_model::BackfillState,
    ) {
        self.record_mv_key_part_source(&index);
        std::sync::Arc::make_mut(&mut self.nonpublic_indexes).push(NonPublicIndex {
            index,
            state,
            backfill_state,
        });
    }

    /// Go `completeError`'s lookup: the name of the index whose key part is
    /// the column at `offset` -- the last such index, as Go's loop leaves it.
    pub fn func_index_name(&self, offset: usize) -> Option<String> {
        self.indexes
            .iter()
            .rev()
            .find(|index| index.column_offsets.contains(&offset))
            .map(|index| index.read().name.original().to_owned())
    }

    /// Records a multi-valued index's source column from its ARRAY key part's
    /// generation dependencies, which is what the cluster loader reads from
    /// `IndexInfo.MVIndex` and the hidden column's `Dependences`; a local
    /// index and a loaded one then look the same to the planner.
    pub fn record_mv_key_part_source(&mut self, index: &Index) {
        let Some(generated) = index
            .column_offsets
            .iter()
            .filter_map(|offset| self.public_columns.get(*offset))
            .find(|column| column.read().field_type.is_array())
            .and_then(|column| column.generated.as_ref())
        else {
            return;
        };
        if let [source] = generated.dependencies.as_slice() {
            let source = source.go_to_lower();
            self.mv_key_part_sources.insert(index.read().id, source);
        }
    }

    /// The AUTO_INCREMENT column's offset in a row, if the table has one.
    #[must_use]
    pub fn auto_increment_column_offset(&self) -> Option<usize> {
        self.auto_increment_offset
    }

    /// Go `NextGlobalAutoID`, which SHOW CREATE TABLE prints: the shared
    /// counter's next id, including peer allocations.
    #[must_use]
    pub fn next_auto_increment_for_show(
        &self,
        ctx: Option<&dyn tidb_tblctx::MutateContext>,
    ) -> Result<Option<i64>, AutoIdStoreError> {
        self.auto_increment_offset
            .map(|_| {
                self.auto_id_allocator_in(ctx)
                    .next_global_auto_id()
                    .map(|v| v as i64)
            })
            .transpose()
    }

    /// Go `getAutoIncrementID` (`infoschema_reader.go:289-313`): this node's
    /// allocator `Base() + 1`, or 0 while it has drawn nothing -- what
    /// `information_schema.TABLES.AUTO_INCREMENT` and `SHOW TABLE STATUS`
    /// print. `SHOW CREATE TABLE` reads the shared counter instead
    /// ([`Self::next_auto_increment_for_show`]).
    #[must_use]
    pub fn allocated_auto_increment(
        &self,
        ctx: Option<&dyn tidb_tblctx::MutateContext>,
    ) -> Option<i64> {
        self.auto_increment_offset
            .map(|_| self.auto_id_allocator_in(ctx).status_next() as i64)
    }

    /// The table's indexes: every one of them, which is what index
    /// maintenance, `SHOW INDEX`, and `information_schema` read.
    #[must_use]
    pub fn indexes(&self) -> &[Index] {
        &self.indexes
    }

    /// Compiles and records a partial-index predicate beside the index
    /// metadata. The predicate is evaluated for every backfill and row write;
    /// a false/NULL result means that row has no entry in the partial index.
    /// Go `IndexInfo.ConditionExprString`: the partial-index predicate as
    /// SHOW CREATE TABLE prints it, restored with Go's index-condition flags
    /// (`RestoreStringSingleQuotes | RestoreKeyWordLowercase |
    /// RestoreNameBackQuotes | RestoreSpacesAroundBinaryOperation |
    /// RestoreWithoutSchemaName | RestoreWithoutTableName` in
    /// `pkg/ddl/index.go::CheckAndBuildIndexConditionString`). `None` when the
    /// index carries no predicate.
    #[must_use]
    pub fn partial_index_condition_string(&self, index_id: i64) -> Option<String> {
        if let Some(text) = self.partial_index_condition_texts.get(&index_id) {
            return Some(text.clone());
        }
        self.partial_index_conditions
            .get(&index_id)
            .map(|condition| {
                condition
                    .source
                    .restore_with_flags(partial_index_condition_flags())
            })
    }

    /// Go `IndexInfo.ConditionExprString`, compiled beside its index: the
    /// table's writes, backfills and readers honor a partial index through it.
    pub fn add_partial_index_condition(
        &mut self,
        index_id: i64,
        index_name: &str,
        expression: &tidb_ast::Expr,
        zone: &SessionTimeZone,
        like_default_escape: u8,
    ) -> Result<(), KvTableError> {
        let compiled = self.compile_check_constraint(
            &format!("index {index_name}"),
            expression,
            zone,
            like_default_escape,
        )?;
        self.partial_index_conditions.insert(index_id, compiled);
        // A table built from columns alone records the predicate in its
        // `IndexInfo`, where Go's planner reads it.
        let recorded = self
            .meta
            .read()
            .find_index_by_id(index_id)
            .is_some_and(|index| !index.read().condition_expr_string.is_empty());
        if !recorded {
            let text = self
                .partial_index_condition_string(index_id)
                .unwrap_or_default();
            self.update_meta_cloned(|meta| {
                if let Some(index) = meta.find_index_by_id(index_id) {
                    index.write().condition_expr_string = text;
                }
            });
        }
        Ok(())
    }

    /// Removes a predicate when an index backfill fails or the index is
    /// dropped. The sidecar must never outlive its `Index` owner.
    pub(crate) fn remove_partial_index_condition(&mut self, index_id: i64) {
        self.partial_index_conditions.remove(&index_id);
        self.partial_index_condition_texts.remove(&index_id);
    }

    /// Whether a row belongs in an index's partial predicate. A NULL result
    /// follows Go's `EvalBool` rule for index conditions and is treated as
    /// false, so `WHERE b IS NOT NULL` excludes NULL rows.
    /// Go `IndexInfo.HasCondition`: whether `index_id` is a partial index.
    pub fn index_has_condition(&self, index_id: i64) -> bool {
        self.partial_index_conditions.contains_key(&index_id)
    }

    pub fn index_condition_holds(
        &self,
        index: &Index,
        row: &[Datum],
        zone: &SessionTimeZone,
    ) -> Result<bool, KvTableError> {
        let Some(condition) = self.partial_index_conditions.get(&index.read().id) else {
            return Ok(true);
        };
        let context = IndexConditionContext {
            columns: &self.public_columns,
            row,
            zone,
        };
        let value = crate::generated_column::eval_over_dependencies(
            &condition.expr,
            &condition.dependencies,
            &*self.public_columns,
            row,
            &context,
        )
        .map_err(|error| KvTableError::CheckConstraint {
            name: condition.name.clone(),
            detail: format!("{error:?}"),
            eval: Some(error),
        })?;
        tidb_expr::truthy_of(&value)
            .map(|truthy| truthy.unwrap_or(false))
            .map_err(|error| KvTableError::CheckConstraint {
                name: condition.name.clone(),
                detail: format!("{error:?}"),
                eval: Some(error),
            })
    }

    /// Whether a partial index is safe to use as a foreign-key covering key.
    /// Go's FK validator accepts an `IS NOT NULL` predicate on every indexed
    /// column; a predicate on another column does not prove that the key row
    /// exists and therefore must not suppress the FK's auto-created support
    /// index. Non-partial indexes are safe by definition.
    pub fn partial_index_safe_for_columns(&self, index: &Index, offsets: &[usize]) -> bool {
        let Some(condition) = self.partial_index_conditions.get(&index.read().id) else {
            return true;
        };
        let mut not_null = HashSet::new();
        fn collect(expr: &tidb_ast::Expr, not_null: &mut HashSet<String>) -> bool {
            match expr {
                tidb_ast::Expr::Paren(inner) => collect(inner, not_null),
                tidb_ast::Expr::Binary(tidb_ast::BinaryOp::LogicAnd, left, right) => {
                    collect(left, not_null) && collect(right, not_null)
                }
                tidb_ast::Expr::Is {
                    expr,
                    target: tidb_ast::IsTarget::Null,
                    not: true,
                } => match expr.as_ref() {
                    tidb_ast::Expr::Column(path) => path.last().is_some_and(|name| {
                        not_null.insert(name.go_to_lower());
                        true
                    }),
                    _ => false,
                },
                _ => false,
            }
        }
        if !collect(&condition.source, &mut not_null) {
            return false;
        }
        offsets.iter().all(|offset| {
            self.public_columns
                .get(*offset)
                .is_some_and(|column| not_null.contains(column.read().name.lowercase()))
        })
    }

    /// The indexes a plan may read through, which is [`Self::indexes`] minus
    /// the invisible ones (Go's `IndexInfo.Invisible`). Every site that
    /// *chooses* an access path -- the cost-based index candidates and the
    /// unique-index point-get paths -- goes through here, so an index the
    /// planner must not pick is excluded once rather than at each chooser.
    /// The source column the multi-valued index `index_id`'s single ARRAY
    /// key part indexes, when one was recorded (`model.IndexInfo.MVIndex`
    /// plus that part's hidden column's `Dependences`). `None` for every
    /// ordinary index and every multi-valued index whose stored expression
    /// did not name exactly one column.
    #[must_use]
    pub fn mv_key_part_source(&self, index_id: i64) -> Option<&str> {
        self.mv_key_part_sources.get(&index_id).map(String::as_str)
    }

    /// Records the source column of a multi-valued index's ARRAY key part.
    /// Loaders and DDL call this once per multi-valued index they admit;
    /// recording nothing leaves the index unplannable, never misplannable.
    pub fn set_mv_key_part_source(&mut self, index_id: i64, source: String) {
        self.mv_key_part_sources.insert(index_id, source);
    }

    pub fn plan_indexes(&self) -> impl Iterator<Item = &Index> {
        self.indexes.iter().filter(|index| !index.read().invisible)
    }

    /// The indexes Go's `tryPointGetPlan`/`tryBatchPointGetPlan` may pin: a
    /// planner-visible one that is not partial (`idxInfo.HasCondition()`),
    /// since a partial index holds only the rows its predicate admits and
    /// the fast plan has no residual to notice a row it never stored.
    pub fn point_get_indexes(&self) -> impl Iterator<Item = &Index> {
        self.plan_indexes()
            .filter(|index| !self.index_has_condition(index.read().id))
    }

    /// Marks the column at `offset` as the table's handle column, which Go
    /// records as `TableInfo.PKIsHandle`.
    pub fn set_pk_handle_offset(&mut self, offset: usize) {
        self.record_fixture_primary_key(&[offset]);
        if !self.meta.read().pk_is_handle {
            self.update_meta(|meta| meta.pk_is_handle = true);
        }
    }

    /// The handle column's offset, if the table has one.
    #[must_use]
    pub fn pk_handle_offset(&self) -> Option<usize> {
        self.pk_handle_offset
    }

    /// Go `tblInfo.PKIsHandle && mysql.HasUnsignedFlag(tblInfo.GetPkColInfo()
    /// .GetFlag())`, which Go carries on a plan as `UnsignedHandle`.
    ///
    /// The handle BITS are the same either way; what differs is how they must
    /// be read back -- as a value to print, to sort by, or to range over. A
    /// handle above `i64::MAX` reads as a negative `i64`.
    #[must_use]
    pub fn unsigned_pk_handle(&self) -> bool {
        self.pk_handle_offset
            .and_then(|offset| self.public_columns.get(offset))
            .is_some_and(|column| column.read().field_type.is_unsigned())
    }

    /// Every raw key this table's backend currently holds, in key order:
    /// record keys and index keys together.
    ///
    /// This is the set a statement's *locks* would have to cover, which is
    /// what ports of Go's `TestDeleteLockKey` / `TestInsertLockUnchangedKeys`
    /// assert against. Go reads the same fact out of the membuffer
    /// (`pkg/kv/union_store.go`); this tier gives each table its own
    /// [`tidb_kv::storage::TableStorage`], so the whole key set is readable
    /// directly.
    pub fn stored_keys(&self, store: &mut dyn TableStorage) -> Result<Vec<Vec<u8>>, KvTableError> {
        // Every key of the table lies under one of its physical ids' `t{id}`
        // prefixes: the logical id (records, global indexes) and each
        // partition's. A store shared with other tables is read range by
        // range, as Go iterates a table prefix.
        let mut physical_ids = vec![self.table_id];
        physical_ids.extend(self.record_physical_ids());
        physical_ids.sort_unstable();
        physical_ids.dedup();
        let mut keys = Vec::new();
        for id in physical_ids {
            let start = Key::from_bytes(tidb_tablecodec::table_key::gen_table_prefix(id));
            let end = Key::from_bytes(tidb_tablecodec::table_key::gen_table_prefix(
                id.saturating_add(1),
            ));
            let mut iterator = store
                .iter(Some(&start), Some(&end))
                .map_err(KvTableError::from)?;
            while iterator.valid() {
                keys.push(iterator.key().as_slice().to_vec());
                iterator.next().map_err(KvTableError::from)?;
            }
            iterator.close();
        }
        keys.sort_unstable();
        Ok(keys)
    }

    /// Inserts one row (a `Datum` per column, in schema order): encodes the
    /// record key from the next handle and the value through the v2 row format,
    /// exactly the bytes a TiKV-backed table would store.
    pub fn insert_row(
        &mut self,
        store: &mut dyn TableStorage,
        row: &[Datum],
        ctx: &dyn tidb_exprctx::Columns,
    ) -> Result<TableHandle, KvTableError> {
        self.insert_row_with_row_id(store, row, None, 0, ctx)
    }

    /// [`Self::insert_row`] for a statement that WROTE `_tidb_rowid`.
    ///
    /// Go `adjustImplicitRowID`: a non-zero written value becomes the record
    /// handle, after `rebaseImplicitRowID` lifts the counter above it so a
    /// later automatic handle cannot collide with it. A NULL or a ZERO is not
    /// a handle -- it means "allocate one", which is the ordinary path -- and
    /// that is Go's own rule, not a convenience: `insert t (a, _tidb_rowid)
    /// values (1, 0)` gets the next id rather than handle zero.
    /// `shard` is Go's `GetRowIDShardGenerator().GetCurrentShard(n)`, which
    /// the caller reads because the generator is the SESSION's -- one shard
    /// serves a run of ids and both `SHARD_ROW_ID_BITS` and `AUTO_RANDOM`
    /// draw from it. Ignored when the table declares no shard bits.
    pub fn insert_row_with_row_id(
        &mut self,
        store: &mut dyn TableStorage,
        row: &[Datum],
        row_id: Option<i64>,
        reserve_auto_id: u64,
        ctx: &dyn tidb_exprctx::Columns,
    ) -> Result<TableHandle, KvTableError> {
        self.insert_row_in(
            store,
            row,
            row_id,
            reserve_auto_id,
            ctx,
            false,
            false,
            None,
            true,
        )
    }

    /// [`Self::insert_row_with_row_id`] for the INSERT executor, which names
    /// the statement's duplicate-key mode. `lazy_dup_check` is Go
    /// `DupKeyCheckLazy` (`pkg/executor/insert.go`'s
    /// `optimizeDupKeyCheckForNormalInsert`, reached only by a NORMAL insert
    /// under a pessimistic transaction): existence is consulted in the
    /// statement's staged writes ONLY -- Go `GetLocal` -- and a miss stages
    /// the row presumed absent (`kv.SetPresumeKeyNotExists`), deferring the
    /// verdict to the commit's constraint check. The record key carries the
    /// mark; distinct secondary entries use the same policy. Each deferred
    /// key retains its own absence check and duplicate diagnostic.
    pub fn insert_row_with_row_id_checked(
        &mut self,
        store: &mut dyn TableStorage,
        row: &[Datum],
        row_id: Option<i64>,
        reserve_auto_id: u64,
        ctx: &dyn tidb_tblctx::MutateContext,
        lazy_dup_check: bool,
    ) -> Result<TableHandle, KvTableError> {
        // Go `AddRecord(..., table.WithCtx(ctx))`'s region; its index
        // writes take the caller's ctx (`GetCreateIdxOpt`), so they are its
        // siblings.
        let _add_record = tidb_tracing::start_thread_region("table.AddRecord");
        self.txn_ctx_add_cached_table(ctx, true)?;
        self.with_txn_staging(store, ctx, |table, store| {
            table.insert_row_in(
                store,
                row,
                row_id,
                reserve_auto_id,
                ctx,
                lazy_dup_check,
                false,
                Some(ctx),
                true,
            )
        })
    }

    /// Runs one row write with the statement's transaction staging attached
    /// to this table's store when the statement is part of a transaction
    /// (see [`tidb_kv::storage::TableStorage::attach_txn_staging`]).
    fn with_txn_staging<T>(
        &mut self,
        store: &mut dyn TableStorage,
        ctx: &dyn tidb_tblctx::MutateContext,
        write: impl FnOnce(&mut Self, &mut dyn TableStorage) -> Result<T, KvTableError>,
    ) -> Result<T, KvTableError> {
        // Go `addTemporaryTable` + `checkTempTableSize` before the write, and
        // `defer handleTempTableSize(tmpTable, txn.Size(), txn)` after it.
        let temporary = if self.is_temporary() {
            ctx.add_temporary_table_to_txn(&self.meta.read())
        } else {
            None
        };
        if let Some(handler) = &temporary {
            if handler.get_committed_size() + handler.get_dirty_size() > ctx.tmp_table_max_size() {
                return Err(KvTableError::Mysql(tidb_terror::MysqlError::from_terror(
                    &crate::table_errors::ERR_TEMP_TABLE_FULL
                        .gen_with_stack_by_args(&[self.name().into()]),
                )));
            }
        }
        let txn_size_before = store.size_bytes();
        let optimistic = ctx.optimistic_transaction();
        let result = if !optimistic && !ctx.pessimistic_transaction() {
            write(self, &mut *store)
        } else {
            store.attach_txn_staging(Some(TxnStaging {
                writes: ctx.staged_writes_handle(),
                table_id: self.table_id,
                optimistic,
            }));
            let result = write(self, &mut *store);
            store.attach_txn_staging(None);
            result
        };
        if let Some(handler) = temporary {
            let after = i64::try_from(store.size_bytes()).unwrap_or(i64::MAX);
            let before = i64::try_from(txn_size_before).unwrap_or(i64::MAX);
            handler.update_txn_delta_size(after - before);
        }
        result
    }

    /// The bytes `key` holds in this table's store, if any: COMMIT's check
    /// of a key an INSERT presumed absent.
    #[must_use]
    pub fn stored_raw_value(&self, store: &mut dyn TableStorage, key: &[u8]) -> Option<Vec<u8>> {
        store
            .get(&Key::from_bytes(key.to_vec()))
            .ok()
            .filter(|value| !value.is_empty())
    }

    /// [`Self::insert_row_with_row_id_checked`] for a normal clustered INSERT
    /// whose caller already proved every record key absent in one batch read.
    /// The batch proof helper refuses secondary-index tables; their ordinary
    /// insert path chooses record and index duplicate checking together.
    pub fn insert_row_with_row_id_checked_without_primary_duplicate_check(
        &mut self,
        store: &mut dyn TableStorage,
        row: &[Datum],
        row_id: Option<i64>,
        reserve_auto_id: u64,
        ctx: &dyn tidb_tblctx::MutateContext,
        lazy_dup_check: bool,
    ) -> Result<TableHandle, KvTableError> {
        let _add_record = tidb_tracing::start_thread_region("table.AddRecord");
        self.txn_ctx_add_cached_table(ctx, true)?;
        self.with_txn_staging(store, ctx, |table, store| {
            table.insert_row_in(
                store,
                row,
                row_id,
                reserve_auto_id,
                ctx,
                lazy_dup_check,
                true,
                Some(ctx),
                true,
            )
        })
    }

    /// Go `AddRecord` for a caller that already holds the row's record id
    /// (Go passes it as the row's trailing datum, `hasRecordID`): the handle
    /// is used as given, with no allocation and no rebase of the table's
    /// counter, which belongs to the statement that wrote `_tidb_rowid`
    /// (`adjustImplicitRowID`), not to the table. `None` derives a clustered
    /// table's handle from its key columns. `lazy_dup_check` is the
    /// statement's `DupKeyCheckLazy` option (Go
    /// `optimizeDupKeyCheckForNormalInsert`). The system-table writers
    /// (`tidb_syssession::system_row_write`) write through this.
    pub fn add_record_with_record_id(
        &mut self,
        store: &mut dyn TableStorage,
        row: &[Datum],
        record_id: Option<i64>,
        lazy_dup_check: bool,
        ctx: &dyn tidb_tblctx::MutateContext,
    ) -> Result<TableHandle, KvTableError> {
        let _add_record = tidb_tracing::start_thread_region("table.AddRecord");
        self.txn_ctx_add_cached_table(ctx, true)?;
        self.with_txn_staging(store, ctx, |table, store| {
            table.insert_row_in(
                store,
                row,
                record_id,
                0,
                ctx,
                lazy_dup_check,
                false,
                Some(ctx),
                false,
            )
        })
    }

    /// The record handle a clustered table derives from `row` (Go
    /// `kv.BuildHandleFromDatumRow` over the primary key, or the integer
    /// primary key itself); `None` for a table whose rows live under an
    /// allocated `_tidb_rowid`.
    pub fn clustered_handle_of_row(
        &mut self,
        row: &[Datum],
        zone: &SessionTimeZone,
    ) -> Result<Option<TableHandle>, KvTableError> {
        if self.pk_handle_offset.is_none() && self.common_handle_offsets.is_empty() {
            return Ok(None);
        }
        self.handle_of_row(row, zone, 0, None).map(Some)
    }

    #[allow(clippy::too_many_arguments)]
    /// Go `AddRecord`'s staging: `sh := memBuffer.Staging()`, `defer
    /// memBuffer.Cleanup(sh)`, and `memBuffer.Release(sh)` once the record and
    /// its indexes are written (and, with the mutation checker on, checked).
    fn insert_row_in(
        &mut self,
        store: &mut dyn TableStorage,
        row: &[Datum],
        row_id: Option<i64>,
        reserve_auto_id: u64,
        ctx: &dyn tidb_exprctx::Columns,
        lazy_dup_check: bool,
        skip_primary_duplicate_check: bool,
        stats_ctx: Option<&dyn tidb_tblctx::MutateContext>,
        rebase_written_id: bool,
    ) -> Result<TableHandle, KvTableError> {
        let sh = store.staging();
        let added = self.add_record_staged(
            store,
            row,
            row_id,
            reserve_auto_id,
            ctx,
            lazy_dup_check,
            skip_primary_duplicate_check,
            stats_ctx,
            rebase_written_id,
            sh,
        );
        match &added {
            Ok(_) => store.release(sh),
            Err(_) => store.cleanup(sh),
        }
        added
    }

    fn add_record_staged(
        &mut self,
        store: &mut dyn TableStorage,
        row: &[Datum],
        row_id: Option<i64>,
        reserve_auto_id: u64,
        ctx: &dyn tidb_exprctx::Columns,
        lazy_dup_check: bool,
        skip_primary_duplicate_check: bool,
        stats_ctx: Option<&dyn tidb_tblctx::MutateContext>,
        rebase_written_id: bool,
        sh: tidb_kv::storage::StagingHandle,
    ) -> Result<TableHandle, KvTableError> {
        let zone = ctx.time_zone();
        // Go AddRecord receives a row completed by the mutation executor.
        // Re-evaluation here would duplicate warnings and could replace its
        // converted/NULL-substituted generated values before index encoding.
        self.check_row_constraint_with_datum(row, ctx)?;
        self.check_data_for_modify_column(row, stats_ctx)?;
        // Go `AddRecord` writes `WritableCols`: past the public columns, the
        // ones a DDL is adding or changing.
        let write_row = self.insert_write_row(
            row,
            stats_ctx,
            tidb_exprctx::Columns::type_flags(ctx),
            &zone,
        )?;
        let row = write_row.as_deref().unwrap_or(row);
        // Go `addRecord`: every record key is unique. A clustered key derives
        // it from visible columns; a heap table derives it from `_tidb_rowid`,
        // which `FORCE AUTO_INCREMENT` can intentionally rewind -- or which
        // the statement wrote itself.
        // Go `adjustImplicitRowID`: a written `_tidb_rowid` becomes the
        // record handle (rebasing the shared id counter), anything else asks
        // for an allocated one. See [`Self::insert_row_with_row_id`].
        let explicit_handle = match row_id {
            Some(0) => Some(TableHandle::Int(0)),
            Some(value) => {
                // Go's `adjustImplicitRowID` rebases with allocIDs=true, so an
                // ascending run of explicit row ids crosses to the counter's
                // home once per reserved window.
                if rebase_written_id {
                    self.row_id_allocator_in(stats_ctx)
                        .rebase_allocating(value as u64)
                        .map_err(|error| {
                            KvTableError::from(tidb_kv::storage::StorageError::Backend(error.0))
                        })?;
                }
                Some(TableHandle::Int(value))
            }
            _ => None,
        };
        let handle = match explicit_handle {
            Some(handle) => handle,
            None => self.handle_of_row(row, &zone, reserve_auto_id, stats_ctx)?,
        };
        let row_encoding = stats_ctx.map_or_else(
            tidb_tblctx::RowEncodingConfig::default,
            tidb_tblctx::MutateContext::row_encoding_config,
        );
        let physical_id = self.record_physical_id(row, ctx)?;
        let key = Key::from_bytes(encode_row_key_with_handle(
            physical_id,
            &handle.record_handle(),
        ));
        let diagnostic = || primary_duplicate_hint(self, row, &handle);
        // Go `AddRecord`'s duplicate check, in both of its modes. In place it
        // reads the whole transaction (staged writes, then snapshot); lazily
        // it reads the STAGED WRITES ONLY (`GetLocal`) and a miss marks the
        // key presumed not exists so prewrite still rejects a real duplicate.
        // A locally staged tombstone is neither: the row was deleted inside
        // this transaction, and the reinsert overwrites it without any
        // presumption -- Go's own `len(v) == 0` arm.
        let set_presume = if lazy_dup_check || !skip_primary_duplicate_check {
            // Go addRecord checks t.RecordKey(recordID), not every partition
            // containing that handle. Hidden row IDs can repeat across physical
            // partitions, whose record keys are distinct.
            self.probe_insert_key(store, &key, lazy_dup_check, &diagnostic)?
        } else {
            false
        };
        let value = self.encode_row_value(row, &zone, row_encoding, &handle)?;
        // Go attaches the presumption with the encoded write. A failed
        // encode must leave no deferred presumption behind.
        if set_presume {
            self.cache_table_info_for(store, &key);
        }
        let pessimistic = stats_ctx.is_some_and(|ctx| ctx.pessimistic_transaction());
        let check_in_prewrite = stats_ctx.is_some_and(|ctx| ctx.pessimistic_check_in_prewrite());
        // Go `addRecord`: the record (`WriteMemBufferEncoded`), then
        // `addIndices`.
        if let Some(stats_ctx) = stats_ctx {
            stats_ctx
                .staged_writes()
                .note(self.table_id, key.as_bytes());
        }
        store
            .set_with_flags(
                key,
                value,
                index_entries::deferred_check_flags(set_presume, pessimistic && check_in_prewrite),
                // Go `addRecordForceAssertExist`: "Assert the key exists
                // while it actually doesn't", on a client connection.
                if tidb_failpoint::eval(
                    "github.com/pingcap/tidb/pkg/table/tables/addRecordForceAssertExist",
                )
                .is_some()
                    && ctx.connection_id().is_some_and(|id| id != 0)
                {
                    tidb_kv::AssertionOp::AssertExist
                } else if set_presume && !pessimistic {
                    tidb_kv::AssertionOp::AssertUnknown
                } else {
                    tidb_kv::AssertionOp::AssertNotExist
                },
            )
            .map_err(KvTableError::from)?;
        self.write_index_entries(
            store,
            row,
            &handle,
            physical_id,
            &zone,
            lazy_dup_check,
            pessimistic,
            check_in_prewrite,
        )?;
        self.double_write_insert(
            store,
            physical_id,
            row,
            &handle,
            &zone,
            lazy_dup_check,
            pessimistic,
            check_in_prewrite,
            ctx,
            row_encoding,
        )?;
        mutation_checker::inject_mutation_error(physical_id, store, sh)?;
        if stats_ctx.is_some_and(tidb_tblctx::MutateContext::enable_mutation_checker) {
            self.check_data_consistency(&*store, &zone, physical_id, Some(row), None, sh)?;
        }
        if let Some(stats_ctx) = stats_ctx {
            stats_ctx.update_delta_for_table(physical_id, 1, 1);
        }
        Ok(handle)
    }

    /// The table's indexes, for `ADMIN CHECK` (see the executor's `admin_check`).
    ///
    /// The field itself stays private because every other reader reaches an
    /// index through a scan; the consistency check is the one caller that
    /// needs the whole list as metadata.
    #[must_use]
    pub fn index_list_for_check(&self) -> Vec<Index> {
        self.indexes.as_ref().clone()
    }

    /// [`TableCommon::index_entry_keys`] for the executor's `admin_check`: the entry
    /// keys one row's values encode to under `index`, each with its
    /// `distinct` flag.
    pub fn index_keys_for_check(
        &self,
        index: &Index,
        row: &[Datum],
        handle: &TableHandle,
        physical_id: i64,
        zone: &SessionTimeZone,
    ) -> Result<Vec<(Vec<u8>, bool)>, KvTableError> {
        self.index_keys_for_row(index, row, handle, physical_id, zone)
    }

    /// Removes one stored key without touching anything else -- the only way
    /// to build the CORRUPT table `ADMIN CHECK` exists to find.
    ///
    /// Every ordinary write path keeps rows and index entries in step, so a
    /// test that only used SQL could never distinguish a real consistency
    /// check from one that returns OK. This is that distinguishing move, and
    /// it is deliberately the crudest possible one: a raw `Delete` against
    /// the storage seam, exactly what a lost region replica or a half-applied
    /// index backfill leaves behind.
    pub fn delete_raw_key_for_test(
        &mut self,
        store: &mut dyn TableStorage,
        key: &[u8],
    ) -> Result<(), KvTableError> {
        store
            .delete(Key::from_bytes(key.to_vec()))
            .map_err(KvTableError::from)
    }

    /// Removes one row's record entry, leaving its index entries orphaned.
    /// See [`TableCommon::delete_raw_key_for_test`].
    pub fn delete_record_for_test(
        &mut self,
        store: &mut dyn TableStorage,
        handle: &TableHandle,
    ) -> Result<(), KvTableError> {
        let Some(key) = self.stored_record_key(store, handle)? else {
            return Ok(());
        };
        self.delete_raw_key_for_test(store, key.as_bytes())
    }

    /// The row stored under `handle`, decoded, or `None` when absent -- the
    /// single read a point-get plan performs.
    pub fn get_row_by_handle_with_context(
        &mut self,
        store: &mut dyn TableStorage,
        handle: &TableHandle,
        context: &RowDecodeContext,
    ) -> Result<Option<Vec<Datum>>, KvTableError> {
        self.read_row(store, handle, context)
    }

    /// Compiles the projection used to write an ordinary point row directly to a chunk.
    pub fn point_row_projection(&self, offsets: &[usize]) -> Option<PreparedPointGetRowDecoder> {
        if self.has_nonpublic_columns()
            || self
                .columns()
                .iter()
                .any(|column| column.generated.is_some())
        {
            return None;
        }
        let projection = PreparedPointGetRowDecoder::new_with_handle_prefixes(
            self.columns(),
            self.pk_handle_offset,
            &self.common_handle_offsets,
            &self.common_handle_prefix_lengths,
            offsets,
        )
        .ok()?;
        projection.can_append_projected_row().then_some(projection)
    }

    /// The row stored under `handle`, decoded, or `None` when absent.
    pub fn read_row(
        &mut self,
        store: &mut dyn TableStorage,
        handle: &TableHandle,
        context: &RowDecodeContext,
    ) -> Result<Option<Vec<Datum>>, KvTableError> {
        let Some((_, entry)) = self.stored_record(store, handle)? else {
            return Ok(None);
        };
        Ok(Some(self.decode_row_entry(handle, &entry, context)?))
    }

    pub fn decode_row_entry(
        &self,
        handle: &TableHandle,
        entry: &[u8],
        context: &RowDecodeContext,
    ) -> Result<Vec<Datum>, KvTableError> {
        PointRowDecoder::new(self).decode(self, handle, entry, context)
    }

    /// Replaces the row stored under `handle` (Go's `UPDATE` writes the new
    /// row back under the same record key when the handle column did not
    /// change).
    pub fn update_row_with_context(
        &mut self,
        store: &mut dyn TableStorage,
        handle: &TableHandle,
        row: &[Datum],
        ctx: &dyn tidb_tblctx::MutateContext,
    ) -> Result<(), KvTableError> {
        self.update_row_with_old_context(store, handle, None, row, ctx)
    }

    /// Replaces a row using the selected old row when available, avoiding a
    /// second point read. The statement owns decoding, transaction policy,
    /// staged writes and table statistics, as Go's table mutation context does.
    pub fn update_row_with_old_context(
        &mut self,
        store: &mut dyn TableStorage,
        handle: &TableHandle,
        old_row: Option<&[Datum]>,
        row: &[Datum],
        ctx: &dyn tidb_tblctx::MutateContext,
    ) -> Result<(), KvTableError> {
        self.txn_ctx_add_cached_table(ctx, true)?;
        self.with_txn_staging(store, ctx, |table, store| {
            table.update_row_in(store, handle, old_row, row, ctx)
        })
    }

    /// Go `UpdateRecord`'s staging, as [`Self::insert_row_in`]'s.
    fn update_row_in(
        &mut self,
        store: &mut dyn TableStorage,
        handle: &TableHandle,
        old_row: Option<&[Datum]>,
        row: &[Datum],
        ctx: &dyn tidb_tblctx::MutateContext,
    ) -> Result<(), KvTableError> {
        let sh = store.staging();
        let updated = self.update_record_staged(store, handle, old_row, row, ctx, sh);
        match &updated {
            Ok(()) => store.release(sh),
            Err(_) => store.cleanup(sh),
        }
        updated
    }

    fn update_record_staged(
        &mut self,
        store: &mut dyn TableStorage,
        handle: &TableHandle,
        old_row: Option<&[Datum]>,
        row: &[Datum],
        ctx: &dyn tidb_tblctx::MutateContext,
        sh: tidb_kv::storage::StagingHandle,
    ) -> Result<(), KvTableError> {
        let zone = ctx.session_zone();
        // The shared update owner has already completed generated values.
        self.check_row_constraint_with_datum(row, ctx)?;
        self.check_data_for_modify_column(row, Some(ctx))?;
        // Go reads `WritableCols` for an UPDATE: the old and new rows carry
        // the columns a DDL holds in an intermediate state.
        let write_rows = if !self.has_nonpublic_columns() {
            None
        } else {
            let old = match old_row {
                Some(old) => Some(old.to_vec()),
                None => self.read_row(store, handle, &RowDecodeContext::for_write(ctx))?,
            };
            match old {
                Some(old) => self.update_write_rows(store, handle, &old, row, ctx)?,
                None => None,
            }
        };
        let (old_row, row) = match &write_rows {
            Some((old, new)) => (Some(old.as_slice()), new.as_slice()),
            None => (old_row, row),
        };
        // Go `updateRecord` (`pkg/executor/write.go`): assigning a CHANGED value
        // to the AUTO_INCREMENT column REBASES the allocator, exactly as an
        // explicit value on INSERT does, so later rows land past the value the
        // UPDATE named. Without this an `UPDATE t SET id = 300` left the
        // counter where it was and the next allocations walked back over ids
        // the table had moved AHEAD of. An unchanged value touches no
        // allocator, as in Go: a writer that rewrites a row's other columns
        // (a system-table update) holds no counter at all. With no old row to
        // compare, the value is treated as changed; a rebase only moves the
        // counter up.
        //
        // The value travels as its 64-bit PATTERN, since Go's
        // `getAutoRecordID` hands `Rebase` an `int64` that `rebase4Unsigned`
        // reads back as `uint64` for an unsigned column.
        let changed = |offset: usize| {
            let record_id = |values: &[Datum]| {
                values
                    .get(offset)
                    .map(|value| auto_increment::get_auto_record_id(value, false))
            };
            old_row.is_none_or(|old| record_id(old) != record_id(row))
        };
        if let Some(offset) = self.auto_increment_offset.filter(|offset| changed(*offset)) {
            let assigned = row
                .get(offset)
                .map_or(0, |value| auto_increment::get_auto_record_id(value, false));
            // Same arm Go's insert arms use: the rebase reserves a window on
            // its one store crossing, matching `Rebase(..., true)`.
            self.auto_id_allocator_in(Some(ctx))
                .rebase_allocating_in(&ctx.auto_id_call(), assigned)
                .map_err(|error| {
                    if let Err(stop) = ctx.statement_memory().check() {
                        return KvTableError::from(tidb_kv::storage::StorageError::Sql(
                            stop.to_mysql_error(),
                        ));
                    }
                    KvTableError::from(tidb_kv::storage::StorageError::Backend(error.0))
                })?;
        }
        // Go rebases the AUTO_RANDOM allocator under the same "changed" rule.
        if self.auto_random.is_none_or(|spec| changed(spec.offset)) {
            self.rebase_auto_random_from_row(row)?;
        }
        // A clustered primary key IS the row handle, and the record value omits
        // the handle columns entirely, so an UPDATE that assigns to the primary
        // key MOVES the row: it is stored under the handle its new values
        // produce, not the one it was scanned under. Go `tables.UpdateRecord`
        // takes exactly this path -- when the handle changes it removes the old
        // record and calls `AddRecord` for the new one.
        //
        // Deriving the destination handle for every update makes the move the
        // general case; an update that leaves the key alone is the same code
        // with `new_handle == handle`, so there is no "did the handle change"
        // branch to get wrong. A table with no clustered key keeps the handle
        // it was scanned under, because its handle is an allocated `_tidb_rowid`
        // that the row's values do not determine.
        let clustered = self.pk_handle_offset.is_some() || !self.common_handle_offsets.is_empty();
        let mut new_handle = if clustered {
            self.handle_of_row(row, &zone, 0, None)?
        } else {
            handle.clone()
        };
        let new_physical_id = self.record_physical_id(row, ctx)?;
        // The retained input row identifies its physical partition even when
        // another partition contains the same hidden row handle.
        let old_key = if let Some(old) = old_row {
            Some(Key::from_bytes(encode_row_key_with_handle(
                self.record_physical_id(old, ctx)?,
                &handle.record_handle(),
            )))
        } else {
            self.stored_record_key(store, handle)?
        };
        if !clustered
            && old_key.as_ref().is_some_and(|key| {
                tidb_tablecodec::table_key::decode_table_id(key.as_bytes()) != new_physical_id
            })
        {
            // Go partitionedTableUpdateRecord removes then AddRecords a heap
            // row crossing partitions, allocating a fresh hidden row ID.
            new_handle = self.handle_of_row(row, &zone, 0, Some(ctx))?;
        }
        // Go `partitionedTableUpdateRecord`'s reorganization half is decided
        // before the row's own write: a heap row whose reorganized copy
        // diverged moves to a fresh handle in both partitions.
        let old_physical_for_reorg = old_key.as_ref().map_or(self.table_id, |key| {
            tidb_tablecodec::table_key::decode_table_id(key.as_bytes())
        });
        let reorg_plan = if self.partition_reorg.is_some() {
            let owned_old;
            let old_for_reorg = match old_row {
                Some(old) => Some(old),
                None => {
                    owned_old = self.read_row(store, handle, &RowDecodeContext::for_write(ctx))?;
                    owned_old.as_deref()
                }
            };
            match old_for_reorg {
                Some(old) => {
                    let old: Vec<Datum> = old.to_vec();
                    self.plan_reorg_update(
                        store,
                        old_physical_for_reorg,
                        new_physical_id,
                        handle,
                        &new_handle,
                        &old,
                        row,
                        ctx,
                    )?
                    .map(|plan| (plan, old.clone()))
                }
                None => None,
            }
        } else {
            None
        };
        if let Some(moved) =
            self.reorg_moved_handle(reorg_plan.as_ref().map(|(plan, _)| plan), handle)
        {
            new_handle = moved.clone();
        }
        let destination_key = Key::from_bytes(encode_row_key_with_handle(
            new_physical_id,
            &new_handle.record_handle(),
        ));
        let pessimistic = ctx.pessimistic_transaction();
        let check_in_prewrite = ctx.pessimistic_check_in_prewrite();
        // Go optimizeDupKeyCheckForUpdate keeps optimistic UPDATE and IGNORE
        // eager; pessimistic writes use the selected lock/prewrite boundary.
        let lazy_dup_check = pessimistic && !ctx.ignore_err();
        let set_presume = if old_key.as_ref() != Some(&destination_key) {
            self.check_insert_key_with_hint(store, &destination_key, lazy_dup_check, || {
                primary_duplicate_hint(self, row, &new_handle)
            })?
        } else {
            false
        };
        let old_physical_id = old_key.as_ref().map_or(self.table_id, |key| {
            tidb_tablecodec::table_key::decode_table_id(key.as_bytes())
        });
        // Go removes the old index entries and writes the new ones. They point
        // AT the handle, so a moved row needs them rewritten even when the
        // indexed values did not change.
        if !self.indexes.is_empty() || !self.nonpublic_indexes.is_empty() {
            let owned_old;
            let old = match old_row {
                Some(old) => Some(old),
                None => {
                    owned_old = self.read_row(store, handle, &RowDecodeContext::for_write(ctx))?;
                    owned_old.as_deref()
                }
            };
            // Go leaves a failed index rewrite to the statement's membuffer
            // stage (`StmtRollback`); this stage gives a store that is not
            // under one (a bare in-process store) the same rollback.
            let stage = store.staging();
            let rewritten = (|| -> Result<(), KvTableError> {
                match &old {
                    Some(old) if new_handle == *handle && old_physical_id == new_physical_id => {
                        // The row keeps its key, so every entry whose indexed
                        // columns and payload did not change would be rewritten to
                        // its own current bytes. Go skips those rewrites
                        // (`SkipWriteUntouchedIndices`, see
                        // `rewrite_changed_index_entries`); this port does too.
                        if let Err(error) = self.rewrite_changed_index_entries(
                            store,
                            old,
                            row,
                            handle,
                            new_physical_id,
                            &zone,
                            lazy_dup_check,
                            pessimistic,
                            check_in_prewrite,
                            ctx.writes_untouched_indices(),
                        ) {
                            return Err(error);
                        }
                    }
                    Some(old) => {
                        self.delete_index_entries(store, old, handle, old_physical_id, &zone)?;
                        if let Err(error) = self.write_index_entries(
                            store,
                            row,
                            &new_handle,
                            new_physical_id,
                            &zone,
                            lazy_dup_check,
                            pessimistic,
                            check_in_prewrite,
                        ) {
                            return Err(error);
                        }
                    }
                    None => {
                        self.write_index_entries(
                            store,
                            row,
                            &new_handle,
                            new_physical_id,
                            &zone,
                            lazy_dup_check,
                            pessimistic,
                            check_in_prewrite,
                        )?;
                    }
                }
                Ok(())
            })();
            match rewritten {
                Ok(()) => store.release(stage),
                Err(error) => {
                    store.cleanup(stage);
                    return Err(error);
                }
            }
        }
        // The handle columns stay out of the value, as on insert.
        let value = self.encode_row_value(row, &zone, ctx.row_encoding_config(), &new_handle)?;
        // An update can move the row TWICE over: onto a new handle, and --
        // when the update changes a partitioning column -- into a different
        // partition. Both are the same move, because both change the record
        // KEY, so the old key is removed whenever the new one differs from it
        // and there is no "did the partition change" branch.
        let key = Key::from_bytes(encode_row_key_with_handle(
            new_physical_id,
            &new_handle.record_handle(),
        ));
        let record_assertion = if old_key.as_ref().is_some_and(|old_key| *old_key != key)
            // Go `updateRecordForceAssertNotExist`: "Assert the key doesn't
            // exist while it actually exists", on a client connection.
            || (tidb_failpoint::eval("github.com/pingcap/tidb/pkg/table/tables/updateRecordForceAssertNotExist").is_some()
                && ctx.connection_id().is_some_and(|id| id != 0))
        {
            tidb_kv::AssertionOp::AssertNotExist
        } else {
            tidb_kv::AssertionOp::AssertExist
        };
        if let Some(old_key) = old_key.filter(|old_key| *old_key != key) {
            ctx.staged_writes().note(self.table_id, old_key.as_bytes());
            store
                .delete_with_assertion(old_key, tidb_kv::AssertionOp::AssertExist)
                .map_err(KvTableError::from)?;
        }
        ctx.staged_writes().note(self.table_id, key.as_bytes());
        store
            .set_with_flags(
                key,
                value,
                index_entries::deferred_check_flags(set_presume, pessimistic && check_in_prewrite),
                record_assertion,
            )
            .map_err(KvTableError::from)?;
        if let Some((plan, old)) = reorg_plan {
            self.apply_reorg_update(
                store,
                plan,
                handle,
                &old,
                row,
                lazy_dup_check,
                pessimistic,
                check_in_prewrite,
                ctx,
            )?;
        }
        mutation_checker::inject_mutation_error(new_physical_id, store, sh)?;
        if ctx.enable_mutation_checker() {
            self.check_data_consistency(&*store, &zone, new_physical_id, Some(row), old_row, sh)?;
        }
        if old_physical_id == new_physical_id {
            ctx.update_delta_for_table(old_physical_id, 0, 1);
        } else {
            ctx.update_delta_for_table(old_physical_id, -1, 1);
            ctx.update_delta_for_table(new_physical_id, 1, 1);
        }
        Ok(())
    }

    /// Removes the row stored under `handle` using the statement's write policy.
    pub fn delete_row_with_context(
        &mut self,
        store: &mut dyn TableStorage,
        handle: &TableHandle,
        ctx: &dyn tidb_tblctx::MutateContext,
    ) -> Result<(), KvTableError> {
        self.txn_ctx_add_cached_table(ctx, false)?;
        self.with_txn_staging(store, ctx, |table, store| {
            table.delete_row_in(store, handle, ctx)
        })
    }

    fn delete_row_in(
        &mut self,
        store: &mut dyn TableStorage,
        handle: &TableHandle,
        ctx: &dyn tidb_tblctx::MutateContext,
    ) -> Result<(), KvTableError> {
        let sh = store.staging();
        let removed = self.delete_row_staged(store, handle, ctx, sh);
        match &removed {
            Ok(()) => store.release(sh),
            Err(_) => store.cleanup(sh),
        }
        removed
    }

    fn delete_row_staged(
        &mut self,
        store: &mut dyn TableStorage,
        handle: &TableHandle,
        ctx: &dyn tidb_tblctx::MutateContext,
        sh: tidb_kv::storage::StagingHandle,
    ) -> Result<(), KvTableError> {
        let Some(key) = self.stored_record_key(store, handle)? else {
            return Ok(());
        };
        let physical_id = tidb_tablecodec::table_key::decode_table_id(key.as_bytes());
        let mut removed_row = None;
        if !self.indexes.is_empty()
            || !self.nonpublic_indexes.is_empty()
            || self.partition_reorg.is_some()
        {
            if let Some(row) = self.read_row(store, handle, &RowDecodeContext::for_write(ctx))? {
                // Go removes the `DeletableCols` row.
                let row = self
                    .delete_write_row(store, handle, &row, ctx)?
                    .unwrap_or(row);
                self.delete_index_entries(store, &row, handle, physical_id, &ctx.session_zone())?;
                removed_row = Some(row);
            }
        }
        ctx.staged_writes().note(self.table_id, key.as_bytes());
        store
            .delete_with_assertion(key, remove_record_assertion(ctx))
            .map_err(KvTableError::from)?;
        if let Some(row) = &removed_row {
            self.double_write_remove(store, physical_id, row, handle, ctx)?;
        }
        mutation_checker::inject_mutation_error(physical_id, store, sh)?;
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/table/tables/duringTableCommonRemoveRecord",
            &mut self.meta.clone(),
        );
        if ctx.enable_mutation_checker() {
            self.check_data_consistency(
                &*store,
                &ctx.session_zone(),
                physical_id,
                None,
                removed_row.as_deref(),
                sh,
            )?;
        }
        ctx.update_delta_for_table(physical_id, -1, 1);
        Ok(())
    }

    /// Removes a row already fetched by this statement. Go `RemoveRecord`
    /// derives its record key and index entries from the retained input row;
    /// no second storage read is needed.
    pub fn delete_row_with_old_context(
        &mut self,
        store: &mut dyn TableStorage,
        handle: &TableHandle,
        old_row: &[Datum],
        ctx: &dyn tidb_tblctx::MutateContext,
    ) -> Result<(), KvTableError> {
        self.txn_ctx_add_cached_table(ctx, false)?;
        self.with_txn_staging(store, ctx, |table, store| {
            table.delete_old_row_in(store, handle, old_row, ctx)
        })
    }

    fn delete_old_row_in(
        &mut self,
        store: &mut dyn TableStorage,
        handle: &TableHandle,
        old_row: &[Datum],
        ctx: &dyn tidb_tblctx::MutateContext,
    ) -> Result<(), KvTableError> {
        let sh = store.staging();
        let removed = self.delete_old_row_staged(store, handle, old_row, ctx, sh);
        match &removed {
            Ok(()) => store.release(sh),
            Err(_) => store.cleanup(sh),
        }
        removed
    }

    fn delete_old_row_staged(
        &mut self,
        store: &mut dyn TableStorage,
        handle: &TableHandle,
        old_row: &[Datum],
        ctx: &dyn tidb_tblctx::MutateContext,
        sh: tidb_kv::storage::StagingHandle,
    ) -> Result<(), KvTableError> {
        let zone = ctx.session_zone();
        let physical_id = self.record_physical_id(old_row, ctx)?;
        let key = Key::from_bytes(encode_row_key_with_handle(
            physical_id,
            &handle.record_handle(),
        ));
        // Go removes the `DeletableCols` row.
        let write_row = self.delete_write_row(store, handle, old_row, ctx)?;
        let old_row = write_row.as_deref().unwrap_or(old_row);
        if !self.indexes.is_empty() || !self.nonpublic_indexes.is_empty() {
            self.delete_index_entries(store, old_row, handle, physical_id, &zone)?;
        }
        ctx.staged_writes().note(self.table_id, key.as_bytes());
        store
            .delete_with_assertion(key, remove_record_assertion(ctx))
            .map_err(KvTableError::from)?;
        self.double_write_remove(store, physical_id, old_row, handle, ctx)?;
        mutation_checker::inject_mutation_error(physical_id, store, sh)?;
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/table/tables/duringTableCommonRemoveRecord",
            &mut self.meta.clone(),
        );
        if ctx.enable_mutation_checker() {
            self.check_data_consistency(&*store, &zone, physical_id, None, Some(old_row), sh)?;
        }
        ctx.update_delta_for_table(physical_id, -1, 1);
        Ok(())
    }
}

/// Which of Go's two renderings a duplicate entry takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DuplicateText {
    /// `batch_checker.go`'s `getKeysNeedCheckOneRow` (INSERT IGNORE, ON
    /// DUPLICATE KEY UPDATE, REPLACE): `dataToStrings` over a unique index's
    /// cut values, but over a common handle's uncut row values (only
    /// `buildHandleFromDatumRow`'s copies are cut).
    BatchChecker,
    /// The table layer's `addIndices` and `getDuplicateError` (UPDATE):
    /// `genIndexKeyStrs` over the key's values, cut by `TruncateIndexValues`.
    TableLayer,
}

/// Go `batch_checker.go`'s `dataToStrings`, joined as `GenKeyExistsErr`
/// joins it: a binary string, a BIT or a binary literal drops its trailing
/// `0x00` bytes (keeping one, binary strings only) and shows each
/// non-printable byte as `\xNN` (`util.FmtNonASCIIPrintableCharToHex`).
fn batch_check_key_text(values: impl Iterator<Item = impl std::borrow::Borrow<Datum>>) -> String {
    values
        .map(|value| {
            let value = value.borrow();
            let bytes: Option<(&[u8], bool)> = match value {
                Datum::Bytes(bytes) => Some((bytes, true)),
                Datum::String(text) if text.collation() == tidb_charset::Collation::Binary => {
                    Some((text.bytes(), true))
                }
                Datum::Bit(literal) | Datum::BinaryLiteral(literal) => {
                    Some((literal.as_bytes(), false))
                }
                _ => None,
            };
            let Some((mut bytes, trim_zeros)) = bytes else {
                return datum_text(value);
            };
            if trim_zeros {
                let kept = bytes
                    .iter()
                    .rposition(|byte| *byte != 0)
                    .map_or(0, |last| last + 1);
                bytes = if kept == 0 { &[0] } else { &bytes[..kept] };
            }
            fmt_non_ascii_printable_char_to_hex(bytes)
        })
        .collect::<Vec<_>>()
        .join("-")
}

/// Go `util.FmtNonASCIIPrintableCharToHex(str, len(str), true)`.
fn fmt_non_ascii_printable_char_to_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        if (0x20..=0x7e).contains(&byte) {
            out.push(byte as char);
        } else {
            out.push_str(&format!("\\x{byte:02X}"));
        }
    }
    out
}

/// The text a clustered-key duplicate reports: the key columns joined by `-`,
/// as Go's `ErrKeyExists` formats them. Every part goes through the one
/// [`datum_text`] renderer, so a composite key can never disagree with a
/// single-column one about how a value prints.
/// A partition route's failure as the write's error.
fn routing_error(error: crate::partition_routing::RoutingError) -> KvTableError {
    match error {
        crate::partition_routing::RoutingError::NoPartitionForValue(value) => {
            KvTableError::Mysql(tidb_terror::MysqlError::from_terror(
                &crate::table_errors::ERR_NO_PARTITION_FOR_GIVEN_VALUE
                    .gen_with_stack_by_args(&[value.into()]),
            ))
        }
        crate::partition_routing::RoutingError::ValueOverflowsBigint(value) => {
            KvTableError::Mysql(tidb_terror::MysqlError::from_terror(
                &tidb_datatype::types_errors::ERR_OVERFLOW.gen_with_stack(format!(
                    "constant {} overflows {}",
                    (value),
                    "bigint"
                )),
            ))
        }
        crate::partition_routing::RoutingError::Eval(error) => KvTableError::PartitionEval(error),
        crate::partition_routing::RoutingError::Conversion(error) => KvTableError::Decode(error),
    }
}

fn primary_duplicate_hint(
    table: &TableCommon,
    row: &[Datum],
    handle: &TableHandle,
) -> (Cow<'static, str>, Cow<'static, str>) {
    let value = if table.clustered() {
        clustered_key_text(table, row)
    } else {
        match handle {
            TableHandle::Int(value) => value.to_string(),
            TableHandle::Common(_) => unreachable!("a heap table has an integer handle"),
        }
    };
    (
        Cow::Owned(value),
        Cow::Owned(table.qualified_key("PRIMARY")),
    )
}

fn clustered_key_text(table: &TableCommon, row: &[Datum]) -> String {
    // Go reports the values the handle holds, so a prefix key column shows
    // only its leading part (`TruncateIndexValues`).
    let offsets = if table.pk_handle_offset.is_some() {
        table.pk_handle_offset.as_slice()
    } else {
        &table.common_handle_offsets
    };
    offsets
        .iter()
        .enumerate()
        .map(|(position, offset)| {
            let Some(value) = row.get(*offset) else {
                return String::new();
            };
            if table.pk_handle_offset.is_none() {
                if let (Some(length), Some(column)) = (
                    table.common_handle_prefix_lengths.get(position),
                    table.public_columns.get(*offset),
                ) {
                    let prefix = tidb_tablecodec::datum_with_prefix_len(
                        value,
                        *length,
                        &column.read().field_type,
                    );
                    return datum_text(prefix.as_ref());
                }
            }
            datum_text(value)
        })
        .collect::<Vec<_>>()
        .join("-")
}

/// How Go reports a value the modified column cannot hold.
///
/// A string that is not a number going into a numeric column is
/// `ErrTruncatedWrongValue` naming the numeric domain (Go converts through
/// `StrToFloat`, hence "DOUBLE"); anything else -- a string too long for the
/// new width, an out-of-range number -- is `ErrTruncatedWrongValueForField`
/// naming the column.
pub fn convert_failure(column: &str, target: &FieldType, value: &Datum) -> KvTableError {
    let text = datum_text(value);
    let source_is_string = matches!(value, Datum::Bytes(_) | Datum::String(_));
    let numeric_target = matches!(
        target.eval_type(),
        tidb_datatype::EvalType::Int
            | tidb_datatype::EvalType::Real
            | tidb_datatype::EvalType::Decimal
    );
    if source_is_string && numeric_target {
        return KvTableError::Mysql(tidb_terror::MysqlError::from_terror(
            &tidb_datatype::types_errors::ERR_TRUNCATED_WRONG_VAL
                .gen_with_stack_by_args(&["DOUBLE".into(), text.into()]),
        ));
    }
    KvTableError::Mysql(tidb_terror::MysqlError::from_terror(
        &tidb_datatype::types_errors::ERR_TRUNCATED.gen_with_stack(format!(
            "Data truncated for column '{}', value is '{}'",
            (column.to_owned()),
            (text)
        )),
    ))
}

/// A datum as MySQL prints it inside an error message.
pub fn datum_text(value: &Datum) -> String {
    match value {
        Datum::Int(value) => value.to_string(),
        Datum::UInt(value) => value.to_string(),
        // Go formats a FLOAT with 32-bit precision, so the shortest text that
        // round-trips as an f32 -- not the f64 widening of it.
        Datum::Float32(value) => value.to_string(),
        Datum::Real(value) => value.to_string(),
        Datum::Bytes(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        Datum::String(text) => String::from_utf8_lossy(text.bytes()).into_owned(),
        Datum::Decimal(value) => value.to_string(),
        Datum::Time(value) => value.to_string(),
        Datum::Duration(value) => value.to_string(),
        Datum::Enum(value, _) => value.to_string(),
        Datum::Set(value, _) => value.to_string(),
        // Go's `Datum.ToString` reaches `BinaryLiteral.ToString()`, which is
        // `string(b)` -- the RAW BYTES. It is deliberately not the `String()`
        // form (`0x...`) that this type's `Display` renders.
        Datum::Bit(value) | Datum::BinaryLiteral(value) => {
            String::from_utf8_lossy(value.as_bytes()).into_owned()
        }
        Datum::Json(value) => value.to_string(),
        Datum::VectorFloat32(value) => value.to_string(),
        // Go's `KindNull` arm is the empty string; the remaining kinds are
        // its `default` error arm, which no stored column value reaches.
        Datum::Null => String::new(),
        other => format!("{other:?}"),
    }
}

/// The value a NULL takes when a column is rewritten to `TIMESTAMP NOT NULL`.
///
/// Go `updateColumnWorker.getRowRecord` substitutes the CURRENT TIMESTAMP
/// before it casts, guarded on exactly three things: the old value is NULL,
/// the new type is `mysql.TypeTimestamp`, and the new column carries
/// `NotNullFlag`. A `DATETIME NOT NULL` is deliberately not included, and
/// still refuses the NULL.
///
/// The clock is the STATEMENT's, so every row of one reorg takes the same
/// instant even across a second boundary -- Go reads it through
/// `GetTimeCurrentTimestamp(ctx.GetEvalCtx(), ...)` for the same reason.
pub fn null_timestamp_substitute(
    field_type: &tidb_datatype::FieldType,
    ctx: &dyn tidb_tblctx::MutateContext,
) -> Option<Datum> {
    if field_type.code() != tidb_datatype::FieldTypeCode::Timestamp
        || field_type.flags() & NOT_NULL_FLAG == 0
    {
        return None;
    }
    let now = crate::column_default::on_update_current_timestamp("", field_type).ok()?;
    crate::column_default::evaluate(
        &now,
        field_type,
        tidb_model::column::COLUMN_INFO_VERSION2,
        ctx.write_conversion_flags(),
        ctx,
        tidb_chunk::row::Row::empty(),
    )
    .ok()
}

/// The PRIMARY index whose columns are the common row handle.
///
/// TiDB exposes this metadata as an index for range building and statistics,
/// but physically reads its ranges from the table's `_r<common_handle>`
/// record keys. It is therefore a table path, not a secondary-index path.
pub fn common_handle_primary(table: &TableCommon) -> Option<&Index> {
    table
        .plan_indexes()
        .find(|index| index.read().primary && index.column_offsets == table.common_handle_offsets())
}

/// The clustered PRIMARY's index METADATA, whether or not the catalog stores
/// it as a [`Index`].
///
/// Go's `TableInfo.Indices` always carries the clustered primary `IndexInfo`
/// (`Primary: true`), and `deriveCommonHandleTablePathStats` builds the table
/// path's ranges from it. This tier's `CREATE TABLE` stores no `Index` for
/// a clustered key -- the record key itself enforces it, and a stored index
/// would be physically maintained as a duplicate -- so the same metadata is
/// synthesized here from the handle offsets. Prefix lengths are carried
/// alongside those offsets in the table metadata. Id `0` collides with
/// no stored index (the DDL allocates from 1), so a statistics lookup under
/// it misses and the estimate is the pseudo one -- exactly what Go computes
/// for an unanalyzed primary.
///
/// The tables that DO store a PRIMARY `Index` (test scaffolding injects one
/// for statistics) keep using it, its id and its declared parts.
pub fn clustered_primary_metadata(table: &TableCommon) -> Option<std::borrow::Cow<'_, Index>> {
    if table.common_handle_offsets().is_empty() {
        return None;
    }
    if let Some(index) = common_handle_primary(table) {
        return Some(std::borrow::Cow::Borrowed(index));
    }
    // Go's clustered table lists its PRIMARY KEY in `TableInfo.Indices`.
    let primary = table.meta().read().get_primary_key()?;
    Some(std::borrow::Cow::Owned(Index {
        info: primary,
        column_offsets: table.common_handle_offsets().to_vec(),
        clustered_primary: false,
    }))
}

/// Go `GetHypoIndexTableInfo` + `TableFromMeta` (c09f6278deb): `table` with
/// the hidden columns of `hypo`'s expression indexes on it, or `None` when
/// none is needed. Readers that render the table as an EXPLAIN plans it
/// (`SHOW CREATE TABLE`, EXPLAIN's access objects) use it in its place.
#[must_use]
pub fn hypo_table(
    hypo: &tidb_variable::hypo_index::HypoIndexes,
    database: &str,
    table: &TableCommon,
) -> Option<TableCommon> {
    let (info, _) = hypo.table_info_for(database, &table.meta().read());
    crate::table_from_meta::table_from_meta(
        &info?,
        &crate::table_from_meta::AutoIdSource::Unavailable,
    )
    .ok()
}

/// `hypo`'s indexes for `table` (Go `GetHypoIndexTableInfo`'s indexes)
/// resolved against the columns of the table EXPLAIN plans -- `table`, or
/// [`hypo_table`] when an expression index adds hidden columns. An index
/// naming a column the table no longer has is left out.
#[must_use]
pub fn hypo_kv_indexes(
    hypo: &tidb_variable::hypo_index::HypoIndexes,
    database: &str,
    table: &TableCommon,
) -> Vec<Index> {
    let (info, indexes) = hypo.table_info_for(database, &table.meta().read());
    let hypo_table = info.and_then(|info| {
        crate::table_from_meta::table_from_meta(
            &info,
            &crate::table_from_meta::AutoIdSource::Unavailable,
        )
        .ok()
    });
    let columns = hypo_table.as_ref().unwrap_or(table).deletable_columns();
    indexes
        .into_iter()
        .filter_map(|index| {
            crate::table_from_meta::kv_index(&tidb_model::GoShared::new(index), columns).ok()
        })
        .collect()
}

/// A column built with its generation alone (a test fixture) records it as
/// Go's `ColumnInfo` holds it: `GeneratedExprString`, `GeneratedStored` and
/// the dependency names. A loaded column already carries them.
fn sync_fixture_generation(
    info: &mut tidb_model::ColumnInfo,
    generated: Option<&crate::generated_column::GeneratedColumn>,
) {
    let Some(generated) = generated else {
        return;
    };
    if !info.generated_expr_string.is_empty() {
        return;
    }
    info.generated_expr_string = generated.expr_text.clone();
    info.generated_stored = generated.stored;
    for dependency in &generated.dependencies {
        info.dependences.insert(dependency.go_to_lower());
    }
}

/// Go `removeRowData`'s record assertion, which `removeRecordForceAssertNotExist`
/// forces wrong on a client connection ("Assert the key doesn't exist while
/// it actually exists").
fn remove_record_assertion(ctx: &dyn tidb_exprctx::Columns) -> tidb_kv::AssertionOp {
    if tidb_failpoint::eval(
        "github.com/pingcap/tidb/pkg/table/tables/removeRecordForceAssertNotExist",
    )
    .is_some()
        && ctx.connection_id().is_some_and(|id| id != 0)
    {
        tidb_kv::AssertionOp::AssertNotExist
    } else {
        tidb_kv::AssertionOp::AssertExist
    }
}
