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

//! Go `pkg/planner/core/operator/logicalop/logical_datasource.go`:
//! `DataSource`, the leaf that reads one (physical) table.
//!
//! SEED of `pkg/planner/core`. The access paths are
//! `tidb_planner_util::path`'s, enumerated into
//! [`DataSource::all_possible_access_paths`] and derived into
//! [`DataSource::possible_access_paths`].
//!
//! # Narrowings, by name
//!
//! * `Table table.Table`, `TableInfo *model.TableInfo`, `Columns
//!   []*model.ColumnInfo`, `IS infoschema.InfoSchema`, `StatisticTable
//!   *statistics.Table`, `TblColHists *statistics.HistColl`,
//!   `SampleInfo *tablesampler.TableSampleInfo`. The catalogue and statistics
//!   handles are not transcreated into this crate. What the ported bodies
//!   actually READ off them is kept as explicit fields: the table id, the
//!   names, the partition definition, `pk_is_handle`, and the per-column
//!   metadata in [`DataSourceColumn`].
//! * The pruning rule reads resolved FORCE facts and query-block-matched
//!   `IndexMergeHints` from this leaf instead of re-reading syntax.
//! * `HandleCols util.HandleCols` is an interface over an int handle or a
//!   common handle. [`tidb_planner_util::handle_cols`] already models both identities;
//!   this operator holds the handle COLUMNS, which is what the ported bodies
//!   need, plus [`DataSource::handle_is_int`].

#[cfg(test)]
use tidb_datatype::Datum;
#[cfg(test)]
use tidb_charset::Collation;
#[cfg(test)]
use tidb_planner_property::stats_info::HistCollExt as _;
use tidb_expr::column::Column;
use tidb_expr::expr_util::normal_form::split_cnf_items;
use tidb_expr::expression::{CorrelatedColumn, Expression};
use tidb_expr::column_resolver::ColumnResolver;
use tidb_expr::schema::Schema;
use tidb_expr::simple_expr::{
    columns_of, extract_cor_columns, parse_simple_expr, BuildOptions,
};

use crate::schema_producer;
use crate::BaseLogicalPlan;
use tidb_planner_core_base::PossiblePropertiesInfo;
use tidb_planner_property::stats_info::StatsInfo;

/// Go `model.ExtraHandleID`: the id of the implicit `_tidb_rowid` column.
pub const EXTRA_HANDLE_ID: i64 = -1;

/// Go `DataSource.Columns`' element: the table's shared `*model.ColumnInfo`.
pub type DataSourceColumn = tidb_model::GoShared<tidb_model::ColumnInfo>;

/// Go `h.HintedIndex` fields consumed by partition processing and index-merge
/// path pruning.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct DataSourceIndexMergeHint {
    /// Go `IndexHint.IndexNames`.
    pub index_names: Vec<String>,
    /// Go `HintedIndex.Partitions`.
    pub partitions: Vec<String>,
    /// Go `Restore2IndexHint(HintIndexMerge, hint)`, used in warnings.
    pub restored: String,
}

/// Go `h.HintedIndex` fields used by ordinary path resolution and static
/// partition processing.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DataSourceIndexHint {
    /// Go `IndexHint.HintType`.
    pub kind: tidb_ast::IndexHintKind,
    /// Go `IndexHint.IndexNames`.
    pub index_names: Vec<String>,
    /// Go `HintedIndex.Partitions`.
    pub partitions: Vec<String>,
    /// Go `HintedIndex.PushDownLookUp`.
    pub push_down_lookup: bool,
    /// Whether the hint is `ORDER_INDEX`.
    pub force_keep_order: bool,
    /// Whether the hint is `NO_ORDER_INDEX`.
    pub force_no_keep_order: bool,
    /// Go `Restore2IndexHint(HintedIndex.HintTypeString(), hint)`.
    pub restored: String,
}

/// One entry of Go's `PossibleAccessPaths` after derivation. Go's list holds
/// pointers: an ordinary path is the same object `AllPossibleAccessPaths`
/// holds, an index-merge path one only this list holds.
#[derive(Clone, Debug)]
pub enum PossibleAccessPath {
    /// The `AllPossibleAccessPaths` entry at this position.
    Shared(usize),
    /// An index-merge path `generateIndexMergePath` added.
    IndexMerge(tidb_planner_util::path::SharedAccessPath),
}

/// Go `logicalop.FTSPushDown`: the full-text search a scan of this table
/// runs.
#[derive(Clone, Debug)]
pub struct FtsPushDown {
    /// Go `IndexInfo`.
    pub index_info: tidb_model::GoShared<tidb_model::IndexInfo>,
    /// Go `QueryInfo`.
    pub query_info: tidb_proto::tipb::FtsQueryInfo,
}

/// `ds.TableInfo.Indices`, listed once and shared: a clone copies a pointer.
#[derive(Clone, Debug, Default)]
pub struct TableIndices(std::sync::Arc<[tidb_model::GoShared<tidb_model::IndexInfo>]>);

impl std::ops::Deref for TableIndices {
    type Target = [tidb_model::GoShared<tidb_model::IndexInfo>];

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<'a> IntoIterator for &'a TableIndices {
    type Item = &'a tidb_model::GoShared<tidb_model::IndexInfo>;
    type IntoIter = std::slice::Iter<'a, tidb_model::GoShared<tidb_model::IndexInfo>>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl IntoIterator for TableIndices {
    type Item = tidb_model::GoShared<tidb_model::IndexInfo>;
    type IntoIter = TableIndicesIter;

    fn into_iter(self) -> Self::IntoIter {
        TableIndicesIter { indices: self, next: 0 }
    }
}

/// [`TableIndices`]' owning iterator: yields handle clones (pointer copies).
pub struct TableIndicesIter {
    indices: TableIndices,
    next: usize,
}

impl Iterator for TableIndicesIter {
    type Item = tidb_model::GoShared<tidb_model::IndexInfo>;

    fn next(&mut self) -> Option<Self::Item> {
        let item = self.indices.0.get(self.next)?.clone();
        self.next += 1;
        Some(item)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = self.indices.0.len() - self.next;
        (remaining, Some(remaining))
    }
}

impl ExactSizeIterator for TableIndicesIter {}

/// The per-`DataSource` cache behind [`DataSource::table_indices`]: the
/// `TableInfo` handle it was listed from, and the list.
#[derive(Debug, Default)]
pub struct TableIndicesCache(std::sync::Mutex<Option<(tidb_model::GoShared<tidb_model::TableInfo>, TableIndices)>>);

impl Clone for TableIndicesCache {
    fn clone(&self) -> Self {
        let cached = self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
        Self(std::sync::Mutex::new(cached))
    }
}

/// Go `logicalop.DataSource` (`logical_datasource.go:58`).
#[derive(Clone, Debug, Default)]
pub struct DataSource {
    /// The shared logical base.
    pub base: BaseLogicalPlan,
    /// Go `DataSource.TableInfo`: the table's shared `*model.TableInfo`.
    pub table_info: Option<tidb_model::GoShared<tidb_model::TableInfo>>,
    /// [`Self::table_indices`], listed once per `table_info` handle (public
    /// only so struct-update literals compile; read it through the method).
    #[doc(hidden)]
    pub table_indices_cache: TableIndicesCache,
    /// Go `DataSource.Table`: the stored table, whose partition expression
    /// (`PartitionedTable.PartitionExpr`) the partition processor prunes by.
    pub table: Option<std::sync::Arc<tidb_table::tables::TableCommon>>,
    /// Go `TableAsName`: the `AS` alias, when the query gave one.
    pub table_as_name: Option<tidb_ast::Name>,
    /// Go `DBName`.
    pub db_name: tidb_ast::Name,
    /// Go `PhysicalTableID`: the partition's id, or the table's.
    pub physical_table_id: i64,
    /// Go `SampleInfo`.
    pub sample_info: Option<tidb_planner_tablesampler::TableSampleInfo>,
    /// Go `PartitionDefIdx`: which partition definition this reads.
    pub partition_def_idx: Option<usize>,
    /// Go `PartitionNames`: an explicit `PARTITION (p, ...)` restriction.
    pub partition_names: Vec<String>,
    /// Go `PhysPlanPartInfo` after dynamic partition pruning, retained so
    /// reader access objects report the partitions selected by the same
    /// predicates used for execution.
    pub dynamic_partition_access: Option<tidb_planner_core_access::DynamicPartitionAccessObject>,
    /// Go `Columns`, in schema order.
    pub columns: tidb_hack::shared::Shared<Vec<DataSourceColumn>>,
    /// Go `TblCols`: the original table columns before logical pruning.
    /// Physical table-scan costing uses this complete row width even when
    /// the scan only returns a narrow projected schema.
    pub table_columns: std::sync::Arc<Vec<Column>>,
    /// Go `FtsPushDown`.
    pub fts_push_down: Option<FtsPushDown>,
    /// Go `PushedDownConds`: the conditions the storage layer will evaluate.
    pub pushed_down_conds: tidb_expr::expression::SharedConditions,
    /// Go `AllConds`: every condition on this table, pushed down or not.
    pub all_conds: tidb_expr::expression::SharedConditions,
    /// Go `AllPossibleAccessPaths`: `getPossibleAccessPaths`' answer, grown
    /// in place by plan building and statistics derivation. Go's
    /// `PossibleAccessPaths` equals it until derivation prunes it by the
    /// heuristics and adds the index-merge paths
    /// ([`Self::possible_access_paths`]).
    pub all_possible_access_paths: Vec<tidb_planner_util::path::SharedAccessPath>,
    /// The unfiltered public paths from which static partition children rerun
    /// Go `getPossibleAccessPaths` after partition-scoped hint selection.
    pub public_enumerated_paths: Vec<tidb_planner_util::path::SharedAccessPath>,
    /// Go `AstIndexHints`: table-syntax hints, which apply to every child.
    pub ast_index_hints: Vec<tidb_ast::IndexHint>,
    /// Go `IndexHints`: comment-style hints matched to this DataSource.
    pub index_hints: Vec<DataSourceIndexHint>,
    /// Latest-schema public index IDs used by `ExtractFD` for a connected
    /// `FOR UPDATE` read when the domain schema changed.
    pub fd_latest_public_index_ids: Option<std::collections::BTreeSet<i64>>,
    /// Go `DataSource.ExtractFD` returns the PK-only set when its latest-index
    /// lookup fails.
    pub fd_latest_index_lookup_failed: bool,
    /// Go `ds.Table.Type().IsClusterTable()`: the scan reads the TiDB store.
    pub is_cluster_table: bool,
    /// Go `HandleCols`' columns; empty when the table has no usable handle.
    pub handle_cols: Vec<Column>,
    /// Whether Go's `HandleCols.IsInt()` holds.
    pub handle_is_int: bool,
    /// Go `CommonHandleCols`.
    pub common_handle_cols: Vec<Column>,
    /// Go `CommonHandleLens`.
    pub common_handle_lens: Vec<i64>,
    /// Go `PreferStoreType`: the resolved `READ_FROM_STORAGE` decision.
    pub prefer_store_type: i32,
    /// Go `PreferPartitions`, keyed by `h.PreferTiKV` / `h.PreferTiFlash`.
    pub prefer_partitions: std::collections::BTreeMap<i32, Vec<String>>,
    /// Go `IsForUpdateRead`.
    pub is_for_update_read: bool,
    /// Whether Go's `Columns` holds a non-public column: an UPDATE / DELETE
    /// source reads `WritableCols()` / `DeletableCols()`, which the Rust read
    /// (public columns only) leaves out.
    pub dml_reads_non_public_columns: bool,
    /// Go `ContainExprPrefixUk`: a `tidb_shard()` prefix unique key exists, so
    /// its generated column must never be pruned.
    pub contain_expr_prefix_uk: bool,
    /// Go `ColsRequiringFullLen`; None means column pruning has not run.
    /// Some(empty) means no parent requires a full column value.
    pub cols_requiring_full_len: Option<Vec<Column>>,
    /// Go `PartialIndexParentSchema` (15c040c615d): set after logical
    /// pruning for the direct consumers that resolve their inputs by column
    /// ID (Projection, Aggregation, Join, TopN, Limit).
    pub partial_index_parent_schema: Option<std::sync::Arc<Schema>>,
    /// Go `AccessPathMinSelectivity`.
    pub access_path_min_selectivity: f64,
    /// Go `AskedColumnGroup`.
    pub asked_column_group: Vec<Vec<Column>>,
    /// Go `InterestingColumns`.
    pub interesting_columns: Vec<Column>,
    /// Go `forceNoIndexLookUpPushDown`, set by a matching
    /// `NO_INDEX_LOOKUP_PUSHDOWN` hint before paths are enumerated.
    pub force_no_index_lookup_push_down: bool,
    /// Go `IndexMergeHints`. An empty `index_names` list is a general
    /// `USE_INDEX_MERGE(table)` hint; `partitions` scopes it per static child.
    pub index_merge_hints: Vec<DataSourceIndexMergeHint>,
    /// Go `SkipScanHint`: the lowercase index name of the bound `SKIP_SCAN`
    /// hint, or empty.
    pub skip_scan_hint: String,
    /// Go `NoSkipScan`: `NO_SKIP_SCAN(t)` keeps every access path of this
    /// source from a skip scan.
    pub no_skip_scan: bool,
    /// Go `NoSkipScanIndexes`: `NO_SKIP_SCAN(t, idx, ...)`'s indexes.
    pub no_skip_scan_indexes: Vec<String>,
    /// Go `TiFlashLMFilterColumnIDs`: the sorted unique ids of the columns
    /// `TIFLASH_LM_FILTER` forces as late-materialization filter columns.
    pub tiflash_lm_filter_column_ids: Vec<i64>,
    /// Go `TableStats`: the table-level profile before any filtering.
    pub table_stats: Option<tidb_hack::shared::Shared<StatsInfo>>,
    /// Go `TblColHists` (`StatisticTable.ID2UniqueID(TblCols)`): every
    /// table column's statistics, which the scans price their rows by.
    pub tbl_col_hists: Option<std::sync::Arc<tidb_stats::table::TableColHists>>,
    /// Go `PossibleAccessPaths` after statistics derivation: the paths
    /// `derivePathStatsAndTryHeuristics` kept plus the index-merge paths
    /// `generateIndexMergePath` adds, which
    /// physical search consumes; read through
    /// [`Self::possible_paths`]. None until derived.
    pub possible_access_paths: Option<Vec<PossibleAccessPath>>,
    /// Go `StatisticTable`: the table's statistics `initStats` attached, if
    /// any (None is Go's pseudo table).
    pub statistic_table: Option<std::sync::Arc<tidb_stats::Table>>,
    /// Go `UsedHypoTiFlashReplicas(SessionVars, DBName, TableInfo)`: the
    /// session's hypothetical TiFlash replica for this table, resolved where
    /// the source is built (a `DataSource` holds no session).
    pub used_hypo_tiflash_replica: bool,
}


/// The inputs `getTableScanPenalty` reads off the scan and the session.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct TableScanPenaltyInput {
    /// Whether the scan carries `RangeInfo` (an index-join probe range).
    pub has_range_info: bool,
    /// Whether the table's histogram collection is pseudo.
    pub pseudo_stats: bool,
    /// `GetAnalyzeRowCount()` truncated to an integer, as Go does.
    pub analyze_row_count: i64,
    /// The table's modify count.
    pub modify_count: i64,
    /// Whether partition pruning conditions exist (a partition-level scan).
    pub has_partition_scan: bool,
    /// Go `getPlanCostVer24PhysicalTableScan`'s `unsignedIntHandle` (an
    /// unsigned integer primary key is the handle), which
    /// `ranger.HasFullRange` reads: such a table's full range starts at 0.
    pub unsigned_int_handle: bool,
}

impl DataSource {
    /// Go `ruleutil.CheckIndexCanBeKey` plus the public-index walk in
    /// `DataSource.BuildKeyInfo`. The source column list is pruned in lockstep
    /// with `self_schema`, so matching by column name also rejects a key whose
    /// column no longer appears in this plan.
    #[must_use]
    pub fn index_keys(&self, self_schema: &Schema) -> (Vec<Vec<Column>>, Vec<Vec<Column>>) {
        let mut strong = Vec::new();
        let mut nullable = Vec::new();
        for index in &self.table_indices() {
            if !index.read().unique || !index.read().is_public() || index.read().has_condition() {
                continue;
            }
            if self
                .fd_latest_public_index_ids
                .as_ref()
                .is_some_and(|indexes| !indexes.contains(&index.read().id))
            {
                continue;
            }
            let (nullable_key, strong_key) = tidb_planner_core_rule_util::check_index_can_be_key(
                index,
                &self.columns,
                self_schema,
            );
            if let Some(key) = strong_key {
                strong.push(key);
            } else if let Some(key) = nullable_key {
                nullable.push(key);
            }
        }
        (strong, nullable)
    }

    /// Go `plancodec.TypeTableScan`, as `DataSource.Init` sets it.
    pub const TYPE: &'static str = "DataSource";

    /// Resolves an index column after logical column pruning. SessionExtendedInfoSchema index
    /// offsets address the original table column list, while `columns` and
    /// the logical schema are pruned together; the column name is the stable
    /// identity between those two layouts.
    #[must_use]
    pub fn schema_column_for_index_column(
        &self,
        index_column: &tidb_model::IndexColumn,
    ) -> Option<&Column> {
        let position = self
            .columns
            .iter()
            .position(|column| tidb_mysql::lowercase_equal(column.read().name.original(), index_column.name.original()))?;
        self.base.base.schema()?.columns.get(position)
    }

    /// Go `IndexInfo2FullCols(ds.Columns, ds.Schema().Columns, index)`: every
    /// index column with its length, `None` where pruning dropped it, a
    /// column the index holds a prefix of flagged `IsPrefix`.
    #[must_use]
    pub fn index_info_2_full_cols(
        &self,
        index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    ) -> Vec<Option<(Column, i64)>> {
        let schema_columns = self.base.base.schema().map_or(&[][..], |schema| &schema.columns[..]);
        tidb_planner_util::column::index_info_2_full_cols(&self.columns, schema_columns, &index.read())
    }

    /// The first path over index `id` -- a secondary index's own path, or a
    /// clustered table's TiKV path for its PRIMARY index -- whose fields Go
    /// grows in place.
    #[must_use]
    pub fn path_by_index_id(&self, id: i64) -> Option<&tidb_planner_util::path::AccessPath> {
        self.all_possible_access_paths
            .iter()
            .find(|path| path.index.as_ref().is_some_and(|index| index.read().id == id))
            .map(|path| &**path)
    }

    /// Go `TableInfo.GetPartitionInfo().Definitions[i].ID`.
    #[must_use]
    pub fn partition_definition_ids(&self) -> Vec<i64> {
        self.partition_definitions(|definition| definition.id)
    }

    /// Go `TableInfo.GetPartitionInfo().Definitions[i].Name.O`.
    #[must_use]
    pub fn partition_definition_names(&self) -> Vec<String> {
        self.partition_definitions(|definition| definition.name.original().to_owned())
    }

    fn partition_definitions<U>(&self, map: impl FnMut(&tidb_model::PartitionDefinition) -> U) -> Vec<U> {
        self.table_info
            .as_ref()
            .and_then(|info| info.read().get_partition_info())
            .map(|partition| partition.read().definitions.map_visible(map))
            .unwrap_or_default()
    }

    /// Sets the partition definitions' ids on a copy of `TableInfo` (fixtures).
    pub fn set_partition_definition_ids(&mut self, ids: Vec<i64>) {
        self.update_partition_definitions(ids.len(), |definition, position| definition.id = ids[position]);
    }

    /// Sets the partition definitions' names on a copy of `TableInfo` (fixtures).
    pub fn set_partition_definition_names(&mut self, names: Vec<String>) {
        self.update_partition_definitions(names.len(), |definition, position| {
            definition.name = tidb_ast::CiString::new(names[position].clone());
        });
    }

    fn update_partition_definitions(
        &mut self,
        len: usize,
        mut update: impl FnMut(&mut tidb_model::PartitionDefinition, usize),
    ) {
        self.update_table_info(|info| {
            let mut partition = info
                .partition
                .as_ref()
                .map(|partition| partition.read().clone())
                .unwrap_or_default();
            let mut definitions = partition.definitions.snapshot();
            definitions.resize_with(len, Default::default);
            for (position, definition) in definitions.iter_mut().enumerate() {
                update(definition, position);
            }
            partition.definitions = definitions.into();
            partition.enable = true;
            info.partition = Some(tidb_model::GoShared::new(partition));
        });
    }

    /// The source table's Go `TableInfo.ID`.
    #[must_use]
    pub fn table_id(&self) -> i64 {
        self.table_info.as_ref().map_or(0, |info| info.read().id)
    }

    /// The source table's Go `TableInfo.Name.O`.
    #[must_use]
    pub fn table_name(&self) -> tidb_ast::Name {
        self.table_info
            .as_ref()
            .map_or_else(tidb_ast::Name::default, |info| info.read().name.original().into())
    }

    /// Sets `TableInfo.ID` on a copy.
    pub fn set_table_id(&mut self, id: i64) {
        self.update_table_info(|info| info.id = id);
    }

    /// Sets `TableInfo.Name` on a copy.
    pub fn set_table_name(&mut self, name: impl Into<String>) {
        let name = tidb_ast::CiString::new(name.into());
        self.update_table_info(|info| info.name = name);
    }

    /// The source table's Go `TableInfo.PKIsHandle`.
    #[must_use]
    pub fn pk_is_handle(&self) -> bool {
        self.table_info.as_ref().is_some_and(|info| info.read().pk_is_handle)
    }

    /// The source table's Go `TableInfo.IsCommonHandle`.
    #[must_use]
    pub fn is_common_handle(&self) -> bool {
        self.table_info.as_ref().is_some_and(|info| info.read().is_common_handle)
    }

    /// The source table's Go `TableInfo.CommonHandleVersion`.
    #[must_use]
    pub fn common_handle_version(&self) -> u16 {
        self.table_info.as_ref().map_or(0, |info| info.read().common_handle_version)
    }

    /// Go `TableInfo.TempTableType != model.TempTableNone`.
    #[must_use]
    pub fn is_temporary(&self) -> bool {
        self.table_info
            .as_ref()
            .is_some_and(|info| info.read().temp_table_type != tidb_model::TempTableType::NONE)
    }

    /// Go `TableInfo.TempTableType == model.TempTableLocal`.
    #[must_use]
    pub fn is_local_temporary(&self) -> bool {
        self.table_info
            .as_ref()
            .is_some_and(|info| info.read().temp_table_type == tidb_model::TempTableType::LOCAL)
    }

    /// Go `TableInfo.TableCacheStatusType != model.TableCacheStatusDisable`.
    #[must_use]
    pub fn is_cached(&self) -> bool {
        self.table_info.as_ref().is_some_and(|info| {
            info.read().table_cache_status_type != tidb_model::TableCacheStatusType::DISABLE
        })
    }

    /// Whether Go `TableInfo.Affinity` is non-nil.
    #[must_use]
    pub fn has_affinity(&self) -> bool {
        self.table_info.as_ref().is_some_and(|info| info.read().affinity.is_some())
    }

    /// Marks `TableInfo` temporary (GLOBAL unless already LOCAL), or not, on
    /// a copy.
    pub fn set_is_temporary(&mut self, value: bool) {
        self.update_table_info(|info| {
            if !value {
                info.temp_table_type = tidb_model::TempTableType::NONE;
            } else if info.temp_table_type == tidb_model::TempTableType::NONE {
                info.temp_table_type = tidb_model::TempTableType::GLOBAL;
            }
        });
    }

    /// Marks `TableInfo` a LOCAL temporary table, or a GLOBAL one when it was
    /// LOCAL, on a copy.
    pub fn set_is_local_temporary(&mut self, value: bool) {
        self.update_table_info(|info| {
            if value {
                info.temp_table_type = tidb_model::TempTableType::LOCAL;
            } else if info.temp_table_type == tidb_model::TempTableType::LOCAL {
                info.temp_table_type = tidb_model::TempTableType::GLOBAL;
            }
        });
    }

    /// Sets `TableInfo.TableCacheStatusType` enabled or disabled, on a copy.
    pub fn set_is_cached(&mut self, value: bool) {
        self.update_table_info(|info| {
            info.table_cache_status_type = if value {
                tidb_model::TableCacheStatusType::ENABLE
            } else {
                tidb_model::TableCacheStatusType::DISABLE
            };
        });
    }

    /// Gives `TableInfo` an `Affinity`, or clears it, on a copy.
    pub fn set_has_affinity(&mut self, value: bool) {
        self.update_table_info(|info| {
            info.affinity = value.then(|| tidb_model::GoShared::new(tidb_model::TableAffinityInfo::default()));
        });
    }

    /// Sets `TableInfo.PKIsHandle` on a copy (see [`Self::update_table_info`]).
    pub fn set_pk_is_handle(&mut self, value: bool) {
        self.update_table_info(|info| info.pk_is_handle = value);
    }

    /// Sets `TableInfo.IsCommonHandle` on a copy.
    pub fn set_is_common_handle(&mut self, value: bool) {
        self.update_table_info(|info| info.is_common_handle = value);
    }

    /// Sets `TableInfo.CommonHandleVersion` on a copy.
    pub fn set_common_handle_version(&mut self, value: u16) {
        self.update_table_info(|info| info.common_handle_version = value);
    }

    /// Points `TableInfo` at an updated copy, for a fixture or a synthesized
    /// table: the shared `TableInfo` other occurrences hold is never written
    /// through.
    pub fn update_table_info(&mut self, update: impl FnOnce(&mut tidb_model::TableInfo)) {
        let mut info = self
            .table_info
            .as_ref()
            .map(|info| info.read().clone())
            .unwrap_or_default();
        update(&mut info);
        self.table_info = Some(tidb_model::GoShared::new(info));
    }

    /// Go `PossibleAccessPaths` after derivation, each entry the live path:
    /// an ordinary one is the very `AllPossibleAccessPaths` entry, as Go's
    /// two lists share pointers. None until derived.
    #[must_use]
    pub fn possible_paths(&self) -> Option<impl ExactSizeIterator<Item = &tidb_planner_util::path::AccessPath> + Clone> {
        let paths = self.possible_access_paths.as_ref()?;
        Some(paths.iter().map(|path| match path {
            PossibleAccessPath::Shared(position) => &*self.all_possible_access_paths[*position],
            PossibleAccessPath::IndexMerge(path) => &**path,
        }))
    }

    /// [`Self::possible_paths_or_all`] without collecting it.
    pub fn possible_paths_or_all_iter(&self) -> impl Iterator<Item = &tidb_planner_util::path::AccessPath> {
        let derived = self.possible_paths();
        let all = derived.is_none().then(|| self.all_possible_access_paths.iter().map(|path| &**path));
        derived.into_iter().flatten().chain(all.into_iter().flatten())
    }

    /// Go `PossibleAccessPaths` at any stage: the derived list once
    /// statistics derivation has set it, otherwise `AllPossibleAccessPaths`,
    /// which Go's list equals until `derivePathStatsAndTryHeuristics` prunes
    /// it.
    #[must_use]
    pub fn possible_paths_or_all(&self) -> Vec<&tidb_planner_util::path::AccessPath> {
        self.possible_paths_or_all_iter().collect()
    }

    /// Go `ds.TableInfo.Indices`.
    #[must_use]
    pub fn table_indices(&self) -> TableIndices {
        let Some(info) = self.table_info.as_ref() else {
            return TableIndices::default();
        };
        // Keyed by the `TableInfo` handle: a reassigned `table_info` (a
        // partition or fixture swap) lists its own indexes.
        // The cache holds the handle it listed, so identity is exact (a
        // freed handle's address cannot be reused while cached).
        let mut cached = self.table_indices_cache.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        match cached.as_ref() {
            Some((listed, indices)) if listed.ptr_eq(info) => indices.clone(),
            _ => {
                let indices = TableIndices(info.read().indices.iter_deref().collect());
                *cached = Some((info.clone(), indices.clone()));
                indices
            }
        }
    }

    /// Points `ds.TableInfo` at a copy whose `Indices` are `indexes`, for a
    /// fixture without a catalog. The shared `TableInfo` is never written
    /// through: other occurrences keep theirs.
    pub fn set_table_indices(&mut self, indexes: Vec<tidb_model::GoShared<tidb_model::IndexInfo>>) {
        let mut info = self
            .table_info
            .as_ref()
            .map(|info| info.read().clone())
            .unwrap_or_default();
        info.indices =
            tidb_model::GoSharedPointerSlice::from_handles(indexes.into_iter().map(Some).collect());
        self.table_info = Some(tidb_model::GoShared::new(info));
    }

    /// Go `ds.StatisticTable.ColAndIdxExistenceMap.HasAnalyzed(id, true)`,
    /// independent of payload eviction.
    #[must_use]
    pub fn index_has_analyzed(&self, id: i64) -> bool {
        self.has_analyzed(id, true)
    }

    /// Go `ds.StatisticTable.ColAndIdxExistenceMap.HasAnalyzed(id, false)`.
    #[must_use]
    pub fn column_has_analyzed(&self, id: i64) -> bool {
        self.has_analyzed(id, false)
    }

    fn has_analyzed(&self, id: i64, is_index: bool) -> bool {
        self.statistic_table
            .as_ref()
            .and_then(|table| table.existence_map.as_ref())
            .is_some_and(|map| {
                map.read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .has_analyzed(id, is_index)
            })
    }

    /// What `getTableScanPenalty` reads off a scan of this source: Go's
    /// `TblColHists` (from `StatisticTable`; None is the pseudo table) and the
    /// `unsignedIntHandle` of `Table.PKIsHandle`. The scan's own `RangeInfo`
    /// and `PlanPartInfo` facts are filled where the scan is built.
    #[must_use]
    pub fn table_scan_penalty_input(&self) -> TableScanPenaltyInput {
        let hist = self.statistic_table.as_ref().map(|table| &table.hist_coll);
        TableScanPenaltyInput {
            has_range_info: false,
            pseudo_stats: hist.is_none_or(|hist| hist.pseudo),
            analyze_row_count: hist.map_or(-1, |hist| hist.analyze_row_count() as i64),
            modify_count: hist.map_or(0, |hist| hist.modify_count),
            has_partition_scan: false,
            unsigned_int_handle: self.handle_is_int
                && self
                    .handle_cols
                    .first()
                    .and_then(|column| column.ret_type.as_deref())
                    .is_some_and(tidb_datatype::FieldType::is_unsigned),
        }
    }

    /// The TiKV table path (Go `IsTiKVTablePath`).
    #[must_use]
    pub fn tikv_table_path(&self) -> Option<&tidb_planner_util::path::AccessPath> {
        self.all_possible_access_paths.iter().map(|path| &**path).find(|path| path.is_tikv_table_path())
    }

    /// [`Self::path_by_index_id`], for updating the path in place.
    pub fn path_by_index_id_mut(
        &mut self,
        id: i64,
    ) -> Option<&mut tidb_planner_util::path::AccessPath> {
        self.all_possible_access_paths
            .iter_mut()
            .find(|path| path.index.as_ref().is_some_and(|index| index.read().id == id))
            .map(|path| &mut **path)
    }

    /// Fills the path at `position` in place from the source's other fields,
    /// as Go's derivation writes through its `*AccessPath`. `fill` sees the
    /// source without its paths.
    pub fn derive_access_path<E>(
        &mut self,
        position: usize,
        fill: impl FnOnce(&Self, &mut tidb_planner_util::path::AccessPath) -> Result<(), E>,
    ) -> Result<(), E> {
        let mut paths = std::mem::take(&mut self.all_possible_access_paths);
        let filled = fill(self, &mut paths[position]);
        self.all_possible_access_paths = paths;
        filled
    }

    /// Go plan building initializes full declared keys before pruning and
    /// statistics loading; ranger resolves the current schema again later.
    pub fn initialize_index_columns(&mut self) {
        for position in 0..self.all_possible_access_paths.len() {
            let path = &self.all_possible_access_paths[position];
            // Go: every path but an int-handle one (`!path.IsIntHandlePath`).
            let Some(index) = path.index.clone() else {
                continue;
            };
            let columns = self.index_info_2_full_cols(&index);
            // Go `buildDataSource` (`logical_plan_builder.go:5316`): only a
            // unique secondary index of more than one column whose first
            // column is a `tidb_shard()` generated column.
            let is_uk_shard_index_path =
                !path.is_table_path()
                    && columns
                        .first()
                        .and_then(Option::as_ref)
                        .is_some_and(|(column, _)| is_shard_column(column))
                    && index.read().columns.len() > 1
                    && index.read().unique;
            self.contain_expr_prefix_uk |= is_uk_shard_index_path;
            let path = &mut self.all_possible_access_paths[position];
            path.full_idx_cols = Some(columns);
            path.is_uk_shard_index_path = is_uk_shard_index_path;
        }
    }

    /// Go `addPrefix4ShardIndexes` (`rule_predicate_push_down.go:62`): for
    /// every shard index path, in path order, `WHERE a = 10` gains
    /// `tidb_shard(a) = tidb_shard(10)` and `a IN (10, 20)` becomes the
    /// OR of such pairs. A failed rewrite keeps the original conditions.
    #[must_use]
    pub fn add_prefix_4_shard_indexes(
        &self,
        ctx: &dyn tidb_exprctx::context::Columns,
        conds: Vec<Expression>,
        regard_null_as_point: bool,
    ) -> Vec<Expression> {
        if !self.contain_expr_prefix_uk {
            return conds;
        }
        let mut new_conds = conds.clone();
        for path in &self.all_possible_access_paths {
            if !path.is_uk_shard_index_path {
                continue;
            }
            let Some(index) = path.index_info() else {
                continue;
            };
            match self.add_expr_prefix_cond(ctx, index, new_conds, regard_null_as_point) {
                Ok(rewritten) => new_conds = rewritten,
                Err(_) => return conds,
            }
        }
        new_conds
    }

    /// Go `addExprPrefixCond`: the index's prefix columns
    /// (`IndexInfo2PrefixCols`) drive `exprPrefixAdder.addExprPrefix4ShardIndex`.
    fn add_expr_prefix_cond(
        &self,
        ctx: &dyn tidb_exprctx::context::Columns,
        index: &tidb_model::GoShared<tidb_model::IndexInfo>,
        conds: Vec<Expression>,
        regard_null_as_point: bool,
    ) -> Result<Vec<Expression>, tidb_ranger::points::PointBuilderError> {
        let idx_cols: Vec<Column> = self
            .index_info_2_full_cols(index)
            .into_iter()
            .map_while(|column| column.map(|(column, _)| column))
            .collect();
        if idx_cols.is_empty() {
            return Ok(conds);
        }
        // Go `addExprPrefix4ShardIndex`: a lone OR condition is rewritten
        // per DNF item, anything else as one CNF list.
        if let [Expression::ScalarFunction(function)] = conds.as_slice() {
            if function.func_name.lowercase() == "or" {
                return Ok(add_expr_prefix4_dnf_cond(
                    ctx,
                    function,
                    &idx_cols,
                    regard_null_as_point,
                ));
            }
        }
        tidb_ranger::detacher::add_expr4_eq_and_in_condition(
            ctx,
            &conds,
            &idx_cols,
            regard_null_as_point,
        )
    }

    /// Go `recordUsedItemStatsStatus` for one column or index of this source:
    /// a `PseudoTable` holds the public, non-hidden columns and the public
    /// indexes.
    pub fn record_used_item(
        &self,
        recorder: Option<&dyn crate::plan_context::UsedStatsRecorder>,
        item_id: i64,
        is_index: bool,
    ) {
        let Some(recorder) = recorder else {
            return;
        };
        let in_pseudo_table = if is_index {
            self.table_indices()
                .iter()
                .any(|index| index.read().id == item_id && index.read().is_public())
        } else {
            self.table_columns
                .iter()
                .any(|column| column.id == item_id && !column.is_hidden)
        };
        // Go records the item of the collection the estimate read
        // (`ds.TableStats.HistColl`, from `ds.StatisticTable`), not the
        // cache's table now: an item a concurrent load cached since then is
        // not this statement's.
        recorder.record_used_item(
            self.physical_table_id,
            &self.table_name(),
            self.statistic_table.as_deref(),
            in_pseudo_table,
            item_id,
            is_index,
        );
    }

    /// Go `deriveStatsByFilter(ds, conds, ds.AllPossibleAccessPaths)`'s
    /// `filledPaths` (`stats.go:577`): every possible path with an index, as
    /// `fillIndexPath` has just filled it; a common-handle table path's
    /// PRIMARY index with no `IdxCols`, because Go fills table paths only
    /// after this estimate; `Selectivity` rebuilds that index's ranges from
    /// its full-length leading columns (Go master 781f73cb132).
    #[must_use]
    pub fn derive_stats_filled_paths(&self) -> tidb_planner_cardinality::selectivity::FilledPaths<'_> {
        Self::filled_paths(self.all_possible_access_paths.iter().map(|path| &**path), true)
    }

    /// Go `ds.PossibleAccessPaths` as the `filledPaths` of an estimate made
    /// after `deriveStats`, when table paths are filled too.
    #[must_use]
    pub fn possible_filled_paths(&self) -> tidb_planner_cardinality::selectivity::FilledPaths<'_> {
        Self::filled_paths(self.possible_paths_or_all_iter(), false)
    }

    fn filled_paths<'a>(
        paths: impl Iterator<Item = &'a tidb_planner_util::path::AccessPath>,
        table_paths_unfilled: bool,
    ) -> tidb_planner_cardinality::selectivity::FilledPaths<'a> {
        paths
            .filter_map(|path| {
                // Go `Selectivity` keys every path with an `Index` (`selectivity.go:145`).
                let index = path.index.as_ref()?;
                let idx_cols: &[(tidb_expr::column::Column, i64)] =
                    if table_paths_unfilled && path.is_table_path() { &[] } else { &path.idx_cols };
                Some((
                    index.read().id,
                    tidb_planner_cardinality::selectivity::CachedPath {
                        idx_cols,
                        ranges: &path.ranges,
                        access_conds: &path.access_conds,
                        table_filters: &path.table_filters,
                        is_dnf_cond: path.is_dnf_cond,
                        min_access_conds_for_dnf_cond: path.min_access_conds_for_dnf_cond,
                        is_common_handle_path: path.is_common_handle_path,
                    },
                ))
            })
            .collect()
    }

    /// Go `HasV0NewCollationStringHandle`: `CommonHandleVersion == 0` with
    /// new collation enabled and a non-binary string handle column, whose
    /// index-stored bytes are collation sort keys, not values.
    #[must_use]
    pub fn has_v0_new_collation_string_handle(&self) -> bool {
        if self.common_handle_version() != 0 || !tidb_datatype::new_collation_enabled() {
            return false;
        }
        self.common_handle_cols.iter().any(|column| {
            column.ret_type.as_deref().is_some_and(|ty| {
                ty.eval_type() == tidb_datatype::EvalType::String
                    && !ty.has_flag(tidb_datatype::FieldTypeFlags::BINARY)
            })
        })
    }

    /// Go `HandleColsToAppend`: the clustered-handle columns (with their
    /// lengths) TiKV physically appends to a complete non-unique secondary
    /// index's key, which `fillIndexPath` adds to the path and to
    /// `HistColl.Idx2ColUniqueIDs`; empty when no append applies.
    #[must_use]
    pub fn handle_cols_to_append(
        &self,
        index: &tidb_model::GoShared<tidb_model::IndexInfo>,
        declared: &[Option<(Column, i64)>],
    ) -> Vec<(Column, i64)> {
        if index.read().unique || index.read().primary || declared.iter().any(Option::is_none) {
            return Vec::new();
        }
        if self.is_common_handle() {
            // Go master f994e8da277. An unresolved handle column (Go's nil
            // placeholder) leaves the columns shorter than their lengths.
            if self.common_handle_cols.is_empty() || self.common_handle_lens.len() != self.common_handle_cols.len() {
                return Vec::new();
            }
            // Global indexes (V1+) encode the partition ID between the index
            // columns and the handle, and MV/columnar indexes build their
            // ranges specially, so appended columns would not align with the
            // physical key layout. V0-new-collation string handles are stored
            // as sortKey bytes without restored data and cannot be ranged
            // over.
            let index_info = index.read();
            if index_info.global
                || index_info.mv_index
                || index_info.is_columnar_index()
                || self.has_v0_new_collation_string_handle()
            {
                return Vec::new();
            }
            // A handle column already among the declared columns appears
            // twice in the physical key; appending only the missing ones
            // would misalign the ranges, so nothing is appended.
            if self.common_handle_cols.iter().any(|handle| {
                declared.iter().flatten().any(|(column, _)| column.unique_id == handle.unique_id)
            }) {
                return Vec::new();
            }
            return self
                .common_handle_cols
                .iter()
                .cloned()
                .zip(self.common_handle_lens.iter().copied())
                .collect();
        }
        let Some(handle) = self
            .base
            .base
            .schema()
            .and_then(|schema| self.get_pk_is_handle_col(schema))
        else {
            return Vec::new();
        };
        if handle.ret_type.as_deref().is_some_and(|ty| ty.is_unsigned())
            || declared.iter().flatten().any(|(column, _)| {
                column.id == EXTRA_HANDLE_ID || column.unique_id == handle.unique_id
            })
        {
            return Vec::new();
        }
        vec![(handle.clone(), tidb_datatype::UNSPECIFIED_LENGTH)]
    }

    /// Usable leading index columns plus Go's eligible appended handle suffix.
    /// This is the ranger layout; physical scan output may need more columns.
    #[must_use]
    pub fn index_range_columns(
        &self,
        index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    ) -> Vec<(Column, i64)> {
        let declared = self.index_info_2_full_cols(index);
        let suffix = self.handle_cols_to_append(index, &declared);
        let mut columns = declared.into_iter().map_while(std::convert::identity).collect::<Vec<_>>();
        columns.extend(suffix);
        columns
    }

    /// Go `DataSource.Init(ctx, offset)` (`logical_datasource.go:155`).
    #[must_use]
    pub fn new(base: BaseLogicalPlan, table_id: i64, table_name: impl Into<String>) -> Self {
        Self {
            base,
            table_info: Some(tidb_model::GoShared::new(tidb_model::TableInfo {
                id: table_id,
                name: tidb_ast::CiString::new(table_name.into()),
                ..tidb_model::TableInfo::default()
            })),
            physical_table_id: table_id,
            ..Self::default()
        }
    }

    /// Go `DataSource.ExplainInfo()` (`logical_datasource.go:163`): the table
    /// name — the ALIAS when there is one — and the partition, if any.
    ///
    /// Ported whole: every input is a field of this operator.
    #[must_use]
    pub fn explain_info(&self) -> String {
        let table_name = match &self.table_as_name {
            Some(alias) if !alias.is_empty() => alias.clone(),
            _ => self.table_name(),
        };
        let mut buffer = format!("table:{table_name}");
        if let Some(idx) = self.partition_def_idx {
            if let Some(name) = self.partition_definition_names().get(idx) {
                buffer.push_str(&format!(", partition:{name}"));
            }
        }
        buffer
    }

    /// Go `DataSource.ExtractCorrelatedCols()`
    /// (`logical_datasource.go:377`): the correlated columns of the
    /// PUSHED-DOWN conditions only.
    #[must_use]
    pub fn extract_correlated_cols(&self) -> Vec<CorrelatedColumn> {
        let mut cor_cols = Vec::with_capacity(self.pushed_down_conds.len());
        for expr in &self.pushed_down_conds {
            cor_cols.extend(extract_cor_columns(expr));
        }
        cor_cols
    }

    /// Go `DataSource.HasTiFlash()` (`logical_datasource.go:271`).
    #[must_use]
    pub fn has_tiflash(&self) -> bool {
        self.has_available_tiflash_replica() || self.used_hypo_tiflash_replica
    }

    /// `TableInfo.TiFlashReplica != nil && Available && Count > 0`.
    #[must_use]
    pub fn has_available_tiflash_replica(&self) -> bool {
        self.table_info.as_ref().is_some_and(|info| {
            info.read().tiflash_replica.as_ref().is_some_and(|replica| {
                let replica = replica.read();
                replica.available && replica.count > 0
            })
        })
    }

    /// `TableInfo.TiFlashReplica != nil || UsedHypoTiFlashReplicas(..)`: a
    /// replica that may not be available yet counts.
    #[must_use]
    pub fn has_tiflash_replica_info(&self) -> bool {
        self.used_hypo_tiflash_replica
            || self.table_info.as_ref().is_some_and(|info| info.read().tiflash_replica.is_some())
    }

    /// Sets `TableInfo.TiFlashReplica` on a copy.
    pub fn set_tiflash_replica(&mut self, replica: Option<tidb_model::TiFlashReplicaInfo>) {
        self.update_table_info(|info| info.tiflash_replica = replica.map(tidb_model::GoShared::new));
    }

    /// Go `DataSource.GetPKIsHandleCol()` (`logical_datasource.go:599`) via
    /// `getPKIsHandleColFromSchema` (`:580`): the integer primary key column
    /// of a `PKIsHandle` table, otherwise the `_tidb_rowid` column when the
    /// data source still carries it. Either way it must have survived pruning.
    #[must_use]
    pub fn get_pk_is_handle_col<'a>(&self, self_schema: &'a Schema) -> Option<&'a Column> {
        let position = if self.pk_is_handle() {
            self.columns
                .iter()
                .position(|column| column.read().field_type.has_flag(tidb_datatype::FieldTypeFlags::PRI_KEY))?
        } else {
            self.columns
                .iter()
                .position(|column| column.read().id == EXTRA_HANDLE_ID)?
        };
        self_schema.columns.get(position)
    }

    /// Go `DataSource.PredicatePushDown(predicates)`'s LOCAL half
    /// (`logical_datasource.go:185`): a data source ACCEPTS every predicate,
    /// recording all of them in `AllConds` in the order they arrived and
    /// keeping the store-supported ones in `PushedDownConds`.
    ///
    /// The split asks
    /// `expression.PushDownExprs(pushDownCtx, predicates, kv.UnSpecified)`,
    /// which consults the store's function whitelist. That whitelist lives in
    /// [`tidb_expr::infer_pushdown`] and [`tidb_expr::expr_to_pb`].
    ///
    /// The caller has already run `Conds2TableDual` over `AllConds`, which is
    /// Go's order (`logical_datasource.go:366-369`): a constant-NULL predicate
    /// becomes a `TableDual` before the split, so a pushable `col > NULL`
    /// cannot hide the empty result.
    ///
    /// Returns the predicates the PARENT must still apply, which is Go's first
    /// return value.
    pub fn predicate_push_down_local(
        &mut self,
        predicates: Vec<Expression>,
        blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
        warnings: Option<&dyn tidb_exprctx::Columns>,
    ) -> Vec<Expression> {
        self.possible_access_paths = None;
        if predicates.is_empty() && !self.pushed_down_conds.is_empty() {
            // The deferred CTE seed re-optimisation re-runs the pushdown over
            // an already-optimised tree; such a re-visit carries no new
            // predicates and must NOT wipe the conditions an earlier pass
            // absorbed — they back this DataSource's row estimates (q30's
            // d_year filter showed full-table numbers when they were lost).
            return Vec::new();
        }
        self.all_conds = predicates.into();
        // Go (15c040c615d): "TableSample does not evaluate DataSource
        // filters. Keep them above the sample."
        if self.sample_info.is_some() {
            self.pushed_down_conds = Default::default();
            return self.all_conds.to_vec();
        }
        // Go's `PushDownExprs` reports each refused scalar function through
        // the session's `PushDownContext`: the statement's warnings under
        // EXPLAIN (`warnings`), the extra warnings otherwise.
        let report = |message: String| {
            if let Some(warnings) = warnings {
                warnings.append_warning(1105, &message);
            }
        };
        let refused: Vec<bool> = self
            .all_conds
            .iter()
            .map(|predicate| {
                !tidb_expr::infer_pushdown::can_exprs_push_down_reporting(
                    std::slice::from_ref(predicate),
                    tidb_kv::store_type::StoreType::Unspecified,
                    blacklist,
                    &report,
                )
            })
            .collect();
        if !refused.contains(&true) {
            self.pushed_down_conds = self.all_conds.clone();
            return Vec::new();
        }
        let side = |want: bool| self.all_conds.iter().zip(&refused).filter(move |(_, refused)| **refused == want).map(|(predicate, _)| predicate.clone());
        let not_pushable = side(true).collect();
        self.pushed_down_conds = side(false).collect();
        not_pushable
    }

    /// Go `DataSource.CheckPartialIndexes`, at the same post-predicate-pushdown
    /// and pre-statistics phase as `deriveStats4DataSource`.
    pub fn check_partial_indexes(
        &mut self,
        resolver: &dyn ColumnResolver,
        evaluate: &tidb_ranger::points::ExpressionEvaluator<'_>,
        use_plan_cache: bool,
        opt_prefix_index_single_scan: bool,
    ) {
        let conditional = |path: &tidb_planner_util::path::SharedAccessPath| {
            path.index_info().is_some_and(|index| !index.read().condition_expr_string.is_empty())
        };
        if !self.all_possible_access_paths.iter().any(conditional) {
            return;
        }
        let Some(schema) = self.base.base.schema().cloned() else {
            return;
        };
        let options = BuildOptions::new().with_input_schema_and_names(schema, self.partial_index_column_names());
        let mut removed_ids = std::collections::BTreeSet::new();
        let mut partial_index_used_hint = false;
        let mut has_partial_index = false;

        for path in &mut self.all_possible_access_paths {
            let Some(metadata) = path.index_info().cloned() else {
                continue;
            };
            if metadata.read().condition_expr_string.is_empty() {
                continue;
            }
            has_partial_index = true;
            let predicates = parse_simple_expr(resolver, &metadata.read().condition_expr_string, &options)
                .map(|expression| split_cnf_items(&expression));
            let Ok(predicates) = predicates else {
                removed_ids.insert(metadata.read().id);
                continue;
            };
            if !tidb_planner_core_partidx::check_constraints(
                evaluate,
                opt_prefix_index_single_scan,
                &predicates,
                &self.pushed_down_conds,
            ) {
                removed_ids.insert(metadata.read().id);
                continue;
            }
            path.not_null_predicate = matched_not_null_predicate(&predicates, &self.pushed_down_conds);
            if path.forced {
                partial_index_used_hint = true;
            }
            // A special handler for plan cache. We only do it for single IS
            // NOT NULL constraint now.
            if use_plan_cache
                && path.not_null_predicate.is_none()
                && !tidb_planner_core_partidx::always_meet_constraints(&predicates, &self.pushed_down_conds)
            {
                path.noncacheable_reason = Some("IndexScan of partial index is uncacheable".to_owned());
            }
        }
        if !has_partial_index || (removed_ids.is_empty() && !partial_index_used_hint) {
            return;
        }

        self.possible_access_paths = None;
        self.all_possible_access_paths.retain(|path| match path.index_info() {
            Some(index) => {
                !removed_ids.contains(&index.read().id) && (!partial_index_used_hint || path.forced)
            }
            None => !partial_index_used_hint,
        });
    }

    /// Go `partialIndexColumnNames`.
    fn partial_index_column_names(&self) -> Vec<tidb_datatype::FieldName> {
        self.columns
            .iter()
            .map(|column| {
                tidb_datatype::FieldName::new(tidb_datatype::FieldNameMetadata {
                    table: tidb_datatype::IdentifierMetadata::new(&self.table_name()),
                    column: tidb_datatype::IdentifierMetadata::new(column.read().name.original()),
                    ..tidb_datatype::FieldNameMetadata::default()
                })
            })
            .collect()
    }

    /// Go `partialIndexConds`: the CNF items of a partial index's WHERE
    /// condition built on this data source's columns; empty for an
    /// ordinary index or a condition that cannot be built here.
    fn partial_index_conds(
        &self,
        resolver: &dyn ColumnResolver,
        index: &tidb_model::IndexInfo,
    ) -> Vec<Expression> {
        if index.condition_expr_string.is_empty() {
            return Vec::new();
        }
        let Some(schema) = self.base.base.schema().cloned() else {
            return Vec::new();
        };
        let options = BuildOptions::new().with_input_schema_and_names(schema, self.partial_index_column_names());
        parse_simple_expr(resolver, &index.condition_expr_string, &options)
            .map(|expression| split_cnf_items(&expression))
            .unwrap_or_default()
    }

    /// Go `HasMatchedNotNullNonKeyPredicate`: a filter index membership
    /// guarantees, checked during index pruning before the reader's output
    /// is known. The condition is built under the default expression
    /// context: a `NOT(ISNULL(col))` builds the same in every zone and mode.
    #[must_use]
    pub fn has_matched_not_null_non_key_predicate(&self, index: &tidb_model::IndexInfo) -> bool {
        let affected: Vec<_> = index.affect_column.iter_deref().collect();
        let [affected] = affected.as_slice() else {
            return false;
        };
        let affected = affected.read();
        if index.find_column_by_name(affected.name.lowercase()).is_some() {
            return false;
        }
        let Some(table) = self.table_info.as_ref() else {
            return false;
        };
        let Some(column_id) = usize::try_from(affected.offset)
            .ok()
            .and_then(|offset| table.read().columns.get(offset))
            .map(|column| column.read().id)
        else {
            return false;
        };
        // Bind the definition only if a query filter tests this column for
        // nullness.
        if !self
            .pushed_down_conds
            .iter()
            .any(|filter| not_null_index_column(filter).is_some_and(|column| column.id == column_id))
        {
            return false;
        }
        let resolver = tidb_expr::column_resolver::ContextResolver(&tidb_exprctx::NoColumns);
        matched_not_null_predicate(&self.partial_index_conds(&resolver, index), &self.pushed_down_conds).is_some()
    }

    /// Go `NotNullIndexSchema`: the ordinary index reader's output when the
    /// only column the index does not cover is used solely by the index's
    /// `IS NOT NULL` predicate; `None` keeps the lookup.
    #[must_use]
    pub fn not_null_index_schema(&self, path: &tidb_planner_util::path::AccessPath) -> Option<Schema> {
        let predicate = path.not_null_predicate.as_ref()?;
        let parent = self.partial_index_parent_schema.as_ref()?;
        let requiring_full_len = self.cols_requiring_full_len.as_ref()?;
        let index = path.index.as_ref()?;
        if path.table_filters.len() != 1 || !predicate.equal(&path.table_filters[0]) {
            return None;
        }
        // Keep the existing unique point/batch-point access path for
        // complete key lookups (Go `OnlyPointRange`).
        if index.read().unique && path.only_point_range(self.table_info.as_ref()?) {
            return None;
        }
        let column = not_null_index_column(predicate)?;
        let schema = self.base.base.schema()?;
        let position = schema.columns.iter().position(|output| output.unique_id == column.unique_id)?;
        if parent.columns.iter().any(|output| output.unique_id == column.unique_id)
            || requiring_full_len.iter().any(|output| output.unique_id == column.unique_id)
        {
            return None;
        }
        // The reader must still return at least one column.
        if schema.columns.len() == 1 {
            return None;
        }
        for condition in &self.all_conds {
            if !predicate.equal(condition) && !index_covers_condition(self, index, condition, true) {
                return None;
            }
        }
        let mut columns = schema.columns.clone();
        columns.remove(position);
        let full_idx_cols = path.full_idx_cols.as_deref().unwrap_or_default();
        for output in &columns {
            if output.virtual_expr.is_some() {
                // Equal virtual expressions can have different column
                // constraints: the reader must return the indexed value of
                // this exact generated column.
                let key = full_idx_cols
                    .iter()
                    .flatten()
                    .find(|(key, _)| output.equal_column(&Expression::Column(key.clone())))?;
                let flen = output.ret_type.as_deref().map(tidb_datatype::FieldType::flen);
                if key.1 != tidb_datatype::UNSPECIFIED_LENGTH && Some(key.1) != flen {
                    return None;
                }
            } else if !index_covers_expression_column(self, index, output, false) {
                return None;
            }
        }
        Some(Schema::new(columns))
    }

    /// Go `DataSource.PruneColumns(parentUsedCols)`'s LOCAL half
    /// (`logical_datasource.go:200`).
    ///
    /// A column survives when the parent uses it, when one of `AllConds` reads
    /// it, or when it is the generated column of a `tidb_shard()` prefix
    /// unique key. `ColsRequiringFullLen` is rebuilt from the PARENT's use
    /// only, because a column kept solely for `AllConds` must not force a
    /// full-length index read.
    ///
    /// Returns whether pruning initially emptied the schema. As in Go, one
    /// handle column is forced back into the retained schema before return so
    /// TiKV can report the row count for queries such as `SELECT 1 FROM t`.
    pub fn prune_columns_local(
        &mut self,
        parent_used_cols: &[Column],
        schema: &mut Schema,
    ) -> bool {
        let used = schema_producer::get_used_list(parent_used_cols, schema);
        let expr_cols = columns_of(&self.all_conds);
        let expr_used = schema_producer::get_used_list(expr_cols.iter().copied(), schema);

        self.cols_requiring_full_len = Some(
            schema
                .columns
                .iter()
                .enumerate()
                .filter(|(i, column)| {
                    used[*i] || (self.contain_expr_prefix_uk && is_shard_column(column))
                })
                .map(|(_, column)| column.clone())
                .collect(),
        );

        // Go `originSchemaColumns := ds.Schema().Columns` and
        // `originColumns := ds.Columns` share the backing arrays, which Go
        // reads only when every column is pruned. Pruning runs from the tail,
        // so in that case nothing shifted and they still hold the original
        // columns; copy them only when the schema will empty.
        let empties = (0..used.len()).all(|i| {
            !used[i]
                && !expr_used[i]
                && !(self.contain_expr_prefix_uk && is_shard_column(&schema.columns[i]))
        });
        let origin_columns = if empties { self.columns.clone() } else { Default::default() };
        let origin_first = empties
            .then(|| Some((schema.columns.first()?.clone(), origin_columns.first()?.clone())))
            .flatten();
        for i in (0..used.len()).rev() {
            if used[i] || expr_used[i] {
                continue;
            }
            if self.contain_expr_prefix_uk && is_shard_column(&schema.columns[i]) {
                continue;
            }
            schema.columns.remove(i);
            if i < self.columns.len() {
                self.columns.remove(i);
            }
        }

        let emptied = schema.columns.is_empty();
        if emptied && self.is_cluster_table {
            // Go `preferKeyColumnFromTable`: "For cluster tables, ExtraHandleID
            // is not valid as they are memory tables. Use the first column
            // from originColumns if available, otherwise fall back to the
            // first column from table metadata."
            let forced = match origin_first {
                Some(first) => Some(first),
                None => self.table_info.as_ref().and_then(|table| {
                    let info = table.read().columns.get(0)?;
                    let column = self
                        .table_columns
                        .iter()
                        .find(|column| column.id == info.read().id)?
                        .clone();
                    Some((column, info))
                }),
            };
            if let Some((column, info)) = forced {
                self.columns.push(info);
                schema.columns.push(column);
            }
        } else if emptied {
            // Go `preferKeyColumnFromTable`: an ordinary table first reuses
            // its live handle, then the one it was built with.
            let forced = self
                .handle_cols
                .first()
                .cloned()
                .or_else(|| self.un_mutable_int_handle().cloned())
                .or_else(|| self.table_columns.first().cloned());
            if let Some(forced) = forced {
                // Go `preferKeyColumnFromTable`'s `*model.ColumnInfo`: the
                // column's own, from the columns before pruning or the table,
                // and `NewExtraHandleColInfo()` for the implicit row id.
                let info = origin_columns
                    .iter()
                    .find(|info| info.read().id == forced.id)
                    .cloned()
                    .unwrap_or_else(|| self.stored_column_info(&forced));
                self.columns.push(info);
                schema.columns.push(forced);
            }
        }

        // Go: once the int handle no longer appears in the schema, the handle
        // is unusable and must be forgotten, so that a later pass can pick a
        // fresh one instead of silently reading `_tidb_rowid`.
        if self.handle_is_int
            && self
                .handle_cols
                .first()
                .is_some_and(|handle| schema.column_index(handle) == -1)
        {
            self.handle_cols.clear();
            self.handle_is_int = false;
        }
        emptied
    }

    /// The column description of a table column or of the row id.
    fn stored_column_info(&self, column: &Column) -> DataSourceColumn {
        self.table_info
            .as_ref()
            .and_then(|table| table.read().find_column_by_id(column.id))
            .unwrap_or_else(|| {
                assert_eq!(column.id, EXTRA_HANDLE_ID, "a stored column is the table's or its row id");
                tidb_model::GoShared::new(tidb_model::ColumnInfo::new_extra_handle_col_info())
            })
    }

    /// Go `UnMutableHandleCols` of an integer handle: the integer primary key
    /// or the row id the source was built with, which pruning forgets in
    /// `handle_cols`.
    fn un_mutable_int_handle(&self) -> Option<&Column> {
        let pk_is_handle = self.pk_is_handle();
        self.table_columns.iter().find(|column| {
            if pk_is_handle {
                column.ret_type.as_deref().is_some_and(|tp| tp.has_flag(tidb_datatype::FieldTypeFlags::PRI_KEY))
            } else {
                column.id == EXTRA_HANDLE_ID
            }
        })
    }

    /// Go `exposeIntegerHandle`: restores any handle columns removed by
    /// column pruning before semi-join decorrelation. The entire key is
    /// validated before the scan changes.
    pub(crate) fn expose_integer_handle(&mut self, opt_prefix_index_single_scan: bool) -> Option<Vec<Column>> {
        // Partition-local handles also need a partition ID.
        if self.table_info.as_ref()?.read().get_partition_info().is_some() {
            return None;
        }
        let restored = self.handle_cols.is_empty();
        let keys = if restored { vec![self.un_mutable_int_handle()?.clone()] } else { self.handle_cols.clone() };
        if !keys.iter().all(|col| col.get_static_type().is_some_and(|tp| tp.code().is_integer_type())) {
            return None;
        }
        let mut schema = self.base.base.schema()?.clone();
        for col in &keys {
            if !schema.contains(col) {
                let info = self.stored_column_info(col);
                self.columns.push(info);
                schema.columns.push(col.clone());
            }
            if let Some(required) = &mut self.cols_requiring_full_len {
                if !required.iter().any(|kept| kept.unique_id == col.unique_id) {
                    required.push(col.clone());
                }
            }
        }
        self.base.base.set_schema(Some(schema));
        if restored {
            self.handle_cols.clone_from(&keys);
            self.handle_is_int = true;
        }
        self.refresh_single_scan_of_index_paths(opt_prefix_index_single_scan);
        Some(keys)
    }

    /// Go `DataSource.PreparePossibleProperties(_, _)`
    /// (`logical_datasource.go:343`): every access path offers its index-column
    /// prefix as an order, plus each suffix after an equality-matched prefix,
    /// and an int-handle path offers the handle column.
    ///
    /// # Blocked
    ///
    /// Go's `hasTiFlash` here is
    /// `tiflashInIsolationRead && !preferTiKVOnly && HasTiFlash() &&
    /// IsMPPAllowed()`. The isolation-read engine set and `IsMPPAllowed` are
    /// session state; the caller passes the resolved
    /// `tiflash_in_isolation_read` and `mpp_allowed` here so nothing is
    /// invented, and the `preferTiKVOnly` half is computed from
    /// [`Self::prefer_store_type`].
    pub fn prepare_possible_properties(
        &mut self,
        orders: Vec<Vec<Column>>,
        tiflash_in_isolation_read: bool,
        mpp_allowed: bool,
    ) -> PossiblePropertiesInfo {
        let prefer_tikv_only = self.prefer_store_type & PREFER_TIKV != 0
            && self.prefer_store_type & PREFER_TIFLASH == 0;
        let has_tiflash =
            tiflash_in_isolation_read && !prefer_tikv_only && self.has_tiflash() && mpp_allowed;
        self.base.set_has_tiflash(has_tiflash);
        PossiblePropertiesInfo {
            orders,
            has_tiflash,
        }
    }

    /// Go `DataSource.BuildKeyInfo(selfSchema, _)`
    /// (`logical_datasource.go:278`): the table's own keys, taken from the
    /// index definitions and the integer primary key.
    ///
    /// # Blocked
    ///
    /// The index walk is `ruleutil.CheckIndexCanBeKey(index, ds.Columns,
    /// selfSchema)` over `ds.Table.Meta().Indices`, plus a
    /// `domainmisc.GetLatestIndexInfo` re-read under READ COMMITTED. Neither
    /// `table.Table` nor `pkg/domain` is transcreated. The dependency-closed
    /// half — the `PKIsHandle` primary key — is ported whole, and the index
    /// keys are the caller's to supply as `index_keys`.
    pub fn build_key_info(&self, self_schema: &mut Schema, index_keys: Vec<Vec<Column>>) {
        self_schema.pk_or_uk = index_keys;
        if !self.pk_is_handle() {
            return;
        }
        if let Some(position) = self.columns.iter().position(|column| column.read().field_type.has_flag(tidb_datatype::FieldTypeFlags::PRI_KEY)) {
            if let Some(column) = self_schema.columns.get(position) {
                self_schema.pk_or_uk.push(vec![column.clone()]);
            }
        }
    }
}

/// Test oracle for the isnull/not-isnull arm of Go master `cardinality.Selectivity`
/// (`pkg/planner/cardinality/selectivity.go`): master's ranger turns
/// `not(isnull(col))` into the column's not-null range and
/// `GetRowCountByColumnRanges` estimates it against `HistColl.RealtimeCount`
/// and `HistColl.ModifyCount`. `isnull(col)` alone uses the histogram's null
/// count. Production datasource derivation uses the shared Selectivity path;
/// this narrow helper is retained only for the range-estimator regression tests.
#[cfg(test)]
fn is_null_condition_selectivity(
    condition: &Expression,
    stats: &StatsInfo,
) -> Option<f64> {
    is_null_condition_selectivity_with_options(
        condition,
        stats,
        tidb_planner_cardinality::row_count_estimator::EstimatorOptions::default(),
    )
}

#[cfg(test)]
fn is_null_condition_selectivity_with_options(
    condition: &Expression,
    stats: &StatsInfo,
    options: tidb_planner_cardinality::row_count_estimator::EstimatorOptions,
) -> Option<f64> {
    let Expression::ScalarFunction(function) = condition else {
        return None;
    };
    let name = function.func_name.lowercase();
    let inner = if name == "not" {
        match function.get_args().first()? {
            Expression::ScalarFunction(inner) => inner,
            _ => return None,
        }
    } else if name == "isnull" {
        function
    } else {
        return None;
    };
    if inner.func_name.lowercase() != "isnull" {
        return None;
    }
    let Expression::Column(column) = inner.get_args().first()? else {
        return None;
    };
    let hist_coll = stats.hist_coll()?;
    let column_stats = hist_coll.histogram_for_estimation(column.unique_id)?;
    let realtime_row_count = hist_coll.realtime_count;
    let total = realtime_row_count as f64;
    if total <= 0.0 {
        return None;
    }
    if name == "not" {
        // Master `GetRowCountByColumnRanges` (`row_count_column.go:229`)
        // counts `not(isnull(col))` over the not-null range [MinNotNull,
        // MaxValue]. Both bounds sit outside the histogram's [min, max], so
        // the count runs through `Histogram.OutOfRangeRowCount`'s heuristic —
        // slightly below the raw table count (TPC-DS q6/q45: 1158371.5 over
        // customer).
        let ranges = vec![tidb_planner_cardinality::row_count_estimator::ColumnRange {
            low: Datum::MinNotNull,
            high: Datum::MaxValue,
            low_exclude: false,
            high_exclude: false,
        }];
        let estimate = tidb_planner_cardinality::row_count_estimator::get_column_row_count(
            &column_stats,
            &ranges,
            Collation::Binary,
            realtime_row_count,
            hist_coll.modify_count,
            false,
            &options,
        )
        .ok()?;
        Some((estimate.est / total).clamp(0.0, 1.0))
    } else {
        let null_ratio = (column_stats.histogram.null_count as f64 / total).clamp(0.0, 1.0);
        Some(null_ratio)
    }
}

/// Go `h.PreferTiKV` (`pkg/util/hint`).
pub const PREFER_TIKV: i32 = 1;
/// Go `h.PreferTiFlash`.
pub const PREFER_TIFLASH: i32 = 1 << 1;

/// Go `expression.GcColumnExprIsTidbShard(col.VirtualExpr)`: the column is the
/// generated column of a `tidb_shard()` prefix unique key.
#[must_use]
pub fn is_shard_column(column: &Column) -> bool {
    matches!(
        column.virtual_expr.as_deref(),
        Some(Expression::ScalarFunction(function)) if function.func_name.lowercase() == "tidb_shard"
    )
}

/// Go `exprPrefixAdder.addExprPrefix4DNFCond`: an AND item is rewritten as
/// its CNF list, an EQ or IN item alone, and any other item kept; an error
/// in any item keeps the whole condition.
fn add_expr_prefix4_dnf_cond(
    ctx: &dyn tidb_exprctx::context::Columns,
    condition: &tidb_expr::expression::SharedScalarFunction,
    idx_cols: &[Column],
    regard_null_as_point: bool,
) -> Vec<Expression> {
    let original = || vec![Expression::ScalarFunction(condition.clone())];
    let mut new_access_items = Vec::new();
    for item in tidb_expr::expr_util::normal_form::flatten_dnf_conditions(condition) {
        let accesses = match &item {
            Expression::ScalarFunction(function) if function.func_name.lowercase() == "and" => {
                tidb_expr::expr_util::normal_form::flatten_cnf_conditions(function)
            }
            Expression::ScalarFunction(function)
                if matches!(function.func_name.lowercase(), "eq" | "in") =>
            {
                vec![item.clone()]
            }
            _ => {
                new_access_items.push(item);
                continue;
            }
        };
        match tidb_ranger::detacher::add_expr4_eq_and_in_condition(
            ctx,
            &accesses,
            idx_cols,
            regard_null_as_point,
        ) {
            Ok(accesses) => {
                new_access_items.extend(tidb_expr::simple_expr::compose_cnf_condition(accesses));
            }
            Err(_) => return original(),
        }
    }
    tidb_expr::simple_expr::compose_dnf_condition(new_access_items)
        .into_iter()
        .collect()
}

impl DataSource {
    /// This operator's own fields with NO children; see
    /// [`crate::LogicalPlan::clone_shallow`]. A `DataSource` is a
    /// leaf, so this differs from [`Clone`] only in dropping an empty vector.
    #[must_use]
    pub fn clone_shallow(&self) -> Self {
        Self {
            base: self.base.shell(),
            table_info: self.table_info.clone(),
            table_indices_cache: self.table_indices_cache.clone(),
            table: self.table.clone(),
            table_as_name: self.table_as_name.clone(),
            db_name: self.db_name.clone(),
            physical_table_id: self.physical_table_id,
            sample_info: self.sample_info.clone(),
            partition_def_idx: self.partition_def_idx,
            partition_names: self.partition_names.clone(),
            dynamic_partition_access: self.dynamic_partition_access.clone(),
            columns: self.columns.clone(),
            table_columns: self.table_columns.clone(),
            fts_push_down: self.fts_push_down.clone(),
            pushed_down_conds: self.pushed_down_conds.clone(),
            all_conds: self.all_conds.clone(),
            all_possible_access_paths: self.all_possible_access_paths.clone(),
            public_enumerated_paths: self.public_enumerated_paths.clone(),
            ast_index_hints: self.ast_index_hints.clone(),
            index_hints: self.index_hints.clone(),
            fd_latest_public_index_ids: self.fd_latest_public_index_ids.clone(),
            fd_latest_index_lookup_failed: self.fd_latest_index_lookup_failed,
            is_cluster_table: self.is_cluster_table,
            handle_cols: self.handle_cols.clone(),
            handle_is_int: self.handle_is_int,
            common_handle_cols: self.common_handle_cols.clone(),
            common_handle_lens: self.common_handle_lens.clone(),
            prefer_store_type: self.prefer_store_type,
            prefer_partitions: self.prefer_partitions.clone(),
            is_for_update_read: self.is_for_update_read,
            dml_reads_non_public_columns: self.dml_reads_non_public_columns,
            contain_expr_prefix_uk: self.contain_expr_prefix_uk,
            cols_requiring_full_len: self.cols_requiring_full_len.clone(),
            partial_index_parent_schema: self.partial_index_parent_schema.clone(),
            access_path_min_selectivity: self.access_path_min_selectivity,
            asked_column_group: self.asked_column_group.clone(),
            interesting_columns: self.interesting_columns.clone(),
            force_no_index_lookup_push_down: self.force_no_index_lookup_push_down,
            index_merge_hints: self.index_merge_hints.clone(),
            skip_scan_hint: self.skip_scan_hint.clone(),
            no_skip_scan: self.no_skip_scan,
            no_skip_scan_indexes: self.no_skip_scan_indexes.clone(),
            tiflash_lm_filter_column_ids: self.tiflash_lm_filter_column_ids.clone(),
            table_stats: self.table_stats.clone(),
            tbl_col_hists: self.tbl_col_hists.clone(),
            possible_access_paths: self.possible_access_paths.clone(),
            statistic_table: self.statistic_table.clone(),
            used_hypo_tiflash_replica: self.used_hypo_tiflash_replica,
        }
    }
}

impl crate::DataSource {
    /// Go `MarkSkipScanHintPath`: marks the TiKV path the bound `SKIP_SCAN`
    /// hint names, and reports whether there is one.
    pub fn mark_skip_scan_hint_path(&mut self) -> bool {
        if self.skip_scan_hint.is_empty() || self.no_skip_scan {
            return false;
        }
        let hint = &self.skip_scan_hint;
        let named = self.all_possible_access_paths.iter_mut().find(|path| {
            path.store_type == tidb_kv::store_type::StoreType::TiKv
                && path.index.as_ref().is_some_and(|index| index.read().name.lowercase() == hint)
        });
        match named {
            Some(path) => {
                path.force_skip_scan = true;
                true
            }
            None => false,
        }
    }

    /// The `skip_scan(db.table, index) is inapplicable because <reason>`
    /// warning of the bound hint, naming the table's alias when it has one.
    #[must_use]
    pub fn skip_scan_hint_inapplicable(&self, reason: &str) -> String {
        let table = self
            .table_as_name
            .clone()
            .filter(|alias| !alias.is_empty())
            .unwrap_or_else(|| self.table_name());
        format!(
            "skip_scan({}.{table}, {}) is inapplicable because {reason}",
            self.db_name, self.skip_scan_hint
        )
    }

    /// Go `WarnUnavailableSkipScanHint`: clears an unavailable `SKIP_SCAN`
    /// target and returns the warning that reports it.
    #[must_use]
    pub fn unavailable_skip_scan_hint(&mut self) -> String {
        let warning = self.skip_scan_hint_inapplicable("the named index is unavailable");
        self.skip_scan_hint.clear();
        warning
    }

    /// Go `refreshSingleScanOfIndexPaths` (b7007a1a7ef): recompute
    /// `IsSingleScan` of the index paths after column pruning changed
    /// `ColsRequiringFullLen`. Stats -- and with them `IsSingleScan` -- can
    /// be derived before the last column pruning (join reorder), while a
    /// column only a pushed-down condition reads still required full length.
    /// A shared derived path is an entry of `AllPossibleAccessPaths`; an
    /// index-merge one has partial paths, which Go skips.
    pub fn refresh_single_scan_of_index_paths(&mut self, opt_prefix_index_single_scan: bool) {
        if self.base.base.stats_info().is_none() {
            // Stats are derived later, after the last column pruning.
            return;
        }
        for position in 0..self.all_possible_access_paths.len() {
            let path = &self.all_possible_access_paths[position];
            let Some(index) = path.index_info().filter(|index| !index.read().mv_index).cloned() else {
                continue;
            };
            if !path.partial_index_paths.is_empty() || !path.partial_alternative_index_paths.is_empty() {
                continue;
            }
            let single_scan = index_path_is_single_scan(self, &index, opt_prefix_index_single_scan);
            self.all_possible_access_paths[position].is_single_scan = Some(single_scan);
        }
    }
}

/// Go `DataSource.IsSingleScan`: parent outputs require complete values;
/// a direct IS NULL argument can use a prefix when the session allows it.
pub fn index_path_is_single_scan(
    ds: &crate::DataSource,
    source_index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    opt_prefix_index_single_scan: bool,
) -> bool {
    if opt_prefix_index_single_scan {
        if let Some(required) = &ds.cols_requiring_full_len {
            return required
                .iter()
                .all(|column| index_covers_expression_column(ds, source_index, column, false))
                && ds
                    .all_conds
                    .iter()
                    .all(|condition| index_covers_condition(ds, source_index, condition, true));
        }
    }
    (0..ds.columns.len()).all(|position| index_covers_column(ds, source_index, position, false))
}

/// Go `isIndexCoveringColumns` for one column of the data source's schema.
pub fn index_covers_expression_column(
    ds: &crate::DataSource,
    index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    column: &tidb_expr::column::Column,
    ignore_len: bool,
) -> bool {
    ds.base
        .base
        .schema()
        .and_then(|schema| {
            schema
                .columns
                .iter()
                .position(|candidate| candidate.unique_id == column.unique_id)
        })
        .is_some_and(|position| index_covers_column(ds, index, position, ignore_len))
}

/// Whether `index` covers every column `condition` reads (Go
/// `isIndexCoveringCondition` over the path's columns).
pub fn index_covers_condition(
    ds: &crate::DataSource,
    index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    condition: &tidb_expr::expression::Expression,
    opt_prefix_index_single_scan: bool,
) -> bool {
    use tidb_expr::expression::Expression;
    match condition {
        Expression::Column(column) => index_covers_expression_column(ds, index, column, false),
        Expression::ScalarFunction(function) => {
            if opt_prefix_index_single_scan && function.func_name.lowercase() == "isnull" {
                if let [Expression::Column(column)] = function.args.as_slice() {
                    return index_covers_expression_column(ds, index, column, true);
                }
            }
            function.args.iter().all(|argument| {
                index_covers_condition(ds, index, argument, opt_prefix_index_single_scan)
            })
        }
        Expression::Constant(_) | Expression::CorrelatedColumn(_) | Expression::ScalarSubQuery(_) => true,
    }
}

/// Go `notNullArgument`: the argument of `NOT(ISNULL(arg))`.
fn not_null_argument(predicate: &Expression) -> Option<&Expression> {
    let mut predicate = predicate;
    for name in ["not", "isnull"] {
        let Expression::ScalarFunction(function) = predicate else {
            return None;
        };
        if function.func_name.lowercase() != name || function.args.len() != 1 {
            return None;
        }
        predicate = &function.args[0];
    }
    Some(predicate)
}

/// Go `notNullIndexColumn`: the column `NOT(ISNULL(...))` tests, through
/// the cast ISNULL may insert when binding a bare column (for example, JSON).
fn not_null_index_column(predicate: &Expression) -> Option<&Column> {
    let mut argument = not_null_argument(predicate)?;
    if let Expression::ScalarFunction(cast) = argument {
        if cast.func_name.lowercase() == "cast" && cast.args.len() == 1 {
            argument = &cast.args[0];
        }
    }
    argument.as_column()
}

/// Go `matchedNotNullPredicate`: the filter an index's single `col IS NOT
/// NULL` condition also guarantees.
fn matched_not_null_predicate(index_conds: &[Expression], filters: &[Expression]) -> Option<Expression> {
    let [index_cond] = index_conds else {
        return None;
    };
    not_null_index_column(index_cond)?;
    let bare_column = not_null_argument(index_cond).and_then(Expression::as_column);
    filters
        .iter()
        .find(|condition| {
            // SQL nullness of a bare column depends only on its binding. For a
            // cast, require equality of the complete bound expression.
            bare_column.is_some_and(|column| {
                not_null_argument(condition).is_some_and(|argument| column.equal_column(argument))
            }) || index_cond.equal(condition)
        })
        .cloned()
}

fn index_covers_column(
    ds: &crate::DataSource,
    source_index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    position: usize,
    ignore_len: bool,
) -> bool {
    let Some(column) = ds.columns.get(position) else {
        return false;
    };
    if (ds.pk_is_handle() && column.read().field_type.has_flag(tidb_datatype::FieldTypeFlags::PRI_KEY))
        || column.read().id == tidb_model::column::EXTRA_HANDLE_ID
        || column.read().id == tidb_model::column::EXTRA_PHYS_TBL_ID
    {
        return true;
    }
    let schema_column = ds
        .base
        .base
        .schema()
        .and_then(|schema| schema.columns.get(position));
    let field_type = schema_column.and_then(|column| column.ret_type.as_deref());
    let full_length = |length: i64| {
        ignore_len
            || length == tidb_datatype::UNSPECIFIED_LENGTH
            || field_type.is_some_and(|field_type| length == field_type.flen())
    };
    // Go `isIndexColsCoveringCol` matches by `EqualByExprAndID`: another
    // expression index's hidden column with the same expression is covered
    // too.
    if source_index.read().columns.iter_deref().any(|index_column| {
        let index_column = index_column.read();
        full_length(index_column.length)
            && (tidb_mysql::lowercase_equal(index_column.name.original(), column.read().name.original())
                || schema_column.is_some_and(|schema_column| {
                    ds.schema_column_for_index_column(&index_column)
                        .is_some_and(|indexed| schema_column.equal_by_expr_and_id_column(indexed))
                }))
    }) {
        return true;
    }
    let covered_by_handle = schema_column.is_some_and(|column| {
        ds.common_handle_cols
            .iter()
            .zip(&ds.common_handle_lens)
            .any(|(handle, length)| handle.unique_id == column.unique_id && full_length(*length))
    });
    covered_by_handle
        && !(ds.common_handle_version() == 0
            && tidb_datatype::new_collation_enabled()
            && field_type.is_some_and(|field_type| {
                field_type.eval_type() == tidb_datatype::EvalType::String
                    && !field_type.has_flag(tidb_datatype::FieldTypeFlags::BINARY)
            }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_planner_cardinality::derive_stats::ScaleByExpectCnt;
    use tidb_datatype::{FieldType, FieldTypeCode};
    use tidb_stats::histogram::{Bucket, Histogram};

    fn call(name: &str, arguments: Vec<Expression>) -> Expression {
        tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            name,
            FieldType::new(FieldTypeCode::LongLong),
            arguments,
        ).unwrap()
    }

    fn profile(row_count: f64, null_count: i64) -> StatsInfo {
        // One bucket covering values [1, 1000] with 900 rows; the not-null
        // range estimate for such a histogram runs through the same
        // OutOfRangeRowCount heuristic master applies to
        // `not(isnull(col))`'s [MinNotNull, MaxValue] range.
        let hist_coll =
            tidb_planner_property::stats_info::loaded_hist_coll_for_test(false, row_count as i64, 0, [(1, tidb_stats::column::Column {
                    histogram: Histogram {
                        id: 1,
                        ndv: 900,
                        null_count,
                        last_update_version: 0,
                        tot_col_size: 0,
                        correlation: 0.0,
                        buckets: vec![Bucket {
                            count: row_count as i64 - null_count,
                            repeat: 0,
                            ndv: 900,
                            lower_bound: Datum::Int(1),
                            upper_bound: Datum::Int(1000),
                        }].into(),
                        ..Default::default()
                    },
                    top_n: None,
                    cmsketch: None,
                    stats_version: 2,
                    ..Default::default()
                })], []);
        StatsInfo::new(row_count, std::iter::empty()).with_hist_coll(hist_coll)
    }

    #[test]
    fn not_isnull_uses_histogram_range_selectivity() {
        // Go master `deriveStatsByFilter` scales the datasource profile by
        // `cardinality.Selectivity` over the pushed conditions. The negative
        // predicate uses the histogram range estimate; `isnull(col)` uses its
        // null count.
        let stats = profile(1_000.0, 100);
        let column = Column::new(1, FieldType::new(FieldTypeCode::LongLong));
        let condition = call(
            "not",
            vec![call("isnull", vec![Expression::Column(column.clone())])],
        );
        let selectivity = is_null_condition_selectivity(&condition, &stats)
            .expect("not(isnull(col)) is an isnull-class condition");
        // Master counts the condition over the not-null range through
        // `Histogram.OutOfRangeRowCount`; the wiring must answer the same
        // column-estimator value.
        let hist_coll = stats.hist_coll().expect("histogram collection");
        let column_stats = hist_coll
            .histogram(column.unique_id)
            .expect("column histogram");
        let column_stats = &*column_stats;
        let ranges = vec![tidb_planner_cardinality::row_count_estimator::ColumnRange {
            low: Datum::MinNotNull,
            high: Datum::MaxValue,
            low_exclude: false,
            high_exclude: false,
        }];
        let estimate = tidb_planner_cardinality::row_count_estimator::get_column_row_count(
            column_stats,
            &ranges,
            Collation::Binary,
            hist_coll.realtime_count,
            hist_coll.modify_count,
            false,
            &tidb_planner_cardinality::row_count_estimator::EstimatorOptions::default(),
        )
        .unwrap();
        let expected = (estimate.est / hist_coll.realtime_count as f64).clamp(0.0, 1.0);
        assert!(
            (selectivity - expected).abs() < 1e-9,
            "selectivity {selectivity} vs estimator {expected}"
        );
        assert!(selectivity > 0.0 && selectivity <= 1.0);

        let condition = call("isnull", vec![Expression::Column(column)]);
        let selectivity = is_null_condition_selectivity(&condition, &stats)
            .expect("isnull(col) is an isnull-class condition");
        assert!((selectivity - 0.1).abs() < 1e-9);
    }

    #[test]
    fn not_isnull_uses_histogram_realtime_count_after_expected_count_scaling() {
        let table_stats = tidb_hack::shared::Shared::new(profile(1_000.0, 100));
        // Go StatsInfo.ScaleByExpectCnt retains the HistColl; cardinality
        // selectivity still estimates against HistColl.RealtimeCount.
        let scaled_stats = table_stats.scale_by_expect_cnt(100.0, 1.0);
        let column = Column::new(1, FieldType::new(FieldTypeCode::LongLong));
        let condition = call(
            "not",
            vec![call("isnull", vec![Expression::Column(column.clone())])],
        );
        let actual = is_null_condition_selectivity(&condition, &scaled_stats)
            .expect("not(isnull(col)) is an isnull-class condition");

        let hist_coll = table_stats.hist_coll().expect("histogram collection");
        let column_stats = hist_coll
            .histogram(column.unique_id)
            .expect("column histogram");
        let column_stats = &*column_stats;
        let ranges = [tidb_planner_cardinality::row_count_estimator::ColumnRange {
            low: Datum::MinNotNull,
            high: Datum::MaxValue,
            low_exclude: false,
            high_exclude: false,
        }];
        let estimate = tidb_planner_cardinality::row_count_estimator::get_column_row_count(
            column_stats,
            &ranges,
            Collation::Binary,
            hist_coll.realtime_count,
            hist_coll.modify_count,
            false,
            &tidb_planner_cardinality::row_count_estimator::EstimatorOptions::default(),
        )
        .unwrap();
        let expected = (estimate.est / hist_coll.realtime_count as f64).clamp(0.0, 1.0);
        let wrong_count_estimate = tidb_planner_cardinality::row_count_estimator::get_column_row_count(
            column_stats,
            &ranges,
            Collation::Binary,
            scaled_stats.row_count() as i64,
            hist_coll.modify_count,
            false,
            &tidb_planner_cardinality::row_count_estimator::EstimatorOptions::default(),
        )
        .unwrap();
        let wrong_count = (wrong_count_estimate.est / scaled_stats.row_count()).clamp(0.0, 1.0);

        assert!((actual - expected).abs() < 1e-9, "{actual} vs {expected}");
        assert_ne!(
            expected, wrong_count,
            "fixture must distinguish the Go input count"
        );
    }

    #[test]
    fn other_condition_shapes_keep_the_previous_estimate() {
        // Only the isnull family is covered: every other shape answers None so
        // the caller keeps the unscaled table profile it used before.
        let stats = profile(1_000.0, 100);
        let unknown_column = call(
            "not",
            vec![call(
                "isnull",
                vec![Expression::Column(Column::new(
                    99,
                    FieldType::new(FieldTypeCode::LongLong),
                ))],
            )],
        );
        assert_eq!(is_null_condition_selectivity(&unknown_column, &stats), None);

        let plain_column = call(
            "isnull",
            vec![Expression::Constant(tidb_expr::constant::Constant::new(
                tidb_datatype::Datum::Int(1),
                FieldType::new(FieldTypeCode::LongLong),
            ))],
        );
        assert_eq!(is_null_condition_selectivity(&plain_column, &stats), None);
    }
}
