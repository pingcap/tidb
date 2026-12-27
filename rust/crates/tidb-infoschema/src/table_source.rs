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

//! The catalogue seam: what the plan builder is allowed to know about a table.
//!
//! Go sources: `pkg/infoschema.InfoSchema` (`TableByName`, `SchemaByName`),
//! `pkg/meta/model.TableInfo` / `ColumnInfo` / `IndexInfo` / `IndexColumn`,
//! and `pkg/table.Table`, as READ by `PlanBuilder.buildDataSource`
//! (`logical_plan_builder.go:4927`).
//!
//! [`TableSource`] keeps the immutable infoschema lookup behind a trait so the
//! planner does not own storage handles. Each [`SourceTable`] nevertheless
//! carries the shared, complete model objects that preprocessing records in
//! `resolve.Context`; planner-specific access-path inputs remain beside those
//! handles instead of replacing them.
//!
//! # The method set, and why exactly these
//!
//! [`SourceTable`] carries precisely the fields
//! `DataSource` declares, so
//! `crate::plan_builder::PlanBuilder::build_data_source` is a field-for-field
//! copy with no invention: `table_id`, `table_name`, `db_name`,
//! `physical_table_id`, `partition_def_idx`, `partition_definition_names`,
//! `columns` (id / name / `is_primary_key`), `pk_is_handle`, the handle
//! columns and `handle_is_int`, `common_handle_col_offsets` /
//! `common_handle_lens`, and `prefer_store_type`.
//!
//! Two things are here that `DataSource` does NOT store, because the BUILDER
//! needs them and the built operator does not:
//!
//! * [`SourceColumn::ret_type`] — `buildDataSource` turns every column into an
//!   `expression.Column`, which needs a `*types.FieldType`. `DataSource`
//!   keeps the type on its schema columns instead, so it never restates it.
//! * [`SourceTable::indexes`] — `crate::access_path` enumerates one path per
//!   usable index. `DataSource::possible_access_paths` holds the RESULT;
//!   [`tidb_model::GoShared<tidb_model::IndexInfo>`] is the input that result is derived from.
//!
//! # Narrowings, by exact Go symbol
//!
//! * `table.Table` (`pkg/table/table.go`). The runtime handle that reads and
//!   writes rows. Nothing in the LOGICAL build path calls it; the physical
//!   side reaches storage through `tidb-executor`. Not modelled.
//! * `statistics.Table` / `statistics.HistColl` (`TableStats`). Statistics
//!   arrive at `crate::cardinality` already derived; the builder only tags
//!   the operator, so no statistics handle crosses this seam.
//! * The builder's hot path caches `StatePublic` as
//!   [`SourceColumn::is_public`] / [`tidb_model::GoShared::<tidb_model::IndexInfo>::is_public`], while the full
//!   states remain available through [`SourceTable::table_info`].
//! * `infoschema.InfoSchema.SchemaMetaVersion` / `AllSchemas` / the
//!   `TableByID` family. `buildDataSource` reaches the catalogue exactly once,
//!   by (db, table) name; the rest of the interface serves DDL and SHOW.
//! * Privilege checks (`visitInfo`). See
//!   `crate::plan_builder`'s header — dropped tree-wide, not narrowed here.

use std::collections::BTreeMap;
use tidb_mysql::PrivilegeType;
use tidb_model::{DBInfo, GoShared, GoSharedPointerSlice, SchemaState, TableInfo};

/// Go `table.Column`: the shared `*model.ColumnInfo` and its parsed
/// `GeneratedExpr`.
pub type SourceColumn = tidb_table::column::Column;



/// What the ported builder bodies read off a `*model.TableInfo` plus the
/// partition selection `buildDataSource` has already made.
///
/// One value per logical table. Static partition pruning later copies the
/// resulting `DataSource` once per surviving physical definition, exactly as
/// Go's `PartitionProcessor.makeUnionAllChildren` does.
#[derive(Clone, Debug, Default)]
pub struct SourceTable {
    /// Go `DBInfo`, shared by every table occurrence in one infoschema.
    pub db_info: Option<GoShared<DBInfo>>,
    /// Go `TableInfo`, shared by every occurrence of this table.
    pub table_info: Option<GoShared<TableInfo>>,
    /// Go `table.Type().IsVirtualTable()`: this table is planned through
    /// `buildMemTable`, not `buildDataSource`.
    pub is_memory_table: bool,
    /// Go `table.Type().IsClusterTable()`: a CLUSTER_* table is planned as a
    /// table whose scan reads from the TiDB store, with no extra handle or
    /// commit-ts column.
    pub is_cluster_table: bool,
    /// Go `DBName.O`.
    pub db_name: String,
    /// Go `PhysicalTableID`: the partition's id, or the table's.
    pub physical_table_id: i64,
    /// Go `PartitionDefIdx`.
    pub partition_def_idx: Option<usize>,
    /// Go `PartitionExpr.Expr` is a single column reference. Batch point-get
    /// eligibility on partitioned tables uses this same fast-plan condition.
    pub partition_expression_is_column: bool,
    /// Go `TableInfo.Columns`, in offset order: the table's own column
    /// list, shared (Go `tbl.Cols()` hands out the table's pointers), so a
    /// planner image rebuilt per schema version copies no column.
    pub columns: std::sync::Arc<Vec<SourceColumn>>,
    /// Go `table.Table` the infoschema hands `buildDataSource`: a stored
    /// table's own object, with its partition expression
    /// (`PartitionedTable.PartitionExpr`). `None` for a memory or cluster
    /// table.
    pub table: Option<std::sync::Arc<tidb_table::tables::TableCommon>>,
}

impl SourceTable {
    /// Go `tblInfo.MaterializedViewBase != nil && MLogID != 0`: the table's
    /// DML writes a materialized view log.
    #[must_use]
    pub fn has_mlog(&self) -> bool {
        self.table_info
            .as_ref()
            .and_then(|info| info.read().materialized_view_base.as_ref().map(|base| base.read().mlog_id))
            .is_some_and(|mlog_id| mlog_id != 0)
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

    /// Go `TableInfo.GetPartitionInfo() != nil`.
    #[must_use]
    pub fn is_partitioned(&self) -> bool {
        self.table_info
            .as_ref()
            .is_some_and(|info| info.read().get_partition_info().is_some())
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

    /// Gives a copy of `TableInfo` a `PartitionInfo`, or removes it (fixtures).
    pub fn set_is_partitioned(&mut self, value: bool) {
        self.update_table_info(|info| {
            if !value {
                info.partition = None;
            } else if info.partition.is_none() {
                info.partition = Some(tidb_model::GoShared::new(tidb_model::PartitionInfo {
                    enable: true,
                    ..tidb_model::PartitionInfo::default()
                }));
            }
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

    /// Go `TryFastPlan`'s global-index guard: the partition info has
    /// `AddingDefinitions`, `NewPartitionIDs` or `DroppingDefinitions`.
    #[must_use]
    pub fn partition_is_reorganizing(&self) -> bool {
        self.table_info
            .as_ref()
            .and_then(|info| info.read().get_partition_info())
            .is_some_and(|partition| {
                let partition = partition.read();
                !partition.adding_definitions.is_empty()
                    || !partition.new_partition_ids.is_empty()
                    || !partition.dropping_definitions.is_empty()
            })
    }

    /// Go `buildDataSource`'s handle columns, as offsets: the `PKIsHandle`
    /// column, else the clustered PRIMARY KEY's columns
    /// (`tables.FindPrimaryIndex`); empty for a `_tidb_rowid` table.
    #[must_use]
    pub fn handle_col_offsets(&self) -> Vec<usize> {
        let pk_offset = self.table_info.as_ref().and_then(|info| {
            let info = info.read();
            info.pk_is_handle
                .then(|| info.get_pk_col_info())
                .flatten()
                .map(|column| column.read().offset as usize)
        });
        pk_offset
            .into_iter()
            .chain(self.common_handle_col_offsets())
            .collect()
    }

    /// Go `CommonHandleCols`' offsets: the clustered PRIMARY KEY's columns.
    #[must_use]
    pub fn common_handle_col_offsets(&self) -> Vec<usize> {
        self.common_handle_columns(|column| column.offset as usize)
    }

    /// Go `CommonHandleLens`, index-parallel to
    /// [`Self::common_handle_col_offsets`].
    #[must_use]
    pub fn common_handle_lens(&self) -> Vec<i64> {
        self.common_handle_columns(|column| column.length)
    }

    fn common_handle_columns<U>(&self, mut map: impl FnMut(&tidb_model::IndexColumn) -> U) -> Vec<U> {
        if !self.is_common_handle() {
            return Vec::new();
        }
        self.table_indices()
            .into_iter()
            .find(|index| index.read().primary)
            .map(|primary| {
                primary
                    .read()
                    .columns
                    .iter_deref()
                    .map(|column| map(&column.read()))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The source table's Go `TableInfo.ID`.
    #[must_use]
    pub fn table_id(&self) -> i64 {
        self.table_info.as_ref().map_or(0, |info| info.read().id)
    }

    /// The source table's Go `TableInfo.Name.O`.
    #[must_use]
    pub fn table_name(&self) -> tidb_ast::Name {
        // The model's shared name: no copy.
        self.table_info
            .as_ref()
            .map_or_else(tidb_ast::Name::default, |info| info.read().name.original_name())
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

    /// Go `TableInfo.TableCacheStatusType == model.TableCacheStatusEnable`.
    #[must_use]
    pub fn is_cache_enabled(&self) -> bool {
        self.table_info.as_ref().is_some_and(|info| {
            info.read().table_cache_status_type == tidb_model::TableCacheStatusType::ENABLE
        })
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
    pub fn update_table_info(&mut self, update: impl FnOnce(&mut TableInfo)) {
        let mut info = self
            .table_info
            .as_ref()
            .map(|info| info.read().clone())
            .unwrap_or_default();
        update(&mut info);
        self.table_info = Some(GoShared::new(info));
    }

    /// Go `TableInfo.Indices`, in declaration order.
    #[must_use]
    pub fn table_indices(&self) -> Vec<GoShared<tidb_model::IndexInfo>> {
        self.table_info
            .as_ref()
            .map(|info| info.read().indices.iter_deref().collect())
            .unwrap_or_default()
    }

    /// Points `TableInfo` at a copy whose `Indices` are `indexes`; the shared
    /// `TableInfo` is never written through.
    pub fn set_table_indices(&mut self, indexes: Vec<GoShared<tidb_model::IndexInfo>>) {
        let mut info = self
            .table_info
            .as_ref()
            .map(|info| info.read().clone())
            .unwrap_or_default();
        info.indices = GoSharedPointerSlice::from_handles(indexes.into_iter().map(Some).collect());
        self.table_info = Some(GoShared::new(info));
    }

    /// Whether the table has an available TiFlash replica, the one Go
    /// `getPossibleAccessPaths` generates a TiFlash path for.
    #[must_use]
    pub fn has_tiflash_replica(&self) -> bool {
        self.tiflash_replica()
            .is_some_and(|replica| replica.available)
    }

    /// The source table's Go `TableInfo.TiFlashReplica`. `READ_FROM_STORAGE` is resolved by the
    /// planner from it and the active query-block hints; it is not
    /// pre-resolved by the catalog.
    #[must_use]
    pub fn tiflash_replica(&self) -> Option<tidb_model::TiFlashReplicaInfo> {
        self.table_info
            .as_ref()
            .and_then(|info| info.read().tiflash_replica.as_ref().map(|replica| replica.read().clone()))
    }

    /// Sets `TableInfo.TiFlashReplica` on a copy.
    pub fn set_tiflash_replica(&mut self, replica: Option<tidb_model::TiFlashReplicaInfo>) {
        self.update_table_info(|info| info.tiflash_replica = replica.map(GoShared::new));
    }

    /// Attaches the metadata objects that Go's preprocessor records in
    /// `resolve.Context` for this infoschema table: the table's own
    /// `TableInfo` (Go `Table.Meta()`) when it has one, else one built from
    /// this source's columns and indexes.
    pub fn attach_resolve_metadata(
        &mut self,
        db_info: GoShared<DBInfo>,
        table_info: Option<GoShared<TableInfo>>,
    ) {
        self.db_info = Some(db_info);
        if let Some(table_info) = table_info {
            self.table_info = Some(table_info);
            return;
        }
        let columns = self
            .columns
            .iter()
            .map(|column| Some(column.info.clone()))
            .collect();
        // Fields a caller already set on it (indices, handle kind) stay.
        self.update_table_info(|info| {
            info.columns = GoSharedPointerSlice::from_handles(columns);
            info.state = SchemaState::PUBLIC;
        });
    }

    /// Go `HandleCols.IsInt()`: an int handle is a single-column,
    /// non-common-handle handle.
    #[must_use]
    pub fn handle_is_int(&self) -> bool {
        !self.is_common_handle() && self.handle_col_offsets().len() == 1
    }

    /// The column at `offset`, or `None` when the implementor handed back an
    /// offset outside its own column list.
    #[must_use]
    pub fn column_at(&self, offset: usize) -> Option<&SourceColumn> {
        self.columns.get(offset)
    }

    /// Go `TableInfo.FindPublicColumnByName`, case-insensitively.
    #[must_use]
    pub fn find_column(&self, name: &str) -> Option<&SourceColumn> {
        self.columns
            .iter()
            .find(|column| tidb_mysql::lowercase_equal(column.read().name.original(), name))
    }
}

/// Go `infoschema.InfoSchema`, narrowed to what the SELECT build path asks.
///
/// See this module's header for why the interface is this small.
pub trait TableSource {
    /// Go `SessionVars.CurrentDB`, used to qualify an unqualified table name.
    fn current_database(&self) -> &str;

    /// Go `tableHasDirtyContent(ctx, tableInfo)` (`planner/core/util.go:156`):
    /// whether the open transaction has staged a write under any of the given
    /// physical table ids (a partitioned table passes every partition's id,
    /// as Go checks each definition). A dirty table is read through a
    /// `LogicalUnionScan`.
    fn table_has_dirty_content(&self, _table_ids: &[i64]) -> bool {
        false
    }

    /// Go `is.TableByName(ctx, dbName, tblName)`, with the partition selection
    /// already made — see [`SourceTable`].
    ///
    /// Both names are matched case-insensitively, as Go does through `CIStr.L`.
    fn find_table(&self, db_name: &str, table_name: &str) -> Option<&SourceTable>;

    /// Go `InfoSchema.TableByName`: preserve lazy storage errors during planning.
    fn try_find_table(&self, db: &str, table: &str) -> Result<Option<&SourceTable>, tidb_terror::MysqlError> {
        Ok(self.find_table(db, table))
    }
    /// Go `InfoSchema.TableByName` for view metadata.
    fn try_find_view(&self, db: &str, table: &str) -> Result<Option<&SourceView>, tidb_terror::MysqlError> {
        Ok(self.find_view(db, table))
    }
    /// Go `DetachLocalTemporaryTableInfoSchema.TableByName`.
    fn try_find_table_ignoring_local_temporary(&self, db: &str, table: &str) -> Result<Option<&SourceTable>, tidb_terror::MysqlError> {
        Ok(self.find_table_ignoring_local_temporary(db, table))
    }


    /// Go `is.SchemaByName(dbName) != nil`, so an unknown DATABASE reports
    /// `ErrBadDB` rather than `ErrNoSuchTable`.
    fn database_exists(&self, db_name: &str) -> bool;

    /// Whether the statement carries a `HYPO_INDEX` hint (Go
    /// `StmtCtx.HintedHypoIndexes`) and is no EXPLAIN, which
    /// `getPossibleAccessPaths` warns about.
    fn hypo_index_hint_outside_explain(&self) -> bool {
        false
    }

    /// Go `SessionVars.HypoIndexes[dbName.L][tblInfo.Name.L]`, read by
    /// `getPossibleAccessPaths` only under `StmtCtx.InExplainStmt`; a source
    /// outside an `EXPLAIN` answers none. Each comes back as the index Go
    /// built for it (`BuildIndexInfo`, no id allocated).
    fn hypo_indexes(&self, _db_name: &str, _table_name: &str) -> Vec<tidb_model::GoShared<tidb_model::IndexInfo>> {
        Vec::new()
    }

    /// Go `buildDataSource`'s EXPLAIN substitution (c09f6278deb):
    /// `GetHypoIndexTableInfo` added hidden columns for the session's
    /// hypothetical expression indexes on `table`, so it is planned as
    /// `TableFromMeta` of that table info. `None`: plan `table` as it is.
    fn hypo_source_table(&self, _db_name: &str, _table: &SourceTable) -> Option<SourceTable> {
        None
    }

    /// Go `UsedHypoTiFlashReplicas`: the session declared a hypothetical
    /// TiFlash replica for this table and the statement is an `EXPLAIN`.
    fn uses_hypo_tiflash_replicas(&self, _db_name: &str, _table_name: &str) -> bool {
        false
    }

    /// Go `domain.GetDomain(ctx).InfoSchema()`, snapshotted at the statement
    /// boundary. Test/internal sources without a session have no domain.
    fn latest_index_schema(&self) -> Option<&LatestIndexSchema> {
        None
    }

    /// Go `b.is.SchemaMetaVersion()`: the version of the schema the
    /// statement plans against.
    fn schema_meta_version(&self) -> u64 {
        0
    }

    /// Whether no column has a masking policy, known without loading any
    /// ([`Self::masking_policy_by_table_column`] would find none).
    fn known_without_masking_policies(&self) -> bool {
        false
    }

    /// Go `b.is.MaskingPolicyByTableColumn(ctx, tableID, columnID)`: the
    /// masking policy on a table column. A catalog without the masking policy
    /// cache has none.
    ///
    /// # Errors
    ///
    /// The policies could not be loaded.
    fn masking_policy_by_table_column(
        &self,
        _table_id: i64,
        _column_id: i64,
    ) -> Result<Option<tidb_model::MaskingPolicyInfo>, tidb_terror::MysqlError> {
        Ok(None)
    }

    /// Go `tableInfo.IsView()` plus `tableInfo.View`
    /// (`logical_plan_builder.go:5047`): the stored definition
    /// `BuildDataSourceFromView` expands.
    ///
    /// The default is `None` — an implementor that has no views at all needs
    /// no view arm, and a `find_table` hit continues to mean a real table.
    fn find_view(&self, _db_name: &str, _view_name: &str) -> Option<&SourceView> {
        None
    }

    /// Go `tableInfo.IsSequence()` for the table `db_name`.`table_name`: the
    /// sequence's stored name (Go `TableInfo.Name`) when it is one, which
    /// `buildDataSource` reads as a one-row `TableDual`. Sequences are not in
    /// [`Self::find_table`], whose hits are tables with rows and columns.
    fn find_sequence(&self, _db_name: &str, _table_name: &str) -> Option<&str> {
        None
    }

    /// Go `TableInfo.ID` of the sequence [`Self::find_sequence`] resolves.
    fn sequence_id(&self, _db_name: &str, _table_name: &str) -> Option<i64> {
        None
    }

    /// [`Self::find_table`] over Go's `temptable.DetachLocalTemporaryTableInfoSchema`:
    /// a session's local temporary table neither resolves nor hides the
    /// permanent table it shadows. Tables inside a view resolve this way.
    fn find_table_ignoring_local_temporary(
        &self,
        db_name: &str,
        table_name: &str,
    ) -> Option<&SourceTable> {
        self.find_table(db_name, table_name)
            .filter(|table| !table.is_local_temporary())
    }

    /// Go `TableByName` on the detached schema, retaining lazy loader errors.
    fn try_find_view_ignoring_local_temporary(&self, db: &str, table: &str) -> Result<Option<&SourceView>, tidb_terror::MysqlError> {
        Ok(self.find_view_ignoring_local_temporary(db, table))
    }

    /// Go `privilege.GetPrivilegeManager(b.ctx)`, which the planner asks for a
    /// `SQL SECURITY DEFINER` view's definer. `None` is Go's nil manager: no
    /// privilege is enforced, so nothing is verified.
    fn privilege_verifier(&self) -> Option<&dyn PrivilegeVerifier> {
        None
    }

    /// Go `tryLockMDLAndUpdateSchemaIfNecessary` as `buildDataSource` calls
    /// it: the table `table_id` joins the statement's metadata-lock map
    /// (`GetRelatedTableForMDL`). The default records nothing, a source with
    /// no transaction to lock for.
    fn record_related_table_for_mdl(&self, _table_id: i64) {}

    /// Go `tryLockMDLAndUpdateSchemaIfNecessary`'s deferred
    /// `StmtCtx.RelatedTableIDs[id]`: every object `buildDataSource` resolves
    /// joins the statement's related tables. The default records nothing.
    fn record_related_table(&self, _table_id: i64) {}

    /// [`Self::find_view`] over the same detached schema.
    fn find_view_ignoring_local_temporary(
        &self,
        db_name: &str,
        view_name: &str,
    ) -> Option<&SourceView> {
        self.find_view(db_name, view_name)
    }
}

/// Go `model.ViewInfo` plus the `TableInfo` fields
/// `BuildDataSourceFromView`/`buildProjUponView` read off the view itself.
///
/// The definition arrives as SQL TEXT, exactly as Go stores it: the view
/// expander re-parses it so that the body resolves in the view's own schema
/// rather than the reader's.
#[derive(Clone, Debug, Default)]
pub struct SourceView {
    /// Go `dbName.O`.
    pub db_name: String,
    /// Go `TableInfo.Name.O`.
    pub view_name: String,
    /// Go `TableInfo.View.SelectStmt`.
    pub select_sql: String,
    /// Go `TableInfo.ID`; zero for a view with no stored id.
    pub table_id: i64,
    /// Go `TableInfo.View.Cols`: the ORIGIN column names of the underlying
    /// `SELECT` as they stood at `CREATE VIEW`. Empty when the view stores
    /// none, which is the modern shape.
    pub view_cols: Vec<String>,
    /// Go `TableInfo.Cols()`: the view's own columns, whose names the
    /// projection presents.
    pub columns: Vec<SourceColumn>,
    /// Go `TableInfo.View.Definer`: the account a `DEFINER` view is verified as.
    pub definer_user: String,
    /// The definer's host.
    pub definer_host: String,
    /// Go `TableInfo.View.Security == ast.SecurityDefiner`.
    pub security_definer: bool,
    /// The view's schema and its own metadata, as the preprocessor resolves
    /// its name to them.
    pub db_info: Option<tidb_model::GoShared<tidb_model::DBInfo>>,
    /// See [`Self::db_info`].
    pub table_info: Option<tidb_model::GoShared<tidb_model::TableInfo>>,
}

#[cfg(test)]
mod tests {
    use super::{SourceColumn, SourceTable};
    use tidb_datatype::{FieldType, FieldTypeCode};

    fn column(offset: usize, name: &str) -> SourceColumn {
        tidb_table::column::Column {
            info: tidb_model::GoShared::new({
                let info = tidb_model::ColumnInfo {
                    id: offset as i64 + 1,
                    name: tidb_ast::CiString::new(name.to_owned()),
                    offset: (offset) as i64,
                    field_type: FieldType::new(FieldTypeCode::LongLong),
                    state: tidb_model::SchemaState::PUBLIC,
                    ..tidb_model::ColumnInfo::default()
                };
                info
            }),
            generated: None,
            default_value: None,
            origin_default: None,
        }
    }

    /// `t (a BIGINT PRIMARY KEY, b BIGINT)`: `a` is the int handle.
    fn table() -> SourceTable {
        let columns = vec![column(0, "a"), column(1, "b")];
        columns[0]
            .info
            .write()
            .add_flag(u64::from(tidb_datatype::FieldTypeFlags::PRI_KEY));
        let mut table = SourceTable {
            db_name: "test".to_owned(),
            physical_table_id: 7,
            columns: std::sync::Arc::new(columns),
            ..SourceTable::default()
        };
        let infos: Vec<_> = table.columns.iter().map(|column| Some(column.info.clone())).collect();
        table.update_table_info(|info| {
            info.id = 7;
            info.name = tidb_ast::CiString::new("t");
            info.pk_is_handle = true;
            info.columns = tidb_model::GoSharedPointerSlice::from_handles(infos);
        });
        table
    }

    #[test]
    fn test_handle_is_int_matches_go_is_int() {
        let mut tbl = table();
        assert!(tbl.handle_is_int());

        // A common handle is never an int handle, however many columns it has.
        tbl.set_is_common_handle(true);
        assert!(!tbl.handle_is_int());

        // Neither is a multi-column handle, nor a handle-less table.
        let index_column = |offset: i64| tidb_model::IndexColumn {
            offset,
            length: tidb_datatype::UNSPECIFIED_LENGTH,
            ..tidb_model::IndexColumn::default()
        };
        tbl.set_pk_is_handle(false);
        tbl.set_table_indices(vec![tidb_model::GoShared::new(tidb_model::IndexInfo {
            primary: true,
            columns: vec![index_column(0), index_column(1)].into(),
            ..tidb_model::IndexInfo::default()
        })]);
        assert_eq!(tbl.handle_col_offsets(), [0, 1]);
        assert!(!tbl.handle_is_int());
        tbl.set_is_common_handle(false);
        assert!(tbl.handle_col_offsets().is_empty());
        assert!(!tbl.handle_is_int());
    }

    #[test]
    fn test_find_column_is_case_insensitive() {
        let tbl = table();
        assert_eq!(tbl.find_column("A").map(|c| c.read().offset), Some(0));
        assert_eq!(tbl.find_column("b").map(|c| c.read().offset), Some(1));
        assert!(tbl.find_column("c").is_none());
        assert_eq!(tbl.column_at(1).map(|c| c.read().name.original().to_owned()).as_deref(), Some("b"));
        assert!(tbl.column_at(9).is_none());
    }
}

/// Go `privilege.Manager.RequestVerificationWithUser`, which the planner asks
/// while it expands a `SQL SECURITY DEFINER` view (`pm.RequestVerificationWithUser`).
pub trait PrivilegeVerifier {
    /// Whether `user`@`host` -- matched against the stored accounts by host
    /// pattern -- holds `privilege` on `database`.`table`.
    fn verify_with_user(
        &self,
        user: &str,
        host: &str,
        database: &str,
        table: &str,
        column: &str,
        privilege: PrivilegeType,
    ) -> bool;

    /// Go `privilege.Manager.RequestVerification(activeRoles, ...)`: whether
    /// the session's own account, with its active roles, holds `privilege`
    /// on `database`.`table`.
    fn request_verification(
        &self,
        database: &str,
        table: &str,
        column: &str,
        privilege: PrivilegeType,
    ) -> bool;
}

/// The latest domain infoschema (Go `sctx.GetLatestInfoSchema()`) as one
/// statement reads it: the fields Go `GetLatestIndexInfo` reads, and the
/// tables `planner/core`'s codec helpers read (`TIDB_DECODE_KEY`,
/// `TIDB_ENCODE_RECORD_KEY`, `TIDB_ENCODE_INDEX_KEY`). Immutable, so
/// evaluation never locks the domain's catalog (planning may hold it while it
/// folds constants).
#[derive(Clone, Debug, Default)]
pub struct LatestIndexSchema {
    /// Go `InfoSchema.SchemaMetaVersion()`.
    pub schema_meta_version: u64,
    /// The indexes of tables the domain's infoschema does not hold (the
    /// session's local temporary tables), by table ID.
    pub table_indexes: BTreeMap<i64, Vec<tidb_model::GoShared<tidb_model::IndexInfo>>>,
    /// Go V2's lazy TableByID at the latest schema timestamp.
    pub lazy: Option<crate::infoschema_v2::InfoSchemaV2>,
    /// Go `InfoSchema.TableByName` / `FindTableByTblOrPartID` as the codec
    /// helpers call them.
    pub codec: std::sync::Arc<crate::TidbDecodeKeySnapshot>,
    /// Go `InfoSchema.ResourceGroupByName(name).GetBurstLimitAdjusted()`,
    /// by lower-cased group name, as `resourceGroupAllowsPagingSizeBytes`
    /// reads it.
    pub resource_group_burst_limits: BTreeMap<String, i64>,
}
impl LatestIndexSchema {
    /// Go `GetLatestIndexInfo`: retrieve only this logical table's indexes.
    pub fn indexes_for_table(&self, id: i64) -> Option<Vec<tidb_model::GoShared<tidb_model::IndexInfo>>> {
        self.table_indexes
            .get(&id)
            .cloned()
            .or_else(|| {
                let table = self.codec.table_by_id(id).filter(|table| table.table_id() == id)?;
                Some(table.read_meta().indices.iter_deref().collect())
            })
            .or_else(|| self.lazy.as_ref()?.table_by_id(id, None).map(|t| t.info.read().indices.iter_deref().collect()))
    }
}

/// Go `sctx.GetLatestInfoSchema()` as `metabuild.WithInfoSchema` keeps it
/// (`pkg/ddl/metabuild.go`): the same latest domain infoschema.
impl tidb_infoschema_context::MetaOnlyInfoSchema for LatestIndexSchema {
    fn schema_meta_version(&self) -> i64 {
        // Go's `SchemaMetaVersion` is an `int64`; this field holds the same
        // non-negative version.
        self.schema_meta_version as i64
    }
}
