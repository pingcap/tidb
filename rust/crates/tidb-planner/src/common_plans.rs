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

//! Go `base.Plan` as `PlanBuilder.Build` and `planner.Optimize` return it,
//! and the plans of `pkg/planner/core/common_plans.go` that are not
//! operator trees.
//!
//! SEED: the common plans grow here as the statements that build them move
//! onto the planner.

use tidb_datatype::FieldName;
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;

use tidb_planner_core_operator_logicalop::LogicalPlan;
use tidb_planner_core_operator_physicalop::PhysicalPlan;

/// Go `ShowNextRowID` (`common_plans.go:83`): `SHOW TABLE t NEXT_ROW_ID`,
/// with `buildShowNextRowID`'s schema.
#[derive(Clone, Debug)]
pub struct ShowNextRowID {
    /// Go `TableName`, as its name path (`schema, table` once preprocessed).
    pub table_name: Vec<String>,
    /// Go `SimpleSchemaProducer`'s schema.
    pub schema: Schema,
    /// Go `SimpleSchemaProducer`'s output names.
    pub names: Vec<FieldName>,
}

/// Go `DistributeTable` (`common_plans.go`): `DISTRIBUTE TABLE`'s target and
/// options, with `buildDistributeTableSchema`'s one `JOB_ID` column.
#[derive(Clone, Debug)]
pub struct DistributeTable {
    /// Go `TableInfo`.
    pub table_info: tidb_model::GoShared<tidb_model::TableInfo>,
    /// The table's schema name (Go `getSchemaName(is, TableInfo.DBID)`).
    pub db_name: String,
    /// Go `PartitionNames`.
    pub partition_names: Vec<tidb_ast::CiString>,
    /// Go `Engine`.
    pub engine: String,
    /// Go `Rule`.
    pub rule: String,
    /// Go `Timeout`.
    pub timeout: String,
}

/// Go `SetConfig` (`common_plans.go`): `SET CONFIG <type | instance>
/// <name> = <value>`, its value rewritten as an expression.
#[derive(Clone, Debug)]
pub struct SetConfig {
    /// Go `Type`: the component (`tikv`, `pd`, ...), or empty.
    pub tp: String,
    /// Go `Instance`: the `host:port`, or empty.
    pub instance: String,
    /// Go `Name`.
    pub name: String,
    /// Go `Value`.
    pub value: tidb_expr::expression::Expression,
}

/// Go `expression.VarAssignment`: one assignment of a planned `SET`.
#[derive(Clone, Debug)]
pub struct VarAssignment {
    /// Go `Name`, as the statement spelled it (a system variable's name is
    /// already lowercased by the parser).
    pub name: String,
    /// Go `Expr`: the rewritten value; `None` exactly when `is_default`.
    pub expr: Option<Expression>,
    /// Go `IsDefault`.
    pub is_default: bool,
    /// Go `IsGlobal`.
    pub is_global: bool,
    /// Go `IsSystem`.
    pub is_system: bool,
    /// Go `IsInstance`.
    pub is_instance: bool,
    /// Go `ExtendValue`'s string: `SET NAMES cs COLLATE co`'s collation.
    pub extend_value: Option<String>,
}

/// Go `Set` (`common_plans.go:256`): the plan of a `SET` statement.
#[derive(Clone, Debug, Default)]
pub struct Set {
    /// Go `VarAssigns`.
    pub var_assigns: Vec<VarAssignment>,
}

/// Go `Simple` (`common_plans.go`): a statement `SimpleExec` runs, as
/// `buildSimple` admitted it.
#[derive(Clone, Debug)]
pub struct Simple {
    /// Go `Statement`.
    pub statement: tidb_ast::Stmt,
    /// Go `StaleTxnStartTS`, for `BEGIN ... AS OF`.
    pub stale_txn_start_ts: u64,
}

/// Go `AlterDDLJobThread`: alter reorg worker count.
pub const ALTER_DDL_JOB_THREAD: &str = "thread";
/// Go `AlterDDLJobBatchSize`: alter reorg batch size.
pub const ALTER_DDL_JOB_BATCH_SIZE: &str = "batch_size";
/// Go `AlterDDLJobMaxWriteSpeed`: alter reorg max write speed.
pub const ALTER_DDL_JOB_MAX_WRITE_SPEED: &str = "max_write_speed";

/// Go `allowedAlterDDLJobParams`.
pub(crate) const ALLOWED_ALTER_DDL_JOB_PARAMS: [&str; 3] =
    [ALTER_DDL_JOB_THREAD, ALTER_DDL_JOB_BATCH_SIZE, ALTER_DDL_JOB_MAX_WRITE_SPEED];

/// Go `AlterDDLJobOpt`: one alter ddl job option.
#[derive(Clone, Debug)]
pub struct AlterDdlJobOpt {
    /// Go `Name`.
    pub name: String,
    /// Go `Value`: the option's rewritten literal.
    pub value: Option<Expression>,
}

/// Go `AlterDDLJob`: the plan of `ADMIN ALTER DDL JOBS`.
#[derive(Clone, Debug)]
pub struct AlterDdlJob {
    /// Go `JobID`.
    pub job_id: i64,
    /// Go `Options`.
    pub options: Vec<AlterDdlJobOpt>,
}

/// Go `DDL` (`common_plans.go`): a DDL statement `DDLExec` runs.
#[derive(Clone, Debug)]
pub struct Ddl {
    /// Go `Statement`.
    pub statement: tidb_ast::Stmt,
}

/// Go `SQLBindOpType`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SqlBindOp {
    /// Go `OpSQLBindCreate` (and `buildCreateBindPlanFromPlanDigest`'s
    /// `OpSQLBindCreateByPlanDigest`).
    Create,
    /// Go `OpSQLBindDrop` / `OpSQLBindDropByDigest`.
    Drop,
    /// Go `OpFlushBindings`.
    FlushBindings,
    /// Go `OpReloadBindings`.
    ReloadBindings,
    /// Go `OpReloadClusterBindings`.
    ReloadClusterBindings,
    /// Go `OpSetBindingStatus` / `OpSetBindingStatusByDigest`.
    SetBindingStatus,
}

/// Go `SQLBindPlan`: a binding statement for `SQLBindExec`, carrying the
/// statement it was built from.
#[derive(Clone, Debug)]
pub struct SqlBindPlan {
    /// Go `SQLBindOp`.
    pub op: SqlBindOp,
    /// The binding statement (`CREATE` / `DROP` / `SET BINDING`), `None` for
    /// the ADMIN binding maintenance ops.
    pub statement: Option<tidb_ast::AdminStmt>,
}

/// Go `LoadDataOpt`: an option after expression rewriting.
#[derive(Clone, Debug)]
pub struct LoadDataOpt {
    pub name: String,
    pub value: Option<Expression>,
}

/// Go `ImportInto` (`pkg/planner/core/common_plans.go`).
#[derive(Clone, Debug)]
pub struct ImportInto {
    pub table: tidb_resolve::TableNameW,
    pub column_assignments: Vec<tidb_ast::Assignment>,
    pub columns_and_user_vars: Vec<tidb_ast::ColumnOrUserVar>,
    pub path: String,
    pub format: Option<String>,
    pub options: Vec<LoadDataOpt>,
    pub gen_cols: Vec<Expression>,
    pub stmt: String,
    /// Logical while building, physical before the executor receives it.
    pub select_plan: Option<Box<Plan>>,
    pub schema: Schema,
    pub names: Vec<FieldName>,
}

/// Go master `DryRunRefreshMaterializedView`: a refresh dry-run statement.
#[derive(Clone, Debug)]
pub struct DryRunRefreshMaterializedView {
    pub statement: tidb_ast::RefreshMaterializedViewStmt,
    pub schema: Schema,
    pub names: Vec<FieldName>,
}

/// Go master `ProfileRefreshMaterializedView`: a refresh profile statement.
#[derive(Clone, Debug)]
pub struct ProfileRefreshMaterializedView {
    pub statement: tidb_ast::RefreshMaterializedViewStmt,
    pub schema: Schema,
    pub names: Vec<FieldName>,
}

/// Go `base.Plan`: an operator tree before or after optimization, or one of
/// the common plans.
#[derive(Clone, Debug)]
pub enum Plan {
    /// Go `ImportInto`.
    ImportInto(Box<ImportInto>),
    /// Go master `RefreshMaterializedView`.
    RefreshMaterializedView(Box<tidb_ast::RefreshMaterializedViewStmt>),
    /// Go master `DryRunRefreshMaterializedView`.
    DryRunRefreshMaterializedView(Box<DryRunRefreshMaterializedView>),
    /// Go master `ProfileRefreshMaterializedView`.
    ProfileRefreshMaterializedView(Box<ProfileRefreshMaterializedView>),
    /// Go master `PurgeMaterializedViewLog`.
    PurgeMaterializedViewLog(Box<tidb_ast::PurgeMaterializedViewLogStmt>),
    /// Go master `CompareMaterializedView`.
    CompareMaterializedView(Box<tidb_ast::CompareMaterializedViewStmt>),
    /// Go master `MViewDeltaMerge`: FAST refresh's merge.
    MViewDeltaMerge(Box<MViewDeltaMerge>),
    /// Go master `MViewCompleteDeltaApply`: COMPLETE DELTA APPLY's diff
    /// source and the layout its executor writes the view from. The diff
    /// SELECT is optimized where this tier's executor plans queries.
    MViewCompleteDeltaApply(Box<MViewCompleteDeltaApply>),
    /// A logical operator tree (Go `base.LogicalPlan`).
    Logical(LogicalPlan),
    /// A physical operator tree (Go `base.PhysicalPlan`).
    Physical(PhysicalPlan),
    /// Go `ShowNextRowID`.
    ShowNextRowID(ShowNextRowID),
    /// Go `Set`.
    Set(Set),
    /// Go `Simple`.
    Simple(Box<Simple>),
    /// Go `DDL`.
    Ddl(Box<Ddl>),
    /// Go `CheckTable` / `CheckIndexRange` (`ADMIN CHECK TABLE | INDEX`).
    CheckTable(Box<tidb_ast::AdminCheckStmt>),
    /// Go `RecoverIndex`.
    RecoverIndex(Box<tidb_ast::AdminRecoverIndexStmt>),
    /// Go `CleanupIndex`.
    CleanupIndex(Box<tidb_ast::AdminRecoverIndexStmt>),
    /// Go `ChecksumTable`.
    ChecksumTable(Box<tidb_ast::AdminChecksumStmt>),
    /// Go `ShowDDL`.
    ShowDdl,
    /// Go `ShowDDLJobQueries` / `ShowDDLJobQueriesWithRange`.
    ShowDdlJobQueries(Box<tidb_ast::AdminShowDdlJobQueriesStmt>),
    /// Go `ShowSlow`.
    ShowSlow(Box<tidb_ast::AdminShowSlowStmt>),
    /// Go `CancelDDLJobs` / `PauseDDLJobs` / `ResumeDDLJobs`.
    DdlJobControl(Box<tidb_ast::AdminDdlJobControlStmt>),
    /// Go `AlterDDLJob`.
    AlterDdlJob(AlterDdlJob),
    /// Go `ReloadExprPushdownBlacklist`.
    ReloadExprPushdownBlacklist,
    /// Go `ReloadOptRuleBlacklist`.
    ReloadOptRuleBlacklist,
    /// Go `AdminPlugins`.
    AdminPlugins {
        /// Go `Action == Enable`.
        enable: bool,
        /// Go `Plugins`.
        plugins: Vec<String>,
    },
    /// Go `AdminShowBDRRole`.
    AdminShowBdrRole,
    /// Go `WorkloadRepoCreate`.
    WorkloadRepoCreate,
    /// Go `SQLBindPlan`.
    SqlBind(Box<SqlBindPlan>),
    /// Go `LoadStats`.
    LoadStats(Box<tidb_ast::LoadStatsStmt>),
    /// Go `LockStats`.
    LockStats(Box<tidb_ast::StatsLockStmt>),
    /// Go `UnlockStats`.
    UnlockStats(Box<tidb_ast::StatsLockStmt>),
    /// Go `Traffic`.
    Traffic(Box<tidb_ast::TrafficStmt>),
    /// Go `PlanReplayer`.
    PlanReplayer(Box<tidb_ast::PlanReplayerStmt>),
    /// Go `SetConfig`.
    SetConfig(Box<SetConfig>),
    /// Go `DistributeTable`.
    DistributeTable(Box<DistributeTable>),
    /// Go `SplitRegion` / `SplitIndexRegion`.
    SplitRegion(Box<tidb_ast::SplitRegionStmt>),
    /// Go `Analyze`.
    Analyze(Box<crate::plan_builder::analyze::Analyze>),
    /// Go `RecommendIndexPlan`.
    RecommendIndex(Box<tidb_ast::RecommendIndexStmt>),
    /// Go `CompactTable` (`buildCompactTable`), over the preprocessed
    /// statement's table.
    CompactTable(Box<tidb_ast::CompactTableStmt>),
    /// Go `Explain` (`buildExplain`).
    Explain(Box<tidb_ast::ExplainStmt>),
    /// Go `ExplainFor` (`buildExplainFor`).
    ExplainFor(Box<tidb_ast::ExplainForStmt>),
    /// Go `Trace` (`buildTrace`).
    Trace(Box<tidb_ast::TraceStmt>),
}

/// Go master `MViewDeltaMerge`: FAST refresh's merge of the log window into
/// the view.
///
/// The plan builder names the view and the window; the optimizer
/// (`buildRefreshMaterializedViewImplement`'s optimization, which this tier
/// runs where its optimizer lives) fills [`Self::planned`] before the
/// statement executes or is explained.
#[derive(Clone, Debug)]
pub struct MViewDeltaMerge {
    /// The view's schema.
    pub database: String,
    /// The view's name.
    pub name: String,
    /// Go `mview.BuildOptions`: the log window.
    pub options: crate::mview::BuildOptions,
    /// Go `MLogRetainedLowerTSO`.
    pub mlog_retained_lower_tso: u64,
    /// Go `RegisteredMLogIDs`.
    pub registered_mlog_ids: Vec<i64>,
    /// Go's planned fields.
    pub planned: Option<Box<MViewDeltaMergePlanned>>,
}

/// Go master `MViewDeltaMerge`'s planned fields.
#[derive(Clone, Debug)]
pub struct MViewDeltaMergePlanned {
    /// Go `mview.Build`'s answer: `MVTableID`, `BaseTableID`, `MLogTableID`,
    /// `MVColumnCount`, `DeltaColumnCount`, `MVTablePKCols`,
    /// `GroupKeyMVOffsets`, `CountStarMVOffset` and `AggInfos`.
    pub build: crate::mview::BuildResult,
    /// Go `Source` under the merge operator, as EXPLAIN shows it.
    pub root: PhysicalPlan,
    /// Go `MLogEmpty`.
    pub mlog_empty: bool,
    /// Go `FullUpdateInnerSource` .. `FullUpdateSnapshot`.
    pub full_update: Option<MViewFullUpdateLookup>,
}

/// Go master `mvFullUpdateLookupTemplate` as `MViewDeltaMerge` keeps it: the
/// MIN / MAX fallback's lookup child, the template IndexJoin it came from,
/// and how its output maps onto the view.
#[derive(Clone, Debug)]
pub struct MViewFullUpdateLookup {
    /// Go `FullUpdateInnerSource`.
    pub inner: PhysicalPlan,
    /// The template IndexJoin: Go `FullUpdateIndexRanges` and
    /// `FullUpdateKeyOff2IdxOff`.
    pub join: tidb_planner_core_operator_physicalop::PhysicalIndexJoin,
    /// Go `FullUpdateKeyResultColIdxes`: each join key's column in the inner
    /// output.
    pub key_result_col_idxes: Vec<usize>,
    /// Go `FullUpdateOutputMVOffsets`: the view offset of each inner output
    /// column.
    pub output_mv_offsets: Vec<usize>,
    /// Go `FullUpdateSnapshot`: an AS OF target's timestamp and schema.
    pub snapshot: Option<DataReaderSnapshot>,
}

impl MViewFullUpdateLookup {
    /// Go `FullUpdateInnerColumnCount`.
    #[must_use]
    pub fn inner_column_count(&self) -> usize {
        self.inner.schema().map_or(0, |schema| schema.columns.len())
    }

    /// Go `FullUpdateKeyOff2IdxOff`.
    #[must_use]
    pub fn key_off2_idx_off(&self) -> &[i64] {
        &self.join.key_off2_idx_off
    }
}

/// Go `DataReaderSnapshot`: the timestamp and schema a reader reads at.
#[derive(Clone, Debug)]
pub struct DataReaderSnapshot {
    /// Go `TS`.
    pub ts: u64,
    /// Go `InfoSchema`.
    pub info_schema: tidb_infoschema::SessionExtendedInfoSchema,
}

/// Go master `MViewCompleteDeltaApply`.
#[derive(Clone, Debug)]
pub struct MViewCompleteDeltaApply {
    /// The view's schema and name.
    pub database: String,
    /// The view's name.
    pub name: String,
    /// Go `mview.BuildCompleteDiffSource`'s answer.
    pub diff: crate::mview::CompleteDiffBuildResult,
    /// Go `Source` under the apply operator, as EXPLAIN shows it, which the
    /// optimizer fills (see [`MViewDeltaMerge`]).
    pub root: Option<PhysicalPlan>,
}

/// Go `IsPointGetWithPKOrUniqueKeyByAutoCommit` (`common_plans.go`): whether
/// `plan` reads one row by its primary key or a unique key in a single read,
/// so an autocommit statement may read it at `math.MaxUint64`.
/// `auto_commit_txn` is Go `IsAutoCommitTxn(vars)`.
#[must_use]
pub fn is_point_get_with_pk_or_unique_key_by_auto_commit(auto_commit_txn: bool, plan: &PhysicalPlan) -> bool {
    if !auto_commit_txn {
        return false;
    }

    // check plan
    let plan = match plan {
        PhysicalPlan::Projection(_) => match plan.children().first() {
            Some(child) => child,
            None => return false,
        },
        plan => plan,
    };

    match plan {
        PhysicalPlan::IndexReader(reader) => reader
            .index_plans()
            .first()
            .is_some_and(|index_scan| matches!(index_scan, PhysicalPlan::IndexScan(scan) if scan.is_point_get_by_unique_key())),
        PhysicalPlan::TableReader(reader) => {
            let Some(PhysicalPlan::TableScan(table_scan)) = reader.table_plans().first().copied() else {
                return false;
            };
            let is_point_range =
                table_scan.ranges.len() == 1 && table_scan.ranges[0].is_point_non_nullable();
            if !is_point_range {
                return false;
            }
            let mut pk_length = 1;
            if let Some(table) = &table_scan.table {
                let table = table.read();
                if table.is_common_handle {
                    pk_length = tidb_table::tables::scan_from_infos::find_primary_index(&table)
                        .map_or(0, |pk_idx| pk_idx.read().columns.len());
                }
            }
            table_scan.ranges[0].low_val.len() == pk_length
        }
        PhysicalPlan::PointGet(point) => {
            // If the PointGetPlan needs to read data using unique index (double read), we
            // can't use max uint64, because using math.MaxUint64 can't guarantee repeatable-read
            // and the data and index would be inconsistent!
            // If the PointGetPlan needs to read data from Cache Table, we can't use max uint64,
            // because math.MaxUint64 always make cacheData invalid.
            let table = point.tbl_info.as_ref().map(|table| table.read());
            let no_second_read = point.index_id.is_none_or(|index_id| {
                table.as_ref().is_some_and(|table| {
                    table.is_common_handle
                        && table
                            .find_index_by_id(index_id)
                            .is_some_and(|index| index.read().primary)
                })
            });
            if !no_second_read {
                return false;
            }
            if table
                .as_ref()
                .is_some_and(|table| table.table_cache_status_type != tidb_model::TableCacheStatusType::DISABLE)
            {
                return false;
            }
            true
        }
        _ => false,
    }
}

/// Go `ExplainRUOperatorResult`: the finalized RU projection for one
/// flat-plan occurrence, aligned with the forest the statement-RU calculator
/// walked (Go keeps the `*FlatOperator`; here the result sits at the
/// operator's index in its tree).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct ExplainRuOperatorResult {
    /// Go `SelfRU`.
    pub self_ru: f64,
    /// Go `CumRU`.
    pub cum_ru: f64,
}

/// Go `ExplainRUResult`: the occurrence-preserving RU EXPLAIN result the
/// statement-RU calculator produces. `total_ru` is the whole-statement
/// denominator, not reconstructed from the operators' cumulative values.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ExplainRuResult {
    /// Go `TotalRU`.
    pub total_ru: f64,
    /// Go `Main`.
    pub main: Vec<ExplainRuOperatorResult>,
    /// Go `CTEs`.
    pub ctes: Vec<Vec<ExplainRuOperatorResult>>,
    /// Go `ScalarSubQueries`.
    pub scalar_sub_queries: Vec<Vec<ExplainRuOperatorResult>>,
}

impl ExplainRuResult {
    /// Go `NewExplainRUResult`: an occurrence-aligned result for `flat`.
    #[must_use]
    pub fn new(flat: &crate::flat_plan::FlatPhysicalPlan<'_>) -> Self {
        let new_tree = |tree: &crate::flat_plan::FlatPlanTree<'_>| vec![ExplainRuOperatorResult::default(); tree.len()];
        Self {
            total_ru: 0.0,
            main: new_tree(&flat.main),
            ctes: flat.ctes.iter().map(new_tree).collect(),
            scalar_sub_queries: flat.scalar_sub_queries.iter().map(new_tree).collect(),
        }
    }
}
