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

use crate::show_schema::{self, PlanSchema};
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
    /// Go `Name`.
    pub name: String,
    /// Go `Value`.
    pub value: Option<Expression>,
}

/// Go `ImportInto` (`pkg/planner/core/common_plans.go`).
#[derive(Clone, Debug)]
pub struct ImportInto {
    /// Go `physicalSchemaProducer`'s base: the operator's id.
    pub base: tidb_planner_core_operator_physicalop::BasePhysicalPlan,
    /// Go `Table`.
    pub table: tidb_resolve::TableNameW,
    /// Go `ColumnAssignments`.
    pub column_assignments: Vec<tidb_ast::Assignment>,
    /// Go `ColumnsAndUserVars`.
    pub columns_and_user_vars: Vec<tidb_ast::ColumnOrUserVar>,
    /// Go `Path`.
    pub path: String,
    /// Go `Format`.
    pub format: Option<String>,
    /// Go `Options`.
    pub options: Vec<LoadDataOpt>,
    /// Go `GenCols`.
    pub gen_cols: Vec<Expression>,
    /// Go `Stmt`.
    pub stmt: String,
    /// Logical while building, physical before the executor receives it.
    pub select_plan: Option<Box<Plan>>,
    /// The statement's result schema.
    pub schema: Schema,
    /// The result columns' names.
    pub names: Vec<FieldName>,
}

/// Go master `DryRunRefreshMaterializedView`: a refresh dry-run statement.
#[derive(Clone, Debug)]
pub struct DryRunRefreshMaterializedView {
    /// Go `Statement`.
    pub statement: tidb_ast::RefreshMaterializedViewStmt,
    /// The statement's result schema.
    pub schema: Schema,
    /// The result columns' names.
    pub names: Vec<FieldName>,
}

/// Go master `ProfileRefreshMaterializedView`: a refresh profile statement.
#[derive(Clone, Debug)]
pub struct ProfileRefreshMaterializedView {
    /// Go `Statement`.
    pub statement: tidb_ast::RefreshMaterializedViewStmt,
    /// The statement's result schema.
    pub schema: Schema,
    /// The result columns' names.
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

impl Plan {
    /// Go `base.Plan`'s `Schema()` with `OutputNames()`: what the statement
    /// answers, or `None` for one that answers no rows (`isNoResultPlan`).
    /// `Explain`, `ExplainFor` and `CheckIndexRange` hold only their
    /// statement here; their schema is their builder's.
    #[must_use]
    pub fn output(&self) -> Option<PlanSchema> {
        use tidb_ast::{AdminShowDdlJobQueriesStmt, AdminStmt, RecommendIndexStmt, TrafficStmt};
        let owned = |schema: &Schema, names: &[FieldName]| (!schema.columns.is_empty()).then(|| (schema.clone(), names.to_vec()));
        match self {
            Self::Logical(plan) => plan.schema().and_then(|schema| owned(schema, plan.output_names())),
            Self::Physical(plan) => plan.schema().and_then(|schema| owned(schema, plan.output_names())),
            Self::ImportInto(plan) => owned(&plan.schema, &plan.names),
            Self::DryRunRefreshMaterializedView(plan) => owned(&plan.schema, &plan.names),
            Self::ProfileRefreshMaterializedView(plan) => owned(&plan.schema, &plan.names),
            Self::ShowNextRowID(plan) => owned(&plan.schema, &plan.names),
            Self::CompareMaterializedView(compare) if compare.output_table.is_none() => {
                Some(show_schema::build_compare_materialized_view_schema())
            }
            Self::RecoverIndex(_) => Some(show_schema::build_recover_index_fields()),
            Self::CleanupIndex(_) => Some(show_schema::build_cleanup_index_fields()),
            Self::ChecksumTable(_) => Some(show_schema::build_checksum_table_schema()),
            Self::ShowDdl => Some(show_schema::build_show_ddl_fields()),
            Self::ShowDdlJobQueries(show) => Some(match **show {
                AdminShowDdlJobQueriesStmt::JobIds(_) => show_schema::build_show_ddl_job_queries_fields(),
                AdminShowDdlJobQueriesStmt::Limit { .. } => show_schema::build_show_ddl_job_queries_with_range_fields(),
            }),
            Self::ShowSlow(_) => Some(show_schema::build_show_slow_schema()),
            Self::DdlJobControl(_) => Some(show_schema::build_command_on_ddl_jobs_fields()),
            Self::AdminShowBdrRole => Some(show_schema::build_admin_show_bdr_role_fields()),
            Self::Traffic(traffic) if matches!(**traffic, TrafficStmt::ShowJobs) => {
                Some(show_schema::build_show_traffic_jobs_schema())
            }
            Self::PlanReplayer(_) => Some(show_schema::plan_replayer_schema()),
            Self::DistributeTable(_) => Some(show_schema::build_distribute_table_schema()),
            Self::SplitRegion(_) => Some(show_schema::build_split_regions_schema()),
            Self::RecommendIndex(recommend) => match **recommend {
                RecommendIndexStmt::Run { .. } => Some(show_schema::recommend_index_run_schema()),
                RecommendIndexStmt::ShowOption => Some(show_schema::recommend_index_show_schema()),
                _ => None,
            },
            Self::Trace(trace) => show_schema::build_trace(trace).ok(),
            Self::Simple(simple) => match &simple.statement {
                tidb_ast::Stmt::Admin(admin) => match &**admin {
                    AdminStmt::Brie(brie) => Some(show_schema::build_brie_schema(brie.kind))
                        .filter(|(schema, _)| !schema.columns.is_empty()),
                    AdminStmt::CalibrateResource(_) => Some(show_schema::build_calibrate_resource_schema()),
                    AdminStmt::AddQueryWatch(_) => Some(show_schema::build_add_query_watch_schema()),
                    _ => None,
                },
                _ => None,
            },
            _ => None,
        }
    }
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

impl MViewCompleteDeltaApply {
    /// The operator over its optimized diff source, to run or to explain.
    ///
    /// # Errors
    /// The optimizer has not filled it.
    pub fn optimized_root(&self) -> Result<PhysicalPlan, tidb_terror::MysqlError> {
        self.root
            .clone()
            .ok_or_else(|| tidb_terror::MysqlError::unknown("MViewCompleteDeltaApply: the plan is not optimized"))
    }
}

/// Go `hasSequenceWrite`: whether `expr` calls NEXTVAL or SETVAL.
fn has_sequence_write(expr: &tidb_expr::expression::Expression) -> bool {
    let tidb_expr::expression::Expression::ScalarFunction(function) = expr else {
        return false;
    };
    matches!(function.func_name.lowercase(), "nextval" | "setval") || function.get_args().iter().any(has_sequence_write)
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
        // A sequence's value changes in a metadata transaction of its own: the
        // statement keeps a real start timestamp, so that a database becoming
        // read-only can wait for it.
        PhysicalPlan::Projection(projection) if projection.exprs.iter().any(has_sequence_write) => return false,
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

/// Go `ExplainFormatRU`'s columns (`Explain.prepareSchema`).
pub const EXPLAIN_RU_FIELD_NAMES: [&str; 7] = ["id", "task", "actRows", "selfRU", "cumRU", "cumRU%", "detail"];

/// Go `explainRUFields`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct ExplainRuFields {
    self_ru: String,
    cum_ru: String,
    cum_ru_pct: String,
}

/// Go `strconv.FormatFloat(v, 'f', 2, 64)` (both round the exact binary
/// value correctly).
fn format_ru(value: f64) -> String {
    format!("{value:.2}")
}

/// Go `fmt.Sprintf("%.2f%%", cum/total*100)`, or `0.00%` without a total.
fn format_ru_pct(cum_ru: f64, total_ru: f64) -> String {
    if total_ru > 0.0 {
        format!("{}%", format_ru(cum_ru / total_ru * 100.0))
    } else {
        "0.00%".to_owned()
    }
}

/// Go `Explain.RenderResult`'s `ExplainFormatRU` arm: the calculator's
/// occurrence-aligned result when one was set, the unavailable rendering
/// when that result does not fit the plan, and the legacy
/// `ExplainRURuntimeStats` rendering when none was set.
#[must_use]
pub fn explain_ru_format_rows(
    ctx: &tidb_sessionctx::StmtContext,
    flat: &crate::flat_plan::FlatPhysicalPlan<'_>,
    ru_result: Option<Option<&ExplainRuResult>>,
) -> Vec<Vec<String>> {
    match ru_result {
        Some(result) => explain_ru_result_in_ru_format(ctx, flat, result)
            .unwrap_or_else(|| explain_flat_plan_in_ru_format_unavailable(ctx, flat)),
        None => explain_flat_plan_in_ru_format_legacy(ctx, flat),
    }
}

/// Go `explainRUResultInRUFormat`: `None` when the result does not align
/// with `flat` (Go's nil result or an operator without an origin).
fn explain_ru_result_in_ru_format(
    ctx: &tidb_sessionctx::StmtContext,
    flat: &crate::flat_plan::FlatPhysicalPlan<'_>,
    result: Option<&ExplainRuResult>,
) -> Option<Vec<Vec<String>>> {
    let result = result?;
    if result.main.is_empty() {
        return Some(Vec::new());
    }
    // Go `validTree`: every result occurrence names a flat operator.
    let aligned = result.main.len() == flat.main.len()
        && result.ctes.len() == flat.ctes.len()
        && result.ctes.iter().zip(&flat.ctes).all(|(result, tree)| result.len() == tree.len())
        && result.scalar_sub_queries.len() == flat.scalar_sub_queries.len()
        && result
            .scalar_sub_queries
            .iter()
            .zip(&flat.scalar_sub_queries)
            .all(|(result, tree)| result.len() == tree.len());
    if !aligned {
        return None;
    }
    let mut rows = Vec::new();
    let mut visit_tree = |results: &[ExplainRuOperatorResult], tree: &crate::flat_plan::FlatPlanTree<'_>| {
        for (operator_result, flat_op) in results.iter().zip(tree) {
            let fields = ExplainRuFields {
                self_ru: format_ru(operator_result.self_ru),
                cum_ru: format_ru(operator_result.cum_ru),
                cum_ru_pct: format_ru_pct(operator_result.cum_ru, result.total_ru),
            };
            prepare_ru_operator_info_with_fields(ctx, flat_op, fields, &mut rows);
        }
    };
    visit_tree(&result.main, &flat.main);
    for (results, tree) in result.ctes.iter().zip(&flat.ctes) {
        visit_tree(results, tree);
    }
    for (results, tree) in result.scalar_sub_queries.iter().zip(&flat.scalar_sub_queries) {
        visit_tree(results, tree);
    }
    Some(rows)
}

/// Go `explainFlatPlanInRUFormatUnavailable`.
fn explain_flat_plan_in_ru_format_unavailable(
    ctx: &tidb_sessionctx::StmtContext,
    flat: &crate::flat_plan::FlatPhysicalPlan<'_>,
) -> Vec<Vec<String>> {
    explain_flat_plan_in_ru_format_with_provider(ctx, flat, |_| ExplainRuFields::default())
}

/// Go `explainFlatPlanInRUFormatLegacy`.
fn explain_flat_plan_in_ru_format_legacy(
    ctx: &tidb_sessionctx::StmtContext,
    flat: &crate::flat_plan::FlatPhysicalPlan<'_>,
) -> Vec<Vec<String>> {
    let total_ru = get_explain_ru_total(ctx, &flat.main);
    explain_flat_plan_in_ru_format_with_provider(ctx, flat, |flat_op| {
        let Some(ru_stats) = get_explain_ru_runtime_stats(ctx, flat_op.origin.id()) else {
            return ExplainRuFields::default();
        };
        ExplainRuFields {
            self_ru: format_ru(ru_stats.self_ru),
            cum_ru: format_ru(ru_stats.cum_ru),
            cum_ru_pct: format_ru_pct(ru_stats.cum_ru, total_ru),
        }
    })
}

/// Go `explainFlatPlanInRUFormatWithProvider`.
fn explain_flat_plan_in_ru_format_with_provider(
    ctx: &tidb_sessionctx::StmtContext,
    flat: &crate::flat_plan::FlatPhysicalPlan<'_>,
    provider: impl Fn(&crate::flat_plan::FlatOperator<'_>) -> ExplainRuFields,
) -> Vec<Vec<String>> {
    let mut rows = Vec::new();
    if flat.main.is_empty() {
        return rows;
    }
    let trees = std::iter::once(&flat.main).chain(&flat.ctes).chain(&flat.scalar_sub_queries);
    for tree in trees {
        for flat_op in tree {
            prepare_ru_operator_info_with_fields(ctx, flat_op, provider(flat_op), &mut rows);
        }
    }
    rows
}

/// Go `prepareRUOperatorInfoWithFields`.
fn prepare_ru_operator_info_with_fields(
    ctx: &tidb_sessionctx::StmtContext,
    flat_op: &crate::flat_plan::FlatOperator<'_>,
    fields: ExplainRuFields,
    rows: &mut Vec<Vec<String>>,
) {
    if flat_op.origin.explain_id() == "_0" {
        return;
    }
    let (task_type, id) = get_explain_id_and_task_tp(flat_op);
    let act_rows = runtime_act_rows(ctx, i64::from(flat_op.origin.id()));
    rows.push(vec![id, task_type, act_rows, fields.self_ru, fields.cum_ru, fields.cum_ru_pct, String::new()]);
}

/// Go `getExplainIDAndTaskTp`.
#[must_use]
pub fn get_explain_id_and_task_tp(flat_op: &crate::flat_plan::FlatOperator<'_>) -> (String, String) {
    let task_tp = if flat_op.is_root {
        "root".to_owned()
    } else {
        format!("{}[{}]", flat_op.req_type.name(), flat_op.store_type.name())
    };
    let id = tidb_texttree::pretty_identifier(
        &format!("{}{}", flat_op.origin.explain_id(), flat_op.label.as_str()),
        flat_op.text_tree_indent.as_str(),
        flat_op.is_last_child,
    )
    .as_utf8()
    .expect("EXPLAIN identifiers are valid UTF-8")
    .to_owned();
    (task_tp, id)
}

/// Go `getRuntimeInfoStr`'s `actRows`: the root stats' rows, then the cop
/// stats' when the operator has them; empty without a collector.
fn runtime_act_rows(ctx: &tidb_sessionctx::StmtContext, plan_id: i64) -> String {
    let Some(source) = ctx.executor_runtime_stats_source() else {
        return String::new();
    };
    let mut act_rows = "0".to_owned();
    if let Some(root) = source.root_runtime_stats_parts(plan_id) {
        act_rows = root.act_rows.to_string();
    }
    if let Some(cop) = source.cop_runtime_info(plan_id) {
        act_rows = cop.act_rows.to_string();
    }
    act_rows
}

/// Go `getExplainRUTotal`.
fn get_explain_ru_total(ctx: &tidb_sessionctx::StmtContext, tree: &crate::flat_plan::FlatPlanTree<'_>) -> f64 {
    tree.first()
        .and_then(|root| get_explain_ru_runtime_stats(ctx, root.origin.id()))
        .map_or(0.0, |stats| stats.cum_ru)
}

/// Go `getExplainRURuntimeStats`: the operator's registered
/// `ExplainRURuntimeStats` group.
fn get_explain_ru_runtime_stats(
    ctx: &tidb_sessionctx::StmtContext,
    plan_id: i32,
) -> Option<tidb_execdetails::runtime_stats::ExplainRuRuntimeStats> {
    let coll = ctx.executor_runtime_stats_source()?.runtime_stats_coll()?;
    let root_stats = coll.get_root_stats_if_exists(i64::from(plan_id))?;
    let root_stats = root_stats.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let (_, groups) = root_stats.merge_stats();
    groups.iter().find_map(|group| {
        group
            .as_any()
            .downcast_ref::<tidb_execdetails::runtime_stats::ExplainRuRuntimeStats>()
            .copied()
    })
}
