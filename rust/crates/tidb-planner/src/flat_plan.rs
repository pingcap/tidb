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

//! Go's plan rendering (`pkg/planner/core`): `FlattenPhysicalPlan`
//! (`flat_plan.go`) and the explain roots it yields, each operator's
//! `ExplainInfo` / access object (`explain.go`), `NormalizeFlatPlan` and the
//! binary and JSON plan encodings (`encode.go`, `binary_plan.go`).

use crate::explain::{ExplainOperator, ExplainTask};
use crate::explain_info::OperatorExplainer;
use crate::find_best_task::coster::Ver2Coster;
use prost::Message;
use tidb_hack::GoToLower;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_ast::Name;
use tidb_planner_core_access::{AccessObject, IndexAccess, OtherAccessObject, ScanAccessObject};
use tidb_planner_core_operator_physicalop::PhysicalPlan;
use tidb_kv::store_type::StoreType;
use tidb_planner_property::stats_info::StatsInfo;
use tidb_planner_property::task_type::TaskType;
use tidb_proto::tipb::{self, ExplainData, ExplainOperator as PbExplainOperator, OperatorLabel};
use tidb_sessionctx::StmtContext;

// Go `FlatPhysicalPlan` / `FlattenPhysicalPlan`, part of `flat_plan.go`.
#[path = "flat_plan_flatten.rs"]
mod flatten;
pub use flatten::{
    flatten_analyze_plan, flatten_physical_plan, flatten_physical_plan_before_execution, FlatOperator, FlatOperatorLabel, FlatOrigin, FlatPhysicalPlan, FlatPlanTree,
};

fn table_name(catalog: &SessionExtendedInfoSchema, table_id: i64, alias: Option<&str>) -> String {
    alias.map_or_else(
        || {
            catalog
                .physical_kv_table_by_id(table_id)
                .map_or_else(|| table_id.to_string(), |table| table.name())
        },
        str::to_owned,
    )
}

/// The database, table and partition of Go `PhysicalTableScan.AccessObject`
/// and `PhysicalIndexScan.AccessObject`: what the scan itself holds.
/// `partition` is the partition a static-prune scan reads.
fn scan_access(
    db_name: &Name,
    table: Option<&tidb_model::GoShared<tidb_model::TableInfo>>,
    alias: Option<&Name>,
    partition: Option<i64>,
) -> ScanAccessObject {
    let table = table.map(tidb_model::GoShared::read);
    let name = alias.filter(|alias| !alias.is_empty()).cloned();
    ScanAccessObject {
        database: db_name.clone(),
        table: name
            .or_else(|| table.as_ref().map(|table| table.name.original_name()))
            .unwrap_or_default(),
        partitions: partition
            .and_then(|id| {
                let info = table.as_ref()?.get_partition_info()?;
                let name = info.read().get_name_by_id(id);
                Some(name.into())
            })
            .into_iter()
            .collect(),
        ..ScanAccessObject::default()
    }
}

/// The index a scan of `table` names (Go `PhysicalIndexScan.AccessObject`
/// and `PhysicalTableScan.AccessObject`'s `UsedColumnarIndexes` loop): a
/// hidden column prints the expression it is generated from.
fn scanned_index_access(table: Option<&tidb_model::TableInfo>, index: &tidb_model::IndexInfo) -> IndexAccess {
    IndexAccess {
        name: index.name.original_name(),
        cols: (0..index.columns.len())
            .filter_map(|position| index.columns.get(position))
            .map(|idx_col| {
                let idx_col = idx_col.read();
                table
                    .and_then(|table| table.columns.get(idx_col.offset as usize))
                    .and_then(|tbl_col| {
                        let tbl_col = tbl_col.read();
                        tbl_col.hidden.then(|| tbl_col.generated_expr_string.as_str().into())
                    })
                    .unwrap_or_else(|| idx_col.name.original_name())
            })
            .collect(),
        is_clustered_index: false,
    }
}

fn table_access(
    catalog: &SessionExtendedInfoSchema,
    table_id: i64,
) -> ScanAccessObject {
    let found = catalog.table_by_id(table_id);
    let mut access = ScanAccessObject {
        database: found
            .and_then(|(database, _)| catalog.database_name(database))
            .unwrap_or_default(),
        table: found.map_or_else(
            || table_id.to_string().into(),
            |(_, table)| table.read_meta().name.original_name(),
        ),
        ..ScanAccessObject::default()
    };
    if let Some(partition) = found.and_then(|(_, table)| table.read_meta().get_partition_info()) {
        let partition = partition.read();
        access.partitions.extend(
            partition
                .definitions
                .snapshot()
                .iter()
                .find(|definition| definition.id == table_id)
                .map(|definition| definition.name.original_name()),
        );
    }
    access
}

fn index_access(
    catalog: &SessionExtendedInfoSchema,
    hypo_indexes: Option<&tidb_variable::hypo_index::HypoIndexes>,
    table_id: i64,
    index_id: i64,
) -> ScanAccessObject {
    let mut table_access = table_access(catalog, table_id);
    let table = catalog.table_by_id(table_id).map(|(_, table)| &**table);
    // Go prints the plan's own `p.Index`, which for an EXPLAIN may be one of
    // the session's hypothetical indexes rather than one the table stores.
    let hypo_index = |table: &tidb_table::tables::TableCommon| {
        tidb_table::tables::hypo_kv_indexes(hypo_indexes?, &table_access.database, table)
            .into_iter()
            .find(|index| index.read().id == index_id)
    };
    // The plan's index, visible or not: `tidb_opt_use_invisible_indexes`
    // lets a plan read an invisible one.
    let stored = table.and_then(|table| table.indexes().iter().find(|index| index.read().id == index_id));
    let Some((table, index)) =
        table.and_then(|table| Some((table, stored.cloned().or_else(|| hypo_index(table))?)))
    else {
        return table_access;
    };
    // A hypothetical index's parts name the columns of the table EXPLAIN
    // planned (Go `GetHypoIndexTableInfo`, c09f6278deb).
    let hypo_table = if stored.is_none() {
        hypo_indexes.and_then(|hypo| tidb_table::tables::hypo_table(hypo, &table_access.database, table))
    } else {
        None
    };
    let table = hypo_table.as_ref().unwrap_or(table);
    // Go `PhysicalIndexScan.AccessObject`: a hidden expression-index column
    // prints its `GeneratedExprString`.
    let cols = index
        .column_offsets
        .iter()
        .filter_map(|offset| table.columns().get(*offset).map(|column| (*offset, column)))
        .map(|(offset, column)| match &column.generated {
            Some(generated) if table.is_hidden(offset) => generated.expr_text.as_str().into(),
            _ => column.read().name.original_name(),
        })
        .collect();
    table_access.indexes.push(IndexAccess {
        name: index.read().name.original_name(),
        cols,
        is_clustered_index: false,
    });
    table_access
}

fn point_access(
    catalog: &SessionExtendedInfoSchema,
    hypo_indexes: Option<&tidb_variable::hypo_index::HypoIndexes>,
    table_id: i64,
    index_id: Option<i64>,
) -> ScanAccessObject {
    match index_id {
        Some(index_id) => index_access(catalog, hypo_indexes, table_id, index_id),
        None => {
            let mut access = table_access(catalog, table_id);
            let Some(table) = catalog.table_by_id(table_id).map(|(_, table)| table) else {
                return access;
            };
            if table.common_handle_offsets().is_empty() {
                access
            } else {
                let columns = table
                    .common_handle_offsets()
                    .iter()
                    .filter_map(|offset| table.columns().get(*offset))
                    .map(|column| column.read().name.original_name())
                    .collect();
                access.indexes.push(IndexAccess {
                    name: Name::new_static("PRIMARY"),
                    cols: columns,
                    is_clustered_index: true,
                });
                access
            }
        }
    }
}

pub(crate) fn physical_access(
    plan: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    hypo_indexes: Option<&tidb_variable::hypo_index::HypoIndexes>,
) -> Option<AccessObject> {
    match plan {
        // Go reader AccessObject reports dynamic pruning; scan AccessObject
        // reports a partition only when it scans a static physical table ID.
        // Go `PhysicalTableReader.AccessObject`: an MPP reader's partitioned
        // table scans each name their partitions.
        PhysicalPlan::TableReader(reader) if reader.table_scan_and_partition_infos.len() > 1 => {
            let objects = reader
                .table_scan_and_partition_infos
                .iter()
                .filter_map(|info| info.table_scan.dynamic_partition_access.clone())
                .collect::<Vec<_>>();
            Some(AccessObject::DynamicPartitions(
                tidb_planner_core_access::DynamicPartitionAccessObjects(objects),
            ))
        }
        PhysicalPlan::TableReader(reader) => reader
            .table_plan
            .as_ref()
            .and_then(dynamic_partition_access),
        PhysicalPlan::IndexReader(reader) => reader
            .index_plan
            .as_ref()
            .and_then(dynamic_partition_access),
        PhysicalPlan::IndexLookUpReader(reader) => reader
            .index_plan
            .as_ref()
            .and_then(dynamic_partition_access),
        PhysicalPlan::IndexMergeReader(reader) => reader
            .table_plan
            .as_ref()
            .and_then(dynamic_partition_access),
        PhysicalPlan::TableScan(scan) => {
            let mut access = scan_access(
                &scan.db_name,
                scan.table.as_ref(),
                scan.table_as_name.as_ref(),
                scan.is_partition.then_some(scan.physical_table_id),
            );
            let table = scan.table.as_ref().map(tidb_model::GoShared::read);
            access.indexes.extend(
                scan.used_columnar_indexes
                    .iter()
                    .map(|idx| scanned_index_access(table.as_deref(), &idx.index_info.read())),
            );
            Some(AccessObject::Scan(access))
        }
        // Go `PhysicalTableSample` is no `dataAccesser`: its access object
        // is empty (gorun-master).
        PhysicalPlan::TableSample(_) => None,
        PhysicalPlan::MemTable(scan) => Some(AccessObject::Scan(ScanAccessObject {
            database: scan.db_name.clone(),
            table: scan.table.read().name.original_name(),
            ..ScanAccessObject::default()
        })),
        PhysicalPlan::IndexScan(scan) => {
            let mut access = scan_access(
                &scan.db_name,
                scan.table.as_ref(),
                scan.table_as_name.as_ref(),
                scan.is_partition.then_some(scan.physical_table_id),
            );
            if let (Some(table), Some(index)) = (&scan.table, &scan.index) {
                access.indexes.push(scanned_index_access(Some(&table.read()), &index.read()));
            }
            Some(AccessObject::Scan(access))
        }
        PhysicalPlan::PointGet(point) => {
            let mut access = point_access(catalog, hypo_indexes, point.table_id, point.index_id);
            // Go `PointGetPlan.AccessObject`: the partition `PartitionIdx`
            // names, `dual` for -1, none when unset.
            if let Some(idx) = point.partition.as_ref().and_then(|p| p.partition_idx) {
                access.partitions = match usize::try_from(idx) {
                    Err(_) => vec![Name::new_static("dual")],
                    Ok(idx) => catalog
                        .physical_kv_table_by_id(point.table_id)
                        .and_then(|table| table.read_meta().get_partition_info())
                        .and_then(|pi| pi.read().definitions.snapshot().get(idx).map(|d| d.name.original_name()))
                        .into_iter()
                        .collect(),
                };
            }
            Some(AccessObject::Scan(access))
        }
        PhysicalPlan::BatchPointGet(point) => {
            let mut access = point_access(catalog, hypo_indexes, point.table_id, point.index_id);
            if let Some(ids) = &point.partition_ids {
                if let Some(table) = catalog.physical_kv_table_by_id(point.table_id) {
                    if let Some(pi) = table.read_meta().get_partition_info() {
                        access.partitions = pi
                            .read()
                            .definitions
                            .snapshot()
                            .iter()
                            .filter(|definition| ids.contains(&definition.id))
                            .map(|definition| definition.name.original_name())
                            .collect();
                    }
                }
            }
            Some(AccessObject::Scan(access))
        }
        PhysicalPlan::CTE(cte) => {
            if cte.cte_name.eq_ignore_ascii_case(&cte.cte_as_name) {
                Some(AccessObject::Other(OtherAccessObject(format!(
                    "CTE:{}",
                    cte.cte_name.go_to_lower()
                ))))
            } else {
                Some(AccessObject::Other(OtherAccessObject(format!(
                    "CTE:{} AS {}",
                    cte.cte_name.go_to_lower(),
                    cte.cte_as_name.go_to_lower()
                ))))
            }
        }
        _ => None,
    }
}

fn dynamic_partition_access(plan: &PhysicalPlan) -> Option<AccessObject> {
    let access = match plan {
        PhysicalPlan::TableScan(scan) => scan.dynamic_partition_access.clone(),
        PhysicalPlan::IndexScan(scan) => scan.dynamic_partition_access.clone(),
        _ => None,
    };
    access
        .map(|object| {
            AccessObject::DynamicPartitions(
                tidb_planner_core_access::DynamicPartitionAccessObjects(vec![object]),
            )
        })
        .or_else(|| plan.children().iter().find_map(dynamic_partition_access))
}

/// Go `propagateProbeParents`: the INNER child of an index join (or apply)
/// carries that join as a probe parent, so its display row count is
/// multiplied by the join's OUTER row count; the outer child does not.
/// Answers the inner child and those rows.
fn propagate_probe_parents(plan: &PhysicalPlan) -> Option<(&PhysicalPlan, f64)> {
    let inner = match plan {
        PhysicalPlan::IndexJoin(_) | PhysicalPlan::IndexHashJoin(_) => plan.get_inner_child_idx()?,
        PhysicalPlan::Apply(apply) => apply.hash_join.inner_child_idx,
        _ => return None,
    };
    let outer = plan.children().get(1 - inner).and_then(|outer| outer.stats_info());
    Some((plan.children().get(inner)?, outer.map_or(1.0, StatsInfo::row_count)))
}

/// What the operators of a [`FlatPhysicalPlan`] are rendered with; Go reads
/// it off the session each plan holds.
#[derive(Clone, Copy)]
pub struct ExplainRenderer<'a> {
    costs: Option<&'a Ver2Coster>,
    eval_ctx: &'a dyn tidb_exprctx::Columns,
    statement_context: &'a StmtContext,
    catalog: &'a SessionExtendedInfoSchema,
    runtime: bool,
    ignore_explain_id_suffix: bool,
    brief_binary_plan: bool,
}

/// The rendered trees of a [`FlatPhysicalPlan`].
#[derive(Clone, Debug, PartialEq)]
pub struct ExplainPlan {
    /// The main tree.
    pub main: ExplainOperator,
    /// The CTE definitions.
    pub ctes: Vec<ExplainOperator>,
    /// The scalar subqueries evaluated while the plan was built.
    pub scalar_sub_queries: Vec<ExplainOperator>,
}

impl ExplainPlan {
    /// Every tree, in the order Go's formats print them.
    pub fn into_roots(self) -> impl Iterator<Item = ExplainOperator> {
        std::iter::once(self.main).chain(self.ctes).chain(self.scalar_sub_queries)
    }
}

impl<'a> ExplainRenderer<'a> {
    /// A renderer without costs, runtime information or brief fields.
    #[must_use]
    pub fn new(
        eval_ctx: &'a dyn tidb_exprctx::Columns,
        statement_context: &'a StmtContext,
        catalog: &'a SessionExtendedInfoSchema,
    ) -> Self {
        Self {
            costs: None,
            eval_ctx,
            statement_context,
            catalog,
            runtime: false,
            ignore_explain_id_suffix: false,
            brief_binary_plan: false,
        }
    }

    /// Prices each operator with `costs`.
    #[must_use]
    pub const fn with_costs(mut self, costs: Option<&'a Ver2Coster>) -> Self {
        self.costs = costs;
        self
    }

    /// Reports what the statement's executors and trackers recorded.
    #[must_use]
    pub const fn with_runtime(mut self, runtime: bool) -> Self {
        self.runtime = runtime;
        self
    }

    /// Go `StatementContext.IgnoreExplainIDSuffix`.
    #[must_use]
    pub const fn with_ignore_explain_id_suffix(mut self, ignore: bool) -> Self {
        self.ignore_explain_id_suffix = ignore;
        self
    }

    /// Renders every tree of `flat`.
    #[must_use]
    pub fn render(&self, flat: &FlatPhysicalPlan<'_>) -> ExplainPlan {
        let trees = |trees: &[FlatPlanTree<'_>]| trees.iter().map(|tree| self.tree(tree, 0, 1.0)).collect();
        ExplainPlan {
            main: self.tree(&flat.main, 0, 1.0),
            ctes: trees(&flat.ctes),
            scalar_sub_queries: trees(&flat.scalar_sub_queries),
        }
    }

    /// The operator at `index` with its children. `probe_count` is Go's
    /// `GetEstimatedProbeCntFromProbeParents`: the product of the outer
    /// child's row count for every index join (or apply) it is an inner
    /// child of. `EXPLAIN` displays `StatsInfo.RowCount * probeCount`.
    fn tree(&self, tree: &FlatPlanTree<'_>, index: usize, probe_count: f64) -> ExplainOperator {
        let flat = &tree[index];
        // Parents are priced before children, so scans retain their
        // reader/task context, matching Go's cached GetPlanCostVer2.
        let mut operator = self.operator(flat, probe_count);
        let probe = flat.origin.plan().and_then(propagate_probe_parents);
        operator.children = (flat.children_idx.iter())
            .map(|&child| match probe {
                Some((inner, outer_rows)) if tree[child].origin.is_plan(inner) => {
                    self.tree(tree, child, probe_count * outer_rows)
                }
                _ => self.tree(tree, child, probe_count),
            })
            .collect();
        operator
    }

    /// What Go's `prepareOperatorInfo` and `binaryOpFromFlatOp` read of one
    /// operator.
    fn operator(&self, flat: &FlatOperator<'_>, probe_count: f64) -> ExplainOperator {
        let mut operator = match flat.origin {
            FlatOrigin::Plan(plan) => self.physical_plan(plan, flat.is_inl_probe_child, probe_count),
            FlatOrigin::CteDefinition(plan) => self.cte_definition(plan, flat.origin.id()),
            FlatOrigin::ScalarSubquery(subquery) => {
                // Go `ScalarSubqueryEvalCtx.ExplainInfo`: the output column
                // ids the folded constants carry.
                let output: Vec<_> = subquery.output_col_ids.iter().map(|id| format!("ScalarQueryCol#{id}")).collect();
                ExplainOperator::new("ScalarSubQuery", subquery.plan_id)
                    .with_operator_info(format!("Output: {}", output.join(", ")))
            }
            FlatOrigin::FkTrigger(trigger) => ExplainOperator::new(trigger.operator, trigger.id)
                .with_estimated_rows(0.0)
                .with_access_object(AccessObject::Other(OtherAccessObject(trigger.access.clone())))
                .with_operator_info(trigger.info.clone()),
            FlatOrigin::Analyze(analyze) => ExplainOperator::new(tidb_plancodec::TYPE_ANALYZE, analyze.id),
        };
        operator.label = flat.label.as_str();
        operator.need_reverse_driver_side = flat.need_reverse_driver_side;
        if !flat.is_root {
            // Go `getExplainIDAndTaskTp`: `ReadReqType.Name()[StoreType.Name()]`
            // -- `mpp[tiflash]` for an MPP reader (a TiFlash store over an
            // ExchangeSender, `adjustReadReqType`), `batchCop[tiflash]` for a
            // TiFlash batch request, `cop[...]` otherwise.
            operator.task = ExplainTask::Cop {
                request: flat.req_type.name(),
                store: match flat.store_type {
                    StoreType::TiFlash => "tiflash",
                    StoreType::TiDb => "tidb",
                    StoreType::TiKv | StoreType::Unspecified => "tikv",
                },
            };
        }
        self.get_runtime_info_str(flat, &mut operator);
        operator
    }

    fn physical_plan(&self, plan: &PhysicalPlan, is_inl_probe_child: bool, probe_count: f64) -> ExplainOperator {
        let info = |ignore_explain_id_suffix| {
            OperatorExplainer {
                eval_ctx: self.eval_ctx,
                statement_context: self.statement_context,
                catalog: self.catalog,
                ignore_explain_id_suffix,
            }
            .explain_info(plan)
        };
        let mut operator = ExplainOperator::new(plan.tp_as_child(is_inl_probe_child), plan.id())
            .with_operator_info(info(self.ignore_explain_id_suffix));
        if !matches!(plan, PhysicalPlan::Dml(_)) {
            operator.set_cost(self.costs.map(|coster| coster.plan_cost(plan, TaskType::Root, false)));
        }
        // Go `PhysicalCTEStorage.ExplainID`: `CTE_<IDForStorage>`, suffix or not.
        if let PhysicalPlan::CTEStorage(storage) = plan {
            operator = operator.with_fixed_id(storage.explain_id());
        }
        // Go `binaryOpTreeFromFlatOps`'s second phase renders again only the
        // operators whose information holds other operators' identifiers.
        if self.brief_binary_plan
            && matches!(
                plan,
                PhysicalPlan::TableReader(_)
                    | PhysicalPlan::IndexReader(_)
                    | PhysicalPlan::HashJoin(_)
                    | PhysicalPlan::IndexJoin(_)
                    | PhysicalPlan::IndexHashJoin(_)
                    | PhysicalPlan::MergeJoin(_)
            )
        {
            operator.brief_operator_info = info(true);
        }
        operator.access_object = physical_access(plan, self.catalog, self.statement_context.hypo_indexes());
        // The executor builds a receiver after Go propagated the probe
        // parents, so it has none.
        let probe_count = if matches!(plan, PhysicalPlan::ShuffleReceiver(_)) { 1.0 } else { probe_count };
        operator.estimated_rows = plan.stats_info().map(|stats| stats.row_count() * probe_count);
        operator
    }

    /// Go `CTEDefinition`, which is the first reader met (`CTEDefinition(*p)`):
    /// it has that plan's rows and cost and reports its runtime.
    fn cte_definition(&self, plan: &PhysicalPlan, id_for_storage: i32) -> ExplainOperator {
        let PhysicalPlan::CTE(cte) = plan else {
            unreachable!("a CTE definition is flattened from its reader");
        };
        // Go `CTEDefinition.ExplainInfo`: the kind, then the limit as
        // `EnableRedactLog` says.
        let mut definition_info =
            if cte.recur_plan.is_some() { "Recursive CTE" } else { "Non-Recursive CTE" }.to_owned();
        let class = cte.cte.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        if class.has_limit {
            let (offset, count) = (class.limit_beg, class.limit_end - class.limit_beg);
            match self.eval_ctx.tidb_redact_log().as_str() {
                "MARKER" => definition_info
                    .push_str(&format!(", limit(offset:‹{offset}›, count:‹{count}›)")),
                "OFF" => definition_info
                    .push_str(&format!(", limit(offset:{offset}, count:{count})")),
                "ON" => definition_info.push_str(", limit(offset:?, count:?)"),
                _ => {}
            }
        }
        let mut definition = ExplainOperator::new("CTE", id_for_storage)
            .with_fixed_id(format!("CTE_{id_for_storage}"))
            .with_operator_info(definition_info);
        definition.estimated_rows = plan.stats_info().map(StatsInfo::row_count);
        definition.set_cost(self.costs.map(|coster| coster.plan_cost(plan, TaskType::Root, false)));
        definition
    }

    /// Go `getRuntimeInfoStr` over `getRuntimeInfo`: the rows, execution
    /// info, memory and disk. A pushed operator reports what the cop tasks
    /// returned in their execution summaries; a local fallback for a cop plan
    /// is not a TiKV timing measurement, so it reports none.
    fn get_runtime_info_str(&self, flat: &FlatOperator<'_>, operator: &mut ExplainOperator) {
        let plan_id = match flat.origin {
            FlatOrigin::CteDefinition(plan) => i64::from(plan.id()),
            origin => i64::from(origin.id()),
        };
        let stats = self.statement_context.executor_runtime_stats_source();
        if self.runtime {
            // `actRows` is "0" for a plan whose executors recorded nothing.
            let rows = stats.and_then(|source| source.plan_act_rows(plan_id)).unwrap_or_default();
            operator.actual_rows = Some(u64::try_from(rows).unwrap_or_default());
            let memory = self.statement_context.explain_statement_memory();
            let max_consumed = |tracker: std::sync::Arc<tidb_memory::Tracker>| {
                tidb_memory::format_bytes(tracker.max_consumed())
            };
            operator.memory_info = memory.stmt_tracker().search_tracker_without_lock(plan_id).map(max_consumed);
            operator.disk_info = memory.stmt_disk_tracker().search_tracker_without_lock(plan_id).map(max_consumed);
        }
        let root_stats = || {
            stats.and_then(|source| match flat.origin {
                // A trigger's root stats hold only the group stats it
                // registered (`FKCheckRuntimeStats` / `FKCascadeRuntimeStats`).
                FlatOrigin::FkTrigger(_) => source.root_group_runtime_info(plan_id),
                _ => source.root_runtime_info(plan_id),
            })
        };
        if flat.is_root {
            if self.runtime {
                operator.execution_info = root_stats();
            }
        } else if let Some(cop) = stats.and_then(|source| source.cop_runtime_info(plan_id)) {
            operator.actual_rows = Some(u64::try_from(cop.act_rows).unwrap_or_default());
            operator.execution_info = Some(match root_stats() {
                Some(root) if !cop.info.is_empty() => format!("{root}, {}", cop.info),
                Some(root) => root,
                None => cop.info,
            });
        }
    }
}

/// Go `Explain.RenderResult` for `true_card_cost`: prices the plan again by
/// the rows its operators returned, and reports the cost formula, the cost of
/// each factor and its weight as warnings, which calibrate cost model 2.
pub fn price_by_true_cardinality(statement_context: &StmtContext, physical: &PhysicalPlan) {
    let warn = |message: &str| statement_context.append_warning_parts(1105, message);
    if matches!(physical, PhysicalPlan::Dml(_)) {
        warn("'explain format=true_card_cost' cannot support this plan");
        return;
    }
    let Some(stats) = statement_context.executor_runtime_stats_source() else {
        return;
    };
    let mut option = tidb_planner_costusage::PlanCostOption::new();
    option.with_cost_flag(
        tidb_planner_costusage::COST_FLAG_RECALCULATE
            | tidb_planner_costusage::COST_FLAG_USE_TRUE_CARDINALITY
            | tidb_planner_costusage::COST_FLAG_TRACE,
    );
    let cost = Ver2Coster::of_statement(statement_context)
        .with_cost_option(option)
        .with_actual_rows(physical, &**stats)
        .plan_cost(physical, tidb_planner_property::task_type::TaskType::Root, false);
    let Some(trace) = cost.trace() else {
        return;
    };
    // Go `json.Marshal` of a map: sorted keys.
    let json = |costs: std::collections::BTreeMap<&'static str, f64>| {
        let fields: Vec<_> =
            costs.iter().map(|(name, cost)| format!("\"{name}\":{}", tidb_stringutil::go_json_float(*cost))).collect();
        format!("{{{}}}", fields.join(","))
    };
    warn(&format!("cost formula: {}", trace.formula()));
    warn(&format!("factor costs: {}", json(trace.factor_costs().iter().map(|(name, cost)| (*name, *cost)).collect())));
    // cost = [factors] * [weights]
    let factors = crate::plan_cost_ver2::Ver2Factors::default();
    let weights = factors.tolist().into_iter().filter(|factor| factor.value() > 0.0).filter_map(|factor| {
        Some((factor.name(), trace.factor_costs().get(factor.name())? / factor.value()))
    });
    warn(&format!("factor weights: {}", json(weights.collect())));
}

/// Go `binaryOpTreeFromFlatOps` over `binaryOpFromFlatOp`.
fn binary_op_tree_from_flat_ops(ctx: &StmtContext, operator: ExplainOperator, brief_binary_plan: bool) -> PbExplainOperator {
    let (task_type, store_type) = match operator.task {
        ExplainTask::Root => (tipb::TaskType::Root, tipb::StoreType::Tidb),
        ExplainTask::Cop { request, store } => (
            match request {
                "mpp" => tipb::TaskType::Mpp,
                "batchCop" => tipb::TaskType::BatchCop,
                _ => tipb::TaskType::Cop,
            },
            match store {
                "tiflash" => tipb::StoreType::Tiflash,
                "tidb" => tipb::StoreType::Tidb,
                _ => tipb::StoreType::Tikv,
            },
        ),
    };
    let labels = match operator.label {
        "(Build)" => vec![OperatorLabel::BuildSide as i32],
        "(Probe)" => vec![OperatorLabel::ProbeSide as i32],
        "(Seed Part)" => vec![OperatorLabel::SeedPart as i32],
        "(Recursive Part)" => vec![OperatorLabel::RecursivePart as i32],
        _ => Vec::new(),
    };
    let mut encoded = PbExplainOperator {
        name: operator.name(false),
        labels,
        cost: operator.estimated_cost.unwrap_or_default(),
        est_rows: operator.estimated_rows.unwrap_or_default(),
        task_type: task_type as i32,
        store_type: store_type as i32,
        brief_name: if brief_binary_plan { operator.name(true) } else { String::new() },
        brief_operator_info: operator.brief_operator_info,
        operator_info: operator.operator_info,
        ..Default::default()
    };
    if let Some(access) = operator.access_object {
        access.set_into_pb(&mut encoded);
    }
    fill_binary_runtime_info(ctx, i64::from(operator.id), &mut encoded);
    encoded.children = (operator.children.into_iter())
        .map(|child| binary_op_tree_from_flat_ops(ctx, child, brief_binary_plan))
        .collect();
    encoded
}

/// Go `binaryOpFromFlatOp`'s runtime info: `getRuntimeInfo`'s root and cop
/// stats from the statement's `RuntimeStatsColl`, and the memory and disk the
/// operator charged to the explained statement's trackers.
fn fill_binary_runtime_info(ctx: &StmtContext, plan_id: i64, operator: &mut PbExplainOperator) {
    if let Some(source) = ctx.executor_runtime_stats_source() {
        if let Some(root) = source.root_runtime_stats_parts(plan_id) {
            if let Some(basic) = root.basic {
                operator.root_basic_exec_info = basic;
            }
            operator.root_group_exec_info = root.groups;
            operator.act_rows = u64::try_from(root.act_rows).unwrap_or_default();
        }
        if let Some(cop) = source.cop_runtime_info(plan_id) {
            operator.cop_exec_info = cop.info;
            operator.act_rows = u64::try_from(cop.act_rows).unwrap_or_default();
        }
    }
    let memory = ctx.explain_statement_memory();
    operator.memory_bytes = memory
        .stmt_tracker()
        .search_tracker_without_lock(plan_id)
        .map_or(-1, |tracker| tracker.max_consumed());
    operator.disk_bytes = memory
        .stmt_disk_tracker()
        .search_tracker_without_lock(plan_id)
        .map_or(-1, |tracker| tracker.max_consumed());
}

/// Go `binaryDataFromFlatPlan`'s `WithRuntimeStats`: any main operator has
/// root or cop stats.
fn with_runtime_stats(ctx: &StmtContext, operator: &ExplainOperator) -> bool {
    ctx.executor_runtime_stats_source().is_some_and(|source| {
        let id = i64::from(operator.id);
        source.root_runtime_stats_parts(id).is_some() || source.cop_runtime_info(id).is_some()
    }) || operator
        .children
        .iter()
        .any(|child| with_runtime_stats(ctx, child))
}

/// Go `GetBriefBinaryPlan`: the plan, build side first, with its brief
/// names. `before_execution` asks for the plan as it is before its executors
/// are built.
#[must_use]
pub fn get_brief_binary_plan(
    statement_context: &StmtContext,
    physical: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    scalar_subqueries: &[std::sync::Arc<crate::optimize::ScalarSubqueryPlan>],
    before_execution: bool,
) -> String {
    let flatten = if before_execution { flatten_physical_plan_before_execution } else { flatten_physical_plan };
    let flat = flatten(physical, true, scalar_subqueries);
    let coster = Ver2Coster::of_statement(statement_context).with_explain_cache();
    let renderer = ExplainRenderer {
        brief_binary_plan: true,
        ..ExplainRenderer::new(statement_context, statement_context, catalog).with_costs(Some(&coster))
    };
    binary_plan_str_from_flat_plan(statement_context, renderer.render(&flat), true)
}

/// Go `BinaryPlanStrFromFlatPlan`: each operator with its ver2 cost and the
/// runtime stats the statement's `RuntimeStatsColl` holds for it (a plain
/// EXPLAIN's executors are built and register empty basic records, Go
/// `buildExplain`).
#[must_use]
pub fn binary_plan_str_from_flat_plan(ctx: &StmtContext, plan: ExplainPlan, brief_binary_plan: bool) -> String {
    let encode = |operator| binary_op_tree_from_flat_ops(ctx, operator, brief_binary_plan);
    let data = ExplainData {
        with_runtime_stats: with_runtime_stats(ctx, &plan.main),
        main: Some(encode(plan.main)),
        ctes: plan.ctes.into_iter().map(encode).collect(),
        subqueries: plan.scalar_sub_queries.into_iter().map(encode).collect(),
        ..Default::default()
    };
    tidb_plancodec::compress(&data.encode_to_vec())
}

fn first_table_scan(
    plan: &PhysicalPlan,
) -> Option<&tidb_planner_core_operator_physicalop::PhysicalTableScan> {
    match plan {
        PhysicalPlan::ShuffleReceiver(receiver) => first_table_scan(&receiver.data_source),
        PhysicalPlan::TableScan(scan) => Some(scan),
        PhysicalPlan::TableReader(reader) => {
            reader.table_plan.as_ref().and_then(first_table_scan)
        }
        PhysicalPlan::IndexLookUpReader(reader) => {
            reader.table_plan.as_ref().and_then(first_table_scan)
        }
        PhysicalPlan::IndexMergeReader(reader) => {
            reader.table_plan.as_ref().and_then(first_table_scan)
        }
        PhysicalPlan::Dml(root) => root.select_plan.as_ref().and_then(first_table_scan),
        _ => plan.children().iter().find_map(first_table_scan),
    }
}

fn first_index_scan(
    plan: &PhysicalPlan,
) -> Option<&tidb_planner_core_operator_physicalop::PhysicalIndexScan> {
    match plan {
        PhysicalPlan::ShuffleReceiver(receiver) => first_index_scan(&receiver.data_source),
        PhysicalPlan::IndexScan(scan) => Some(scan),
        PhysicalPlan::IndexReader(reader) => {
            reader.index_plan.as_ref().and_then(first_index_scan)
        }
        PhysicalPlan::IndexLookUpReader(reader) => {
            reader.index_plan.as_ref().and_then(first_index_scan)
        }
        PhysicalPlan::IndexMergeReader(reader) => {
            reader.partial_plans_raw.iter().find_map(first_index_scan)
        }
        PhysicalPlan::Dml(root) => root.select_plan.as_ref().and_then(first_index_scan),
        _ => plan.children().iter().find_map(first_index_scan),
    }
}

fn logical_table_id(catalog: &SessionExtendedInfoSchema, physical_id: i64) -> i64 {
    catalog
        .physical_kv_table_by_id(physical_id)
        .map_or(physical_id, |table| table.table_id())
}

fn index_process_name(
    catalog: &SessionExtendedInfoSchema,
    scan: &tidb_planner_core_operator_physicalop::PhysicalIndexScan,
) -> String {
    format!(
        "{}:{}",
        table_name(catalog, scan.physical_table_id, None),
        scan.index_name
    )
}

/// See the Go function this renders for.
pub fn collect_executor_process_fields(
    plan: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    table_ids: &mut smallvec::SmallVec<[i64; 4]>,
    index_names: &mut smallvec::SmallVec<[String; 4]>,
) {
    match plan {
        PhysicalPlan::ShuffleReceiver(receiver) => {
            collect_executor_process_fields(&receiver.data_source, catalog, table_ids, index_names)
        }
        PhysicalPlan::TableReader(reader) => {
            if let Some(scan) = reader.table_plan.as_ref().and_then(first_table_scan) {
                table_ids.push(logical_table_id(catalog, scan.physical_table_id));
            }
        }
        PhysicalPlan::IndexReader(reader) => {
            if let Some(scan) = reader.index_plan.as_ref().and_then(first_index_scan) {
                index_names.push(index_process_name(catalog, scan));
            }
        }
        PhysicalPlan::IndexLookUpReader(reader) => {
            if let Some(scan) = reader.index_plan.as_ref().and_then(first_index_scan) {
                index_names.push(index_process_name(catalog, scan));
            }
            if let Some(scan) = reader.table_plan.as_ref().and_then(first_table_scan) {
                table_ids.push(logical_table_id(catalog, scan.physical_table_id));
            }
        }
        PhysicalPlan::IndexMergeReader(reader) => {
            for partial in &reader.partial_plans_raw {
                if let Some(scan) = first_index_scan(partial) {
                    index_names.push(index_process_name(catalog, scan));
                } else if let Some(scan) = first_table_scan(partial) {
                    if let Some(table) = catalog.physical_kv_table_by_id(scan.physical_table_id) {
                        if let Some(primary) =
                            table.indexes().iter().find(|index| index.clustered_primary)
                        {
                            index_names.push(format!("{}:{}", table.name(), primary.read().name));
                        }
                    }
                }
            }
            if let Some(scan) = reader.table_plan.as_ref().and_then(first_table_scan) {
                table_ids.push(logical_table_id(catalog, scan.physical_table_id));
            }
        }
        PhysicalPlan::PointGet(point) => {
            if let Some(index_id) = point.index_id {
                if let Some(table) = catalog.physical_kv_table_by_id(point.table_id) {
                    if let Some(index) = table
                        .indexes()
                        .iter()
                        .find(|index| index.read().id == index_id)
                    {
                        index_names.push(format!("{}:{}", table.name(), index.read().name));
                    }
                }
            }
        }
        PhysicalPlan::BatchPointGet(point) => {
            if let Some(index_id) = point.index_id {
                if let Some(table) = catalog.physical_kv_table_by_id(point.table_id) {
                    if let Some(index) = table
                        .indexes()
                        .iter()
                        .find(|index| index.read().id == index_id)
                    {
                        index_names.push(format!("{}:{}", table.name(), index.read().name));
                    }
                }
            }
        }
        PhysicalPlan::TableScan(scan) => {
            table_ids.push(logical_table_id(catalog, scan.physical_table_id));
        }
        PhysicalPlan::IndexScan(scan) => index_names.push(index_process_name(catalog, scan)),
        PhysicalPlan::TableSample(sample) => {
            table_ids.push(logical_table_id(catalog, sample.physical_table_id));
        }
        PhysicalPlan::Dml(root) => {
            if let Some(select) = root.select_plan.as_ref() {
                collect_executor_process_fields(select, catalog, table_ids, index_names);
            }
        }
        _ => {
            for child in plan.children() {
                collect_executor_process_fields(child, catalog, table_ids, index_names);
            }
        }
    }
}

/// Go `CollectPlanStatsVersion`: each scan's `StatsInfo().StatsVersion`, which
/// `initStats` takes from the table `GetStatsTable` planned it from --
/// `statistics.PseudoVersion` (zero) for a pseudo table.
pub fn collect_plan_stats_version(
    plan: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    stats_info: &mut std::collections::HashMap<String, u64>,
) {
    let stats_version = |stats: Option<&tidb_planner_property::stats_info::StatsInfo>| {
        stats.map_or(tidb_stats::PSEUDO_VERSION, tidb_planner_property::stats_info::StatsInfo::stats_version)
    };
    for child in plan.children() {
        collect_plan_stats_version(child, catalog, stats_info);
    }
    match plan {
        PhysicalPlan::ShuffleReceiver(receiver) => {
            collect_plan_stats_version(&receiver.data_source, catalog, stats_info);
        }
        PhysicalPlan::TableReader(reader) => {
            if let Some(inner) = reader.table_plan.as_ref() {
                collect_plan_stats_version(inner, catalog, stats_info);
            }
        }
        PhysicalPlan::IndexReader(reader) => {
            if let Some(inner) = reader.index_plan.as_ref() {
                collect_plan_stats_version(inner, catalog, stats_info);
            }
        }
        PhysicalPlan::IndexLookUpReader(reader) => {
            if let Some(inner) = reader.index_plan.as_ref() {
                collect_plan_stats_version(inner, catalog, stats_info);
            }
        }
        PhysicalPlan::IndexScan(scan) => {
            let name = table_name(catalog, scan.physical_table_id, None);
            stats_info.insert(name, stats_version(plan.stats_info()));
        }
        PhysicalPlan::TableScan(scan) => {
            let name = table_name(catalog, scan.physical_table_id, None);
            stats_info.insert(name, stats_version(plan.stats_info()));
        }
        PhysicalPlan::Dml(root) => {
            if let Some(select) = root.select_plan.as_ref() {
                collect_plan_stats_version(select, catalog, stats_info);
            }
        }
        _ => {}
    }
}

// Go EncodeFlatPlan's build-side-first tree, using the existing codec rather
// than serializing display rows. A scan's access object belongs to ExplainInfo
// in this format, a reader's partitions do not; the binary format keeps both in
// its typed field.
/// See the Go function this renders for.
pub fn encode_flat_plan_tree(operator: &ExplainOperator, depth: isize, output: &mut String) {
    let task = match &operator.task {
        ExplainTask::Root => tidb_plancodec::encode_task_type(true, 0),
        ExplainTask::Cop { store, .. } => tidb_plancodec::encode_task_type(
            false,
            match *store {
                "tiflash" => 1,
                "tidb" => 2,
                _ => 0,
            },
        ),
    };
    let mut info = operator
        .access_object
        .as_ref()
        .filter(|access| !matches!(access, tidb_planner_core_access::AccessObject::DynamicPartitions(_)))
        .map(ToString::to_string)
        .unwrap_or_default();
    if !operator.operator_info.is_empty() {
        if !info.is_empty() {
            info.push_str(", ");
        }
        info.push_str(&operator.operator_info);
    }
    // Go `getRuntimeInfoStr`: nothing without a `RuntimeStatsColl`, else
    // the rows, the execution info and `N/A` for an absent tracker.
    let (act_rows, analyze_info, memory_info, disk_info) = match operator.actual_rows {
        Some(rows) => (
            rows.to_string(),
            operator.execution_info.clone().unwrap_or_default(),
            operator
                .memory_info
                .clone()
                .unwrap_or_else(|| "N/A".to_owned()),
            operator
                .disk_info
                .clone()
                .unwrap_or_else(|| "N/A".to_owned()),
        ),
        None => Default::default(),
    };
    tidb_plancodec::encode_plan_node(
        depth,
        &format!("{}{}", operator.id, operator.label),
        &operator.operator,
        operator.estimated_rows.unwrap_or_default(),
        &task,
        &info,
        &act_rows,
        &analyze_info,
        &memory_info,
        &disk_info,
        output,
    );
    let mut encode = |child| encode_flat_plan_tree(child, depth + 1, output);
    match operator.children.as_slice() {
        // The build side goes before the probe side.
        [probe, build] if operator.need_reverse_driver_side => {
            encode(build);
            encode(probe);
        }
        children => children.iter().for_each(encode),
    }
}

/// Go `normalizeStore`: the store a pushed-down plan runs on, as
/// `kv.StoreType` numbers it (TiKV 0, TiFlash 1, TiDB 2, UnSpecified 255).
fn reader_store_code(store: tidb_kv::store_type::StoreType) -> u8 {
    match store {
        tidb_kv::store_type::StoreType::TiFlash => 1,
        tidb_kv::store_type::StoreType::TiDb => 2,
        tidb_kv::store_type::StoreType::TiKv => 0,
        tidb_kv::store_type::StoreType::Unspecified => 255,
    }
}

/// Go `NormalizeFlatPlan` over `FlattenPhysicalPlan(plan, false)`: one line per
/// operator of the SELECT part of the plan, in natural child order, then the
/// sha256 of the text. A DML contributes its select plan only; a plan without
/// one, or an empty rendering, has no digest.
#[must_use]
pub fn normalize_flat_plan(
    statement_context: &StmtContext,
    physical: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
) -> (std::sync::Arc<str>, std::sync::Arc<str>) {
    struct Walk<'a> {
        explainer: OperatorExplainer<'a>,
        output: String,
    }
    impl Walk<'_> {
        fn node(
            &mut self,
            plan: &PhysicalPlan,
            is_root: bool,
            store: u8,
            depth: isize,
            in_probe: bool,
        ) {
            // The recorded plan's `PhysicalShuffleReceiverStub` carries neither
            // a type nor an id (`flattenSingle` drops such operators), so its
            // data source takes the stub's place in the digest text.
            if let PhysicalPlan::ShuffleReceiver(receiver) = plan {
                self.node(&receiver.data_source, true, 2, depth, in_probe);
                return;
            }
            tidb_plancodec::normalize_plan_node(
                depth,
                plan.tp_as_child(in_probe),
                &tidb_plancodec::encode_task_type_for_normalize(is_root, store),
                |text| self.explainer.explain_normalized_info(plan, text),
                &mut self.output,
            );
            let next = depth + 1;
            match plan {
                PhysicalPlan::TableReader(reader) => {
                    if let Some(child) = reader.table_plan.as_ref() {
                        self.node(
                            child,
                            false,
                            reader_store_code(reader.store_type),
                            next,
                            false,
                        );
                    }
                }
                PhysicalPlan::IndexReader(reader) => {
                    if let Some(child) = reader.index_plan.as_ref() {
                        self.node(child, false, 0, next, false);
                    }
                }
                PhysicalPlan::IndexLookUpReader(reader) => {
                    if let Some(child) = reader.index_plan.as_ref() {
                        self.node(child, false, 0, next, in_probe);
                    }
                    if let Some(child) = reader.table_plan.as_ref() {
                        self.node(child, false, 0, next, true);
                    }
                }
                PhysicalPlan::IndexMergeReader(reader) => {
                    for child in &reader.partial_plans_raw {
                        self.node(child, false, 0, next, in_probe);
                    }
                    if let Some(child) = reader.table_plan.as_ref() {
                        self.node(child, false, 0, next, true);
                    }
                }
                PhysicalPlan::CTE(_) => {}
                _ => {
                    for (index, child) in plan.children().iter().enumerate() {
                        // Go `PhysicalLocalIndexLookUp`: the cloned table scan
                        // is the index-lookup probe.
                        let probe = in_probe
                            || (matches!(plan, PhysicalPlan::LocalIndexLookUp(_)) && index == 1);
                        self.node(child, is_root, store, next, probe);
                    }
                }
            }
        }
    }
    let select_plan = match physical {
        PhysicalPlan::Dml(root) => root.select_plan.as_ref(),
        other => Some(other),
    };
    // Shared texts, as Go's strings are: the process row, the summary and
    // Top SQL take references, and a cached plan's digest is computed once.
    let Some(select_plan) = select_plan else {
        return (std::sync::Arc::from(""), std::sync::Arc::from(""));
    };
    let mut walk = Walk {
        explainer: OperatorExplainer {
            eval_ctx: statement_context,
            statement_context,
            catalog,
            ignore_explain_id_suffix: true,
        },
        output: String::with_capacity(256),
    };
    walk.node(select_plan, true, 2, 0, false);
    if walk.output.is_empty() {
        return (std::sync::Arc::from(""), std::sync::Arc::from(""));
    }
    let digest = tidb_parser::digest_normalized(&walk.output).shared_str().clone();
    (walk.output.into(), digest)
}

/// The table facts Go's hint generation reads off a plan's `TableInfo`.
pub struct CatalogHints<'a>(pub &'a SessionExtendedInfoSchema);

impl crate::plan_hint::HintCatalog for CatalogHints<'_> {
    fn table_name(&self, table_id: i64) -> Option<String> {
        self.0
            .physical_kv_table_by_id(table_id)
            .map(|table| table.name())
    }

    fn has_clustered_primary_key(&self, table_id: i64) -> bool {
        self.0
            .physical_kv_table_by_id(table_id)
            .is_some_and(|table| {
                table.pk_handle_offset().is_some() || !table.common_handle_offsets().is_empty()
            })
    }
}

/// Go `Explain.explainOpRecursivelyInJSONFormat` over one operator: the
/// full (suffixed) explain id plus its label, and the runtime columns only
/// under ANALYZE (`prepareOperatorInfoForJSONFormat`).
fn explain_info_for_encode(operator: &ExplainOperator, analyze: bool) -> ExplainInfoForEncode {
    let (act_rows, execute_info, memory_info, disk_info) = if analyze {
        (
            operator
                .actual_rows
                .map_or_else(|| "N/A".to_owned(), |rows| rows.to_string()),
            // Go `getRuntimeInfoStr` under a `RuntimeStatsColl`: no execution
            // info until the plan's stats say otherwise.
            operator.execution_info.clone().unwrap_or_default(),
            operator
                .memory_info
                .clone()
                .unwrap_or_else(|| "N/A".to_owned()),
            operator
                .disk_info
                .clone()
                .unwrap_or_else(|| "N/A".to_owned()),
        )
    } else {
        Default::default()
    };
    ExplainInfoForEncode {
        id: operator.explain_id(false),
        est_rows: operator
            .estimated_rows
            .map_or_else(|| "N/A".to_owned(), |rows| format!("{rows:.2}")),
        act_rows,
        task_type: operator.task.to_string(),
        access_object: operator
            .access_object
            .as_ref()
            .map_or_else(String::new, ToString::to_string),
        execute_info,
        operator_info: operator.operator_info.clone(),
        memory_info,
        disk_info,
        total_memory_consumed: String::new(),
        sub_operators: operator
            .children
            .iter()
            .map(|child| explain_info_for_encode(child, analyze))
            .collect(),
    }
}

/// Go `JSONToString`: `json.Encoder` with a four-space indent and HTML
/// escaping off, so the text ends in the encoder's newline. Go also escapes
/// U+2028 and U+2029, which `serde_json` leaves raw.
///
/// `total_memory_consumed` is the root's, under the memory debug mode.
pub fn explain_tidb_json(roots: &[ExplainOperator], analyze: bool, total_memory_consumed: Option<String>) -> String {
    use serde::Serialize;
    let mut encodes: Vec<ExplainInfoForEncode> = roots
        .iter()
        .map(|root| explain_info_for_encode(root, analyze))
        .collect();
    if let Some(root) = encodes.first_mut() {
        root.total_memory_consumed = total_memory_consumed.unwrap_or_default();
    }
    let mut buffer = Vec::new();
    let formatter = serde_json::ser::PrettyFormatter::with_indent(b"    ");
    let mut serializer = serde_json::Serializer::with_formatter(&mut buffer, formatter);
    encodes
        .serialize(&mut serializer)
        .expect("explain operators serialize to JSON");
    let mut text = String::from_utf8(buffer).expect("serde_json writes UTF-8");
    text = text
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029");
    text.push('\n');
    text
}

/// Go `ExplainInfoForEncode`: the fields in Go's declaration order, with its
/// `omitempty` tags (`estRows` and `taskType` are always present).
#[derive(serde::Serialize)]
struct ExplainInfoForEncode {
    id: String,
    #[serde(rename = "estRows")]
    est_rows: String,
    #[serde(rename = "actRows", skip_serializing_if = "String::is_empty")]
    act_rows: String,
    #[serde(rename = "taskType")]
    task_type: String,
    #[serde(rename = "accessObject", skip_serializing_if = "String::is_empty")]
    access_object: String,
    #[serde(rename = "executeInfo", skip_serializing_if = "String::is_empty")]
    execute_info: String,
    #[serde(rename = "operatorInfo", skip_serializing_if = "String::is_empty")]
    operator_info: String,
    #[serde(rename = "memoryInfo", skip_serializing_if = "String::is_empty")]
    memory_info: String,
    #[serde(rename = "diskInfo", skip_serializing_if = "String::is_empty")]
    disk_info: String,
    #[serde(rename = "totalMemoryConsumed", skip_serializing_if = "String::is_empty")]
    total_memory_consumed: String,
    #[serde(rename = "subOperators", skip_serializing_if = "Vec::is_empty")]
    sub_operators: Vec<ExplainInfoForEncode>,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn dynamic_partitions_belong_to_readers_not_scans() {
        use tidb_planner_core_operator_physicalop::*;
        let catalog = tidb_infoschema_perfschema::mock_catalog();
        for (all_partitions, names, expected) in [
            (true, Vec::new(), "partition:all"),
            (
                false,
                vec!["p0".to_owned(), "p2".to_owned()],
                "partition:p0,p2",
            ),
        ] {
            let access = tidb_planner_core_access::DynamicPartitionAccessObject {
                database: "test".to_owned(),
                table: "t".to_owned(),
                all_partitions,
                partitions: names,
                error: String::new(),
            };
            let table = PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableScan {
                dynamic_partition_access: Some(access.clone()),
                ..Default::default()
            }));
            let index = PhysicalPlan::IndexScan(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalIndexScan {
                dynamic_partition_access: Some(access),
                ..Default::default()
            }));
            let readers = [
                PhysicalPlan::TableReader(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableReader {
                    table_plan: Some(table.clone()),
                    ..Default::default()
                })),
                PhysicalPlan::IndexReader(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalIndexReader {
                    index_plan: Some(index.clone()),
                    ..Default::default()
                })),
                PhysicalPlan::IndexLookUpReader(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalIndexLookUpReader {
                    index_plan: Some(index.clone()),
                    table_plan: Some(table.clone()),
                    ..Default::default()
                })),
                PhysicalPlan::IndexMergeReader(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalIndexMergeReader {
                    partial_plans_raw: vec![index.clone()],
                    table_plan: Some(table.clone()),
                    ..Default::default()
                })),
            ];
            for reader in readers {
                assert_eq!(
                    physical_access(&reader, &catalog, None)
                        .unwrap()
                        .to_string(),
                    expected
                );
            }
            for scan in [table, index] {
                let Some(AccessObject::Scan(access)) = physical_access(&scan, &catalog, None)
                else {
                    panic!("scan has a scan access object");
                };
                assert!(access.partitions.is_empty());
            }
        }
    }

    #[test]
    fn physical_join_names_match_go_plancodec_types() {
        assert_eq!(
            PhysicalPlan::HashJoin(Default::default()).tp(),
            "HashJoin"
        );
        assert_eq!(
            PhysicalPlan::MergeJoin(Default::default()).tp(),
            "MergeJoin"
        );

        assert_eq!(
            PhysicalPlan::IndexJoin(Default::default()).tp(),
            "IndexJoin"
        );
        assert_eq!(
            PhysicalPlan::IndexHashJoin(Default::default()).tp(),
            "IndexHashJoin"
        );
    }

    #[test]
    fn brief_binary_plan_renders_bound_selection_parameters() {
        let ctx = StmtContext::for_query()
            .with_prepared_params(vec![tidb_datatype::Datum::Int(42)].into());
        let mut parameter = tidb_expr::constant::Constant::new(
            tidb_datatype::Datum::Int(0),
            tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
        );
        parameter.param_marker = Some(tidb_expr::constant::ParamMarker { order: 0 });
        let mut selection = tidb_planner_core_operator_physicalop::PhysicalSelection {
            conditions: vec![tidb_expr::expression::Expression::Constant(parameter)].into(),
            ..Default::default()
        };
        selection.base.set_children(vec![PhysicalPlan::TableDual(Default::default())]);
        let plan = PhysicalPlan::Selection(tidb_planner_core_operator_physicalop::PlanBox::new(selection));
        assert!(
            !super::get_brief_binary_plan(&ctx, &plan, &tidb_infoschema_perfschema::mock_catalog(), &[], true)
                .is_empty()
        );
    }
}
