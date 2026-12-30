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

//! Go `pkg/planner/core/rule/collect_column_stats_usage.go`.
//!
//! The collector runs after predicate pushdown and before physical planning.
//! It follows column lineage through every schema-changing logical operator,
//! then reports the base-table columns whose statistics the optimizer reads.
//! `true` means the histogram payload is required; `false` means metadata such
//! as NDV is sufficient.

use tidb_model::TableInfoHolder;
use tidb_planner_property::stats_info::HistCollExt as _;
use hashbrown::{HashMap, HashSet};

use tidb_expr::column::Column;
use tidb_expr::expr_util::extract_columns_and_cor_columns_from_expressions;
use tidb_expr::expression::Expression;
use tidb_expr::simple_expr::column_refs;
use tidb_model::TableItemID;

use tidb_planner_core_operator_logicalop::LogicalPlan;
use tidb_planner_core_operator_logicalop::data_source::DataSource;
use tidb_planner_core_operator_logicalop::fold::{Descend, OwnedRewrite, fold_owned};
use tidb_planner_core_operator_logicalop::plan_context::{HintWarningSink, LogicalOptRule, RuleContext};
use crate::rule_prune_indexes::prune_data_source_with_options;
use tidb_planner_core_base::PlanError;

use tidb_stats::table_statistics::ColumnStatsUsage;


/// Go `SyncWaitStatsLoadPoint`.
pub struct SyncWaitStatsLoadPoint;

impl LogicalOptRule for SyncWaitStatsLoadPoint {
    fn optimize(
        &self,
        ctx: &RuleContext<'_>,
        plan: LogicalPlan,
    ) -> Result<(LogicalPlan, bool), (LogicalPlan, PlanError)> {
        if let Some(requester) = ctx.statistics_load {
            if let Err(error) = requester.wait() {
                return Err((plan, error));
            }
            return requester.initialize(plan).map(|plan| (plan, false));
        }
        Ok((plan, false))
    }

    fn name(&self) -> &'static str {
        "sync_wait_stats_load_point"
    }
}

/// Go `CollectPredicateColumnsPoint`.
pub struct CollectPredicateColumnsPoint;

impl LogicalOptRule for CollectPredicateColumnsPoint {
    fn optimize(
        &self,
        ctx: &RuleContext<'_>,
        plan: LogicalPlan,
    ) -> Result<(LogicalPlan, bool), (LogicalPlan, PlanError)> {
        let (plan, usage) = collect_column_stats_usage(
            plan,
            InterestingColumnPruner {
                threshold: ctx.opt_index_prune_threshold,
                prefix_single_scan: ctx.opt_prefix_index_single_scan,
                prefer_index_merge_by_fix_control: ctx.prefer_index_merge_by_fix_control,
                scale_ndv_skew_ratio: ctx.scale_ndv_skew_ratio,
                skip_scan_enabled: ctx.skip_scan_enabled,
                hint_warning_sink: ctx.hint_warning_sink,
                kept_index_ids: HashMap::new(),
            },
        );
        if let Some(requester) = ctx.statistics_load {
            if let Err(error) = requester.request(&usage) {
                return Err((plan, error));
            }
        }
        Ok((plan, false))
    }

    fn name(&self) -> &'static str {
        "collect_predicate_columns_point"
    }
}

/// Go `CollectPredicateColumnsPoint.Optimize`'s load of the needed items:
/// under `tidb_stats_load_sync_wait` they are requested
/// ([`request_load_stats`]); without it every needed item is queued for the
/// async loader as it is (only `SendLoadRequests` drops the items the cache
/// already holds). `demand` is the statement's
/// [`statistics_demand`](tidb_stats_handle::catalog_statistics::CatalogStatistics::statistics_demand).
///
/// # Errors
/// [`request_load_stats`]'s.
pub fn load_needed_items(
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    ctx: &tidb_sessionctx::StmtContext,
    demand: &HashMap<TableItemID, bool>,
) -> Result<(), PlanError> {
    use tidb_stats_handle::stmt_ctx::StatsStmtCtx as _;
    let sync_wait = ctx.stats_load_wait_ms();
    if sync_wait > 0 {
        return request_load_stats(catalog, ctx, demand, sync_wait);
    }
    // The domain's demand, which its asynchronous loader drains.
    let Some(loads) = ctx.stats_handle().sync_load_service() else {
        return Ok(());
    };
    for (item, full_load) in demand {
        loads.queue_async_load(*item, *full_load);
    }
    Ok(())
}

/// Go `RequestLoadStats`: the statistics handle's `SendLoadRequests` for the
/// needed items the cache does not hold, waited for at
/// [`SyncWaitStatsLoadPoint`] within `sync_wait` milliseconds (already
/// capped by `max_execution_time`).
///
/// # Errors
/// None today: `SendLoadRequests` only hands the items to the workers.
pub fn request_load_stats(
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    ctx: &tidb_sessionctx::StmtContext,
    demand: &HashMap<TableItemID, bool>,
    sync_wait: u64,
) -> Result<(), PlanError> {
    use tidb_stats_handle::catalog_statistics::CatalogStatistics as _;
    use tidb_stats_handle::stmt_ctx::StatsStmtCtx as _;
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/planner/core/rule/assertSyncWaitFailed").is_some_and(|val| val.bool())
        && sync_wait != 1
    {
        panic!("syncWait should be 1(ms)");
    }
    let timeout = std::time::Duration::from_millis(sync_wait);
    // Go `statsSyncLoad.SendLoadRequests`: `removeHistLoadedColumns`, then
    // one singleflight request per remaining item.
    let remained_items = catalog.statistics_load_items(ctx.stats_handle(), demand);
    if remained_items.is_empty() {
        return Ok(());
    }
    let Some(service) = ctx.stats_handle().sync_load_service() else {
        return Ok(());
    };
    let result_ch = service.request(&remained_items, timeout);
    ctx.install_pending_statistics_load(result_ch, remained_items, timeout);
    Ok(())
}

/// Go `SyncWaitStatsLoad`: waits for the loads [`request_load_stats`] sent,
/// recording the wait as `DurationOptimizer.StatsSyncWait`. A failed wait
/// marks the statement `IsSyncStatsFailed`; under
/// `tidb_stats_load_pseudo_timeout` the statement goes on with pseudo
/// statistics, skipping the plan cache, with the error as a warning.
///
/// # Errors
/// The wait's error, when `tidb_stats_load_pseudo_timeout` is off.
pub fn sync_wait_stats_load(ctx: &tidb_sessionctx::StmtContext) -> Result<(), PlanError> {
    use tidb_stats_handle::stmt_ctx::StatsStmtCtx as _;
    /// Go `SyncWaitStatsLoad`'s deferred `DurationOptimizer.StatsSyncWait`.
    struct RecordStatsSyncWait<'a>(&'a tidb_sessionctx::StmtContext, std::time::Instant);
    impl Drop for RecordStatsSyncWait<'_> {
        fn drop(&mut self) {
            self.0.phase_durations().set_stats_sync_wait(self.1.elapsed());
        }
    }
    if ctx.sync_stats_failed() {
        return Ok(());
    }
    let Some(stats_load) = ctx.take_pending_statistics_load() else {
        return Ok(());
    };
    if stats_load.items.is_empty() {
        return Ok(());
    }
    let _record_wait = RecordStatsSyncWait(ctx, std::time::Instant::now());
    let Err(error) = tidb_stats_handle_syncload::sync_load::SyncLoadService::sync_wait_stats_load(
        stats_load.receivers,
        &stats_load.items,
        stats_load.timeout,
        stats_load.started,
        ctx.stats_handle().sync_load_service().as_deref(),
    ) else {
        return Ok(());
    };
    ctx.report_sync_stats_failed();
    if ctx.stats_load_pseudo_timeout() {
        ctx.set_skip_plan_cache("sync-load timed out and fell back to pseudo stats");
        ctx.append_warning_parts(1105, error);
        return Ok(());
    }
    Err(PlanError::internal(error))
}

#[derive(Clone, Default)]
struct InterestingColumnsDown {
    join_columns: Vec<Column>,
    ordering_columns: Vec<Column>,
    asked_col_groups: Vec<Vec<Column>>,
}

struct InterestingColumnPruner<'a> {
    threshold: i32,
    prefix_single_scan: bool,
    prefer_index_merge_by_fix_control: bool,
    scale_ndv_skew_ratio: f64,
    /// [`RuleContext::skip_scan_enabled`].
    skip_scan_enabled: &'a dyn Fn() -> bool,
    hint_warning_sink: Option<&'a dyn HintWarningSink>,
    kept_index_ids: HashMap<i64, HashSet<i64>>,
}

/// Refresh loaded group profiles with the statement's NDV scale blend.
pub fn refresh_source_group_ndvs_with_scale_ratio(source: &mut DataSource, ratio: f64) {
    InterestingColumnPruner::refresh_group_ndvs(source, ratio);
}

impl InterestingColumnPruner<'_> {
    fn record_asked_groups(source: &mut DataSource, groups: &[Vec<Column>], scale_ndv_skew_ratio: f64) {
        if groups.is_empty() {
            return;
        }
        if tidb_filter::is_system_schema(&tidb_mysql::to_lowercase_cow(&source.db_name)) {
            return;
        }
        let Some(schema) = source.base.base.schema() else {
            return;
        };
        source.asked_column_group.extend(
            groups
                .iter()
                .filter(|group| group.iter().all(|column| schema.contains(column)))
                .cloned(),
        );
        Self::refresh_group_ndvs(source, scale_ndv_skew_ratio);
    }

    /// Go `getGroupNDVs` (`pkg/planner/core/stats.go:491`): every loaded
    /// index whose whole column list EXACTLY matches one of the source's
    /// asked column groups publishes its own NDV as that group's exact NDV.
    /// A join or aggregation above the source then estimates from the
    /// composite NDV instead of the largest single-column NDV.
    fn refresh_group_ndvs(source: &mut DataSource, scale_ndv_skew_ratio: f64) {
        let Some(table_stats) = source.table_stats.as_mut() else {
            return;
        };
        if source.asked_column_group.is_empty() && table_stats.group_ndvs().is_empty() {
            return;
        }
        let index_ndvs = table_stats
            .hist_coll()
            .map(|hist_coll| hist_coll.index_ndvs().values().cloned().collect::<Vec<_>>())
            .unwrap_or_default();
        let mut group_ndvs = Vec::new();
        for (columns, ndv) in index_ndvs {
            if !ndv.is_finite() || ndv <= 0.0 {
                continue;
            }
            let mut sorted = columns;
            sorted.sort_unstable();
            for group in &source.asked_column_group {
                let mut asked = group
                    .iter()
                    .map(|column| column.unique_id)
                    .collect::<Vec<_>>();
                asked.sort_unstable();
                if asked == sorted {
                    group_ndvs.push(tidb_planner_property::stats_info::GroupNdv {
                        columns: sorted.clone(),
                        ndv,
                    });
                    break;
                }
            }
        }
        let table_row_count = table_stats.row_count();
        table_stats.set_group_ndvs(group_ndvs.clone());
        // `DeriveStats4DataSource` may already have copied the table profile
        // onto the plan; Go keeps ONE `ds.TableStats` object whose `Scale`
        // re-scales the group NDVs, so the live profile gets the group NDVs
        // scaled from the TABLE row count to the plan's own row count.
        if let Some(stats) = source.base.base.stats_info().cloned() {
            let scale_ndv = tidb_planner_cardinality::ndv::scale_ndv;
            let mut stats = stats;
            let scaled = group_ndvs
                .iter()
                .map(|group| tidb_planner_property::stats_info::GroupNdv {
                    columns: group.columns.clone(),
                    ndv: scale_ndv(
                        group.ndv,
                        table_row_count,
                        stats.row_count(),
                        scale_ndv_skew_ratio,
                    ),
                })
                .collect();
            stats.set_group_ndvs(scaled);
            source.base.base.set_stats(Some(stats));
        }
    }

    fn add_node_columns(node: &LogicalPlan, down: &mut InterestingColumnsDown) {
        match node {
            LogicalPlan::Join(join) => {
                for condition in &join.equal_conditions {
                    down.join_columns
                        .extend(condition.args.iter().flat_map(column_refs).cloned());
                }
                for condition in &join.other_conditions {
                    down.join_columns.extend(column_refs(condition).into_iter().cloned());
                }
            }
            LogicalPlan::Apply(apply) => {
                for condition in &apply.join.equal_conditions {
                    down.join_columns
                        .extend(condition.args.iter().flat_map(column_refs).cloned());
                }
                for condition in &apply.join.other_conditions {
                    down.join_columns.extend(column_refs(condition).into_iter().cloned());
                }
            }
            LogicalPlan::Sort(sort) => {
                for item in &sort.by_items {
                    down.ordering_columns.extend(column_refs(&item.expr).into_iter().cloned());
                }
            }
            LogicalPlan::TopN(topn) => {
                for item in &topn.by_items {
                    down.ordering_columns.extend(column_refs(&item.expr).into_iter().cloned());
                }
            }
            LogicalPlan::Window(window) => down
                .ordering_columns
                .extend(window.order_by.iter().map(|item| item.col.clone())),
            LogicalPlan::Aggregation(aggregation) => {
                for item in &aggregation.group_by_items {
                    down.ordering_columns.extend(column_refs(item).into_iter().cloned());
                }
                for function in &aggregation.agg_funcs {
                    if matches!(
                        function.name(),
                        tidb_planner_core_operator_logicalop::aggregation::AGG_FUNC_MIN | tidb_planner_core_operator_logicalop::aggregation::AGG_FUNC_MAX
                    ) {
                        for argument in function.args() {
                            down.ordering_columns.extend(column_refs(argument).into_iter().cloned());
                        }
                    }
                }
            }
            LogicalPlan::DataSource(_)
            | LogicalPlan::Projection(_)
            | LogicalPlan::Selection(_)
            | LogicalPlan::Limit(_)
            | LogicalPlan::MaxOneRow(_)
            | LogicalPlan::Lock(_)
            | LogicalPlan::Sequence(_)
            | LogicalPlan::UnionAll(_)
            | LogicalPlan::PartitionUnionAll(_)
            | LogicalPlan::UnionScan(_)
            | LogicalPlan::TableScan(_)
            | LogicalPlan::IndexScan(_)
            | LogicalPlan::TiKVSingleGather(_)
            | LogicalPlan::CTE(_)
            | LogicalPlan::CTETable(_)
            | LogicalPlan::TableDual(_)
            | LogicalPlan::Expand(_)
            | LogicalPlan::MemTable(_)
            | LogicalPlan::Show(_)
            | LogicalPlan::ShowDDLJobs(_) => {}
        }
    }

    fn collect_for_source(source: &DataSource, down: &InterestingColumnsDown) -> Vec<Column> {
        let Some(schema) = source.base.base.schema() else {
            return Vec::new();
        };
        let mut seen = HashSet::new();
        let mut interesting = Vec::new();
        for condition in source.pushed_down_conds.iter().chain(&source.all_conds) {
            let columns = column_refs(condition);
            if columns.iter().all(|column| schema.contains(column)) {
                for column in columns {
                    if seen.insert(column.unique_id) {
                        interesting.push(column.clone());
                    }
                }
            }
        }
        for column in down.join_columns.iter().chain(&down.ordering_columns) {
            if schema.contains(column) && seen.insert(column.unique_id) {
                interesting.push(column.clone());
            }
        }
        interesting
    }

    fn prune_source(&mut self, source: &mut DataSource, down: &InterestingColumnsDown) {
        if self.threshold >= 0 {
            source.interesting_columns = Self::collect_for_source(source, down);
        }
        self.prune_indexes_for_data_source(source);
    }

    /// Go `pruneIndexesForDataSource`.
    fn prune_indexes_for_data_source(&mut self, source: &mut DataSource) {
        if source.all_possible_access_paths.len() > 1 {
            tidb_variable::relevant_opt::record_relevant_opt_var(tidb_vardef::tidb_vars::TIDB_OPT_INDEX_PRUNE_THRESHOLD);
        }
        // A negative threshold turns the pruning off.
        if self.threshold < 0 {
            return;
        }
        let hinted_index = source
            .all_possible_access_paths
            .iter()
            .find(|path| path.force_skip_scan)
            .and_then(|path| path.index.as_ref())
            .map(|index| index.read().id);
        let Some(kept) = prune_data_source_with_options(
            source,
            self.threshold,
            self.prefix_single_scan,
            self.prefer_index_merge_by_fix_control,
        ) else {
            return;
        };
        if hinted_index.is_some_and(|id| !kept.contains(&id)) && (self.skip_scan_enabled)() {
            if let Some(sink) = self.hint_warning_sink {
                sink.set_hint_warning(
                    "skip_scan is inapplicable because the named index is missing from the remaining access paths",
                );
            }
        }
        self.kept_index_ids
            .entry(source.physical_table_id)
            .or_default()
            .extend(kept);
    }
}

impl OwnedRewrite for InterestingColumnPruner<'_> {
    type Down = InterestingColumnsDown;
    type Up = ();

    fn descend(
        &mut self,
        node: &mut LogicalPlan,
        mut down: Self::Down,
    ) -> Descend<Self::Down, Self::Up> {
        let child_groups = node.extract_col_groups(&down.asked_col_groups);
        if self.threshold >= 0 {
            Self::add_node_columns(node, &mut down);
        }
        match node {
            LogicalPlan::DataSource(source) => {
                Self::record_asked_groups(source, &down.asked_col_groups, self.scale_ndv_skew_ratio);
                self.prune_source(source, &down);
                Descend::Stop(())
            }
            LogicalPlan::IndexScan(scan) => {
                if let Some(source) = scan.source.as_deref_mut() {
                    Self::record_asked_groups(source, &down.asked_col_groups, self.scale_ndv_skew_ratio);
                    // Go does not populate InterestingColumns for scan-source
                    // wrappers in `CollectColumnStatsUsage`.
                    self.prune_indexes_for_data_source(source);
                }
                down.asked_col_groups = child_groups;
                Descend::Children(tidb_planner_core_operator_logicalop::fold::Downs::from_elem(down, node.children().len()))
            }
            LogicalPlan::TableScan(scan) => {
                if let Some(source) = scan.source.as_deref_mut() {
                    Self::record_asked_groups(source, &down.asked_col_groups, self.scale_ndv_skew_ratio);
                    self.prune_indexes_for_data_source(source);
                }
                down.asked_col_groups = child_groups;
                Descend::Children(tidb_planner_core_operator_logicalop::fold::Downs::from_elem(down, node.children().len()))
            }
            LogicalPlan::CTE(cte) => {
                if let Some(class) = &cte.cte {
                    let mut class = class.write().unwrap();
                    if let Some(seed) = class.seed_part_logical_plan.take() {
                        let (seed, ()) = fold_owned(self, *seed, InterestingColumnsDown::default());
                        class.seed_part_logical_plan = Some(Box::new(seed));
                    }
                    if let Some(recursive) = class.recursive_part_logical_plan.take() {
                        let (recursive, ()) =
                            fold_owned(self, *recursive, InterestingColumnsDown::default());
                        class.recursive_part_logical_plan = Some(Box::new(recursive));
                    }
                }
                down.asked_col_groups = child_groups;
                Descend::Children(tidb_planner_core_operator_logicalop::fold::Downs::from_elem(down, node.children().len()))
            }
            _ => {
                down.asked_col_groups = child_groups;
                Descend::Children(tidb_planner_core_operator_logicalop::fold::Downs::from_elem(down, node.children().len()))
            }
        }
    }

    fn ascend(&mut self, node: LogicalPlan, _children: tidb_planner_core_operator_logicalop::fold::Ups<Self::Up>) -> (LogicalPlan, Self::Up) {
        (node, ())
    }
}

/// The base-table columns that one expression column takes its statistics
/// from: one for a stored column, so they are kept inline and searched.
type StatsColumns = smallvec::SmallVec<[(TableItemID, bool); 1]>;

#[derive(Default)]
struct Collector {
    result: ColumnStatsUsage,
    /// Expression `Column.UniqueID` -> base-table columns contributing stats;
    /// the value is true when the table column is there only as the base
    /// column of a virtual generated column (Go `colMap`, e55756b2312).
    column_map: HashMap<i64, StatsColumns>,
    /// Go `directCols`: the predicate columns there on their own account.
    direct_columns: HashSet<TableItemID>,
}

impl Collector {
    fn add_column(&mut self, column: &Column, full_load: bool) {
        let Some(items) = self.column_map.get(&column.unique_id) else {
            return;
        };
        for (item, base_only) in items {
            if *base_only {
                if !self.direct_columns.contains(item) {
                    self.result.base_only_columns.insert(*item);
                }
            } else {
                self.direct_columns.insert(*item);
                self.result.base_only_columns.remove(item);
            }
            self.result
                .predicate_columns
                .entry(*item)
                .and_modify(|current| *current |= full_load)
                .or_insert(full_load);
        }
    }

    fn add_expressions(&mut self, expressions: &[Expression], full_load: bool) {
        for column in extract_columns_and_cor_columns_from_expressions(expressions) {
            self.add_column(column, full_load);
        }
    }

    fn update_column<'a>(&mut self, output: &Column, related: impl IntoIterator<Item = &'a Column>) {
        let mut items = StatsColumns::new();
        for column in related {
            if let Some(mapped) = self.column_map.get(&column.unique_id) {
                items.extend(mapped.iter().copied());
            }
        }
        let output = self.column_map.entry(output.unique_id).or_default();
        for (item, base_only) in items {
            match output.iter_mut().find(|(known, _)| *known == item) {
                // A column there on its own account stays so.
                Some((_, previous)) => *previous &= base_only,
                None => output.push((item, base_only)),
            }
        }
    }

    fn update_column_from_expressions(&mut self, output: &Column, expressions: &[Expression]) {
        self.update_column(
            output,
            extract_columns_and_cor_columns_from_expressions(expressions),
        );
    }

    fn collect_data_source(&mut self, source: &DataSource) {
        if tidb_filter::is_system_schema(&tidb_mysql::to_lowercase_cow(&source.db_name)) {
            return;
        }
        self.result
            .visited_logical_table_ids
            .insert(source.table_id());
        if source.table_id() != source.physical_table_id {
            self.result
                .table_partition_ids
                .entry(source.table_id())
                .or_default()
                .push(source.physical_table_id);
        }
        if let Some(schema) = source.base.base.schema() {
            for column in &schema.columns {
                if column.id <= 0 {
                    continue;
                }
                let mut items = StatsColumns::new();
                items.push((
                    TableItemID {
                        table_id: source.table_id(),
                        id: column.id,
                        is_index: false,
                        is_sync_load_failed: false,
                    },
                    false,
                ));
                // A virtual generated column has no statistics of its own.
                // Conditions on one that reads a single stored column are
                // estimated from that column's statistics, so load them too.
                if let Some(base) = tidb_planner_cardinality::virtual_column::virtual_column_base_column(column)
                    .filter(|base| base.id > 0)
                {
                    items.push((
                        TableItemID {
                            table_id: source.table_id(),
                            id: base.id,
                            is_index: false,
                            is_sync_load_failed: false,
                        },
                        true,
                    ));
                }
                self.column_map.insert(column.unique_id, items);
            }
        }
        self.add_expressions(&source.pushed_down_conds, true);
    }

    fn collect_join(&mut self, join: &tidb_planner_core_operator_logicalop::join::LogicalJoin) {
        for condition in &join.equal_conditions {
            self.add_expressions(condition.get_args(), false);
        }
        for conditions in [&join.left_conditions, &join.right_conditions, &join.other_conditions] {
            self.add_expressions(conditions, false);
        }
    }

    fn collect_union(&mut self, plan: &LogicalPlan) {
        let Some(schema) = plan.schema() else {
            return;
        };
        for (position, output) in schema.columns.iter().enumerate() {
            self.update_column(
                output,
                plan.children()
                    .iter()
                    .filter_map(|child| child.schema()?.columns.get(position)),
            );
        }
    }

    fn collect_node(&mut self, plan: &LogicalPlan) {
        match plan {
            LogicalPlan::DataSource(source) => self.collect_data_source(source),
            LogicalPlan::IndexScan(scan) => {
                if let Some(source) = scan.source.as_deref() {
                    self.collect_data_source(source);
                    self.add_expressions(&scan.access_conds, true);
                }
            }
            LogicalPlan::TableScan(scan) => {
                if let Some(source) = scan.source.as_deref() {
                    self.collect_data_source(source);
                    self.add_expressions(&scan.access_conds, true);
                }
            }
            LogicalPlan::Projection(projection) => {
                if let Some(schema) = plan.schema() {
                    for (output, expression) in schema.columns.iter().zip(&projection.exprs) {
                        self.update_column_from_expressions(
                            output,
                            std::slice::from_ref(expression),
                        );
                    }
                }
            }
            LogicalPlan::Selection(selection) => {
                self.add_expressions(&selection.conditions, false);
            }
            LogicalPlan::Aggregation(aggregation) => {
                self.add_expressions(&aggregation.group_by_items, false);
                if let Some(schema) = plan.schema() {
                    for (output, function) in schema.columns.iter().zip(&aggregation.agg_funcs) {
                        self.update_column_from_expressions(output, function.args());
                    }
                }
            }
            LogicalPlan::Window(window) => {
                for item in &window.partition_by {
                    self.add_column(&item.col, false);
                }
                if let Some(schema) = plan.schema() {
                    let outputs = window.get_window_result_columns(schema);
                    for (output, function) in outputs.iter().zip(&window.window_func_descs) {
                        self.update_column_from_expressions(output, &function.base.args);
                    }
                }
            }
            LogicalPlan::Join(join) => self.collect_join(join),
            LogicalPlan::Apply(apply) => {
                self.collect_join(&apply.join);
                for correlated in &apply.cor_cols {
                    self.add_column(&correlated.column, false);
                }
            }
            LogicalPlan::Sort(sort) => {
                for item in &sort.by_items {
                    self.add_expressions(std::slice::from_ref(&item.expr), false);
                }
            }
            LogicalPlan::TopN(topn) => {
                for item in &topn.by_items {
                    self.add_expressions(std::slice::from_ref(&item.expr), false);
                }
            }
            LogicalPlan::UnionAll(_) | LogicalPlan::PartitionUnionAll(_) => {
                self.collect_union(plan);
            }
            LogicalPlan::CTE(cte) => {
                let Some(class) = &cte.cte else {
                    self.result.operator_count += 1;
                    return;
                };
                let class = class.read().unwrap();
                if let Some(seed) = class.seed_part_logical_plan.as_deref() {
                    self.collect_tree(seed);
                }
                if let Some(recursive) = class.recursive_part_logical_plan.as_deref() {
                    self.collect_tree(recursive);
                }
                if let (Some(schema), Some(seed_schema)) = (
                    plan.schema(),
                    class
                        .seed_part_logical_plan
                        .as_deref()
                        .and_then(LogicalPlan::schema),
                ) {
                    let recursive_schema = class
                        .recursive_part_logical_plan
                        .as_deref()
                        .and_then(LogicalPlan::schema);
                    for (position, output) in schema.columns.iter().enumerate() {
                        let related = seed_schema
                            .columns
                            .get(position)
                            .into_iter()
                            .chain(
                                recursive_schema
                                    .and_then(|schema| schema.columns.get(position)),
                            );
                        self.update_column(output, related);
                    }
                    if class.is_distinct {
                        for column in &schema.columns {
                            self.add_column(column, false);
                        }
                    }
                }
            }
            LogicalPlan::CTETable(table) => {
                if let (Some(schema), Some(seed_schema)) = (plan.schema(), &table.seed_schema) {
                    for (output, seed) in schema.columns.iter().zip(&seed_schema.columns) {
                        self.update_column(output, std::iter::once(seed));
                    }
                }
            }
            LogicalPlan::Limit(_)
            | LogicalPlan::MaxOneRow(_)
            | LogicalPlan::Lock(_)
            | LogicalPlan::Sequence(_)
            | LogicalPlan::UnionScan(_)
            | LogicalPlan::TiKVSingleGather(_)
            | LogicalPlan::TableDual(_)
            | LogicalPlan::Expand(_)
            | LogicalPlan::MemTable(_)
            | LogicalPlan::Show(_)
            | LogicalPlan::ShowDDLJobs(_) => {}
        }
        self.result.operator_count += 1;
    }

    fn collect_tree(&mut self, root: &LogicalPlan) {
        enum Step<'a> {
            Enter(&'a LogicalPlan),
            Exit(&'a LogicalPlan),
        }
        // A plan's depth twice over; most fit without growing.
        let mut work = smallvec::SmallVec::<[Step<'_>; 16]>::new();
        work.push(Step::Enter(root));
        while let Some(step) = work.pop() {
            match step {
                Step::Enter(plan) => {
                    work.push(Step::Exit(plan));
                    for child in plan.children().iter().rev() {
                        work.push(Step::Enter(child));
                    }
                }
                Step::Exit(plan) => self.collect_node(plan),
            }
        }
    }
}

/// The usage part of Go `CollectColumnStatsUsage`, of a plan that stays as it is.
pub fn collect_column_stats_usage_readonly(plan: &LogicalPlan) -> ColumnStatsUsage {
    let mut collector = Collector::default();
    collector.collect_tree(plan);
    collector.result
}

/// Go `CollectColumnStatsUsage`: populate DataSource column-group and
/// interesting-column state while collecting base-column statistics usage.
/// The returned plan is the ownership-safe equivalent of Go mutating the
/// pointed-to logical tree.
#[must_use]
fn collect_column_stats_usage(
    plan: LogicalPlan,
    mut preparation: InterestingColumnPruner<'_>,
) -> (LogicalPlan, ColumnStatsUsage) {
    let (plan, ()) = fold_owned(&mut preparation, plan, InterestingColumnsDown::default());
    let mut usage = collect_column_stats_usage_readonly(&plan);
    usage.kept_index_ids = preparation.kept_index_ids;
    (plan, usage)
}

#[cfg(test)]
mod tests {
    use tidb_model::TableInfoHolder;
    use std::cell::{Cell, RefCell};

    use tidb_datatype::{FieldType, FieldTypeCode};
    use tidb_expr::column::Column;
    use tidb_expr::expression::{Expression, ScalarFunction};
    use tidb_expr::schema::Schema;

    use super::*;
    use tidb_planner_core_operator_logicalop::plan_context::StatisticsLoadRequester;
    use tidb_planner_util::path::AccessPath;
    use tidb_planner_core_operator_logicalop::join::LogicalJoin;
    use tidb_planner_core_operator_logicalop::projection::LogicalProjection;

    /// [`collect_column_stats_usage`] under default settings but for `threshold`.
    fn usage_of(plan: LogicalPlan, threshold: i32) -> (LogicalPlan, ColumnStatsUsage) {
        let preparation = InterestingColumnPruner {
            threshold,
            prefix_single_scan: false,
            prefer_index_merge_by_fix_control: false,
            scale_ndv_skew_ratio: tidb_planner_cardinality::derive_stats::DEF_SCALE_NDV_SKEW_RATIO,
            skip_scan_enabled: &|| false,
            hint_warning_sink: None,
            kept_index_ids: HashMap::new(),
        };
        collect_column_stats_usage(plan, preparation)
    }
    use crate::test_support::{test_context, TEST_BUILDER};
    use tidb_planner_core_operator_logicalop::selection::LogicalSelection;
    use tidb_planner_core_operator_logicalop::BaseLogicalPlan;
    use tidb_planner_core_base::PlanIdAllocator;
    use tidb_planner_property::stats_info::StatsInfo;

    fn column(id: i64) -> Column {
        let mut column = Column::new(id, FieldType::new(FieldTypeCode::LongLong));
        column.id = id;
        column
    }

    fn base(id: i32, name: &str, schema: &[i64]) -> BaseLogicalPlan {
        let mut base = BaseLogicalPlan::with_id(id, name, 0);
        base.base.set_schema(Some(Schema::new(
            schema.iter().copied().map(column).collect(),
        )));
        base
    }

    fn eq(left: i64, right: i64) -> ScalarFunction {
        tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "eq",
            FieldType::new(FieldTypeCode::Tiny),
            vec![
                Expression::Column(column(left)),
                Expression::Column(column(right)),
            ],
        ).unwrap().into_scalar_function().unwrap()
    }

    fn source(plan_id: i32, table_id: i64, columns: &[(i64, i64)]) -> LogicalPlan {
        let mut source = DataSource::new(
            base(
                plan_id,
                DataSource::TYPE,
                &columns
                    .iter()
                    .map(|(_, unique_id)| *unique_id)
                    .collect::<Vec<_>>(),
            ),
            table_id,
            format!("t{table_id}"),
        );
        source.db_name = "test".to_owned().into();
        source.columns = columns
            .iter()
            .map(|(id, _)| tidb_model::GoShared::new({
                    let info = tidb_model::ColumnInfo {
                        id: *id,
                        name: tidb_ast::CiString::new(format!("c{id}")),
                        state: tidb_model::SchemaState::PUBLIC,
                        ..tidb_model::ColumnInfo::default()
                    };
                    info
                }))
            .collect();
        // Go `DataSource.TableInfo`, whose `Columns` index offsets address.
        source.table_info = Some(tidb_model::GoShared::new(tidb_model::TableInfo {
            id: table_id,
            columns: columns
                .iter()
                .enumerate()
                .map(|(offset, (id, _))| tidb_model::ColumnInfo {
                    id: *id,
                    name: tidb_ast::CiString::new(format!("c{id}")),
                    offset: offset as i64,
                    state: tidb_model::SchemaState::PUBLIC,
                    ..tidb_model::ColumnInfo::default()
                })
                .collect::<Vec<_>>()
                .into(),
            ..tidb_model::TableInfo::default()
        }));
        if let Some(mut schema) = source.base.base.schema().cloned() {
            for (column, (id, _)) in schema.columns.iter_mut().zip(columns) {
                column.id = *id;
            }
            source.base.base.set_schema(Some(schema));
        }
        LogicalPlan::DataSource(Box::new(source))
    }

    fn item(table_id: i64, id: i64) -> TableItemID {
        TableItemID {
            table_id,
            id,
            is_index: false,
            is_sync_load_failed: false,
        }
    }

    #[test]
    fn pushed_filters_are_full_and_projection_filters_follow_base_lineage() {
        let mut child = source(1, 7, &[(11, 1), (12, 2)]);
        let LogicalPlan::DataSource(source) = &mut child else {
            unreachable!()
        };
        source.pushed_down_conds = vec![Expression::ScalarFunction(eq(1, 1).into())].into();

        let mut projection = LogicalPlan::Projection(Box::new(LogicalProjection {
            base: base(2, LogicalProjection::TYPE, &[10]),
            exprs: vec![Expression::Column(column(2))],
            ..LogicalProjection::default()
        }));
        projection.set_children(vec![child]);
        let mut selection = LogicalPlan::Selection(Box::new(LogicalSelection::new(
            base(3, LogicalSelection::TYPE, &[10]),
            vec![Expression::ScalarFunction(eq(10, 10).into())],
        )));
        selection.set_children(vec![projection]);

        let (_, usage) = usage_of(selection, -1);
        assert_eq!(usage.predicate_columns.get(&item(7, 11)), Some(&true));
        assert_eq!(usage.predicate_columns.get(&item(7, 12)), Some(&false));
        assert_eq!(usage.visited_logical_table_ids, HashSet::from([7]));
        assert_eq!(usage.operator_count, 3);
    }

    #[test]
    fn join_conditions_request_metadata_from_both_tables() {
        let left = source(1, 7, &[(11, 1)]);
        let right = source(2, 8, &[(21, 2)]);
        let mut join = LogicalPlan::Join(Box::new(LogicalJoin {
            base: base(3, LogicalJoin::TYPE, &[1, 2]),
            equal_conditions: vec![eq(1, 2).into()],
            ..LogicalJoin::default()
        }));
        join.set_children(vec![left, right]);

        let (_, usage) = usage_of(join, -1);
        assert_eq!(usage.predicate_columns.get(&item(7, 11)), Some(&false));
        assert_eq!(usage.predicate_columns.get(&item(8, 21)), Some(&false));
        assert_eq!(usage.operator_count, 3);
    }

    #[test]
    fn join_column_groups_reach_each_data_source_when_index_pruning_is_disabled() {
        let left = source(1, 7, &[(11, 1), (12, 2)]);
        let right = source(2, 8, &[(21, 3), (22, 4)]);
        let mut join = LogicalPlan::Join(Box::new(LogicalJoin {
            base: base(3, LogicalJoin::TYPE, &[1, 2, 3, 4]),
            equal_conditions: vec![eq(1, 3).into(), eq(2, 4).into()],
            ..LogicalJoin::default()
        }));
        join.set_children(vec![left, right]);

        let allocator = PlanIdAllocator::new();
        let mut context = test_context(&allocator);
        context.builder = &TEST_BUILDER;
        context.opt_index_prune_threshold = -1;
        let (plan, changed) = CollectPredicateColumnsPoint
            .optimize(&context, join)
            .expect("statistics collection");
        assert!(!changed);
        let children = plan.children();
        let LogicalPlan::DataSource(left) = &children[0] else {
            panic!("left DataSource")
        };
        let LogicalPlan::DataSource(right) = &children[1] else {
            panic!("right DataSource")
        };
        let ids = |groups: &[Vec<Column>]| {
            groups
                .iter()
                .map(|group| {
                    group
                        .iter()
                        .map(|column| column.unique_id)
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(&left.asked_column_group), vec![vec![1, 2]]);
        assert_eq!(ids(&right.asked_column_group), vec![vec![3, 4]]);
    }

    #[test]
    fn system_schema_sources_do_not_collect_statistics_usage() {
        let mut plan = source(1, 7, &[(11, 1)]);
        let LogicalPlan::DataSource(source) = &mut plan else {
            unreachable!()
        };
        source.db_name = "mysql".to_owned().into();
        source.pushed_down_conds = vec![Expression::ScalarFunction(eq(1, 1).into())].into();

        let (_, usage) = usage_of(plan, -1);
        assert!(usage.predicate_columns.is_empty());
        assert!(usage.visited_logical_table_ids.is_empty());
        assert!(usage.table_partition_ids.is_empty());
    }

    #[test]
    fn system_schema_sources_do_not_record_asked_column_groups() {
        let mut system = source(1, 7, &[(11, 1), (12, 2)]);
        let LogicalPlan::DataSource(system_source) = &mut system else {
            unreachable!()
        };
        system_source.db_name = "mysql".to_owned().into();
        let ordinary = source(2, 8, &[(21, 3), (22, 4)]);
        let mut join = LogicalPlan::Join(Box::new(LogicalJoin {
            base: base(3, LogicalJoin::TYPE, &[1, 2, 3, 4]),
            equal_conditions: vec![eq(1, 3).into(), eq(2, 4).into()],
            ..LogicalJoin::default()
        }));
        join.set_children(vec![system, ordinary]);

        let (plan, _) = usage_of(join, -1);
        let children = plan.children();
        let LogicalPlan::DataSource(system) = &children[0] else {
            panic!("system DataSource")
        };
        let LogicalPlan::DataSource(ordinary) = &children[1] else {
            panic!("ordinary DataSource")
        };
        assert!(system.asked_column_group.is_empty());
        assert_eq!(ordinary.asked_column_group.len(), 1);
    }

    #[test]
    fn data_source_lineage_uses_schema_column_ids_after_reordering() {
        let mut plan = source(1, 7, &[(11, 1), (12, 2)]);
        let LogicalPlan::DataSource(source) = &mut plan else {
            unreachable!()
        };
        let mut schema = source.base.base.schema().expect("schema").clone();
        schema.columns.swap(0, 1);
        source.base.base.set_schema(Some(schema));
        source.pushed_down_conds = vec![Expression::ScalarFunction(eq(2, 2).into())].into();

        let (_, usage) = usage_of(plan, -1);
        assert_eq!(usage.predicate_columns.get(&item(7, 12)), Some(&true));
        assert!(!usage.predicate_columns.contains_key(&item(7, 11)));
    }

    #[test]
    fn logical_rule_requests_the_collected_usage_at_its_go_position() {
        struct Requester {
            calls: Cell<usize>,
            operators: Cell<u64>,
        }

        impl StatisticsLoadRequester for Requester {
            fn request(&self, usage: &ColumnStatsUsage) -> Result<(), PlanError> {
                self.calls.set(self.calls.get() + 1);
                self.operators.set(usage.operator_count);
                Ok(())
            }

            fn wait(&self) -> Result<(), PlanError> {
                Ok(())
            }
        }

        let allocator = PlanIdAllocator::new();
        let requester = Requester {
            calls: Cell::new(0),
            operators: Cell::new(0),
        };
        let mut context = test_context(&allocator);
        context.builder = &TEST_BUILDER;
        context.statistics_load = Some(&requester);
        let plan = source(1, 7, &[(11, 1)]);

        let (returned, changed) = CollectPredicateColumnsPoint
            .optimize(&context, plan)
            .expect("statistics request");
        assert!(!changed);
        assert!(matches!(returned, LogicalPlan::DataSource(_)));
        assert_eq!(requester.calls.get(), 1);
        assert_eq!(requester.operators.get(), 1);
    }

    #[test]
    fn logical_rule_prunes_before_requesting_index_statistics() {
        struct Requester {
            kept: RefCell<HashMap<i64, HashSet<i64>>>,
        }

        impl StatisticsLoadRequester for Requester {
            fn request(&self, usage: &ColumnStatsUsage) -> Result<(), PlanError> {
                *self.kept.borrow_mut() = usage.kept_index_ids.clone();
                Ok(())
            }

            fn wait(&self) -> Result<(), PlanError> {
                Ok(())
            }
        }

        let allocator = PlanIdAllocator::new();
        let requester = Requester {
            kept: RefCell::new(HashMap::new()),
        };
        let mut context = test_context(&allocator);
        context.builder = &TEST_BUILDER;
        context.statistics_load = Some(&requester);
        context.opt_index_prune_threshold = 0;
        let mut plan = source(1, 7, &[(11, 1), (12, 2)]);
        let LogicalPlan::DataSource(source) = &mut plan else {
            unreachable!()
        };
        source.physical_table_id = 7;
        let mut first = column(1);
        first.id = 11;
        let mut second = column(2);
        second.id = 12;
        source
            .base
            .base
            .set_schema(Some(Schema::new(vec![first.clone(), second.clone()])));
        source.table_columns = std::sync::Arc::new(vec![first.clone(), second]);
        source.set_table_indices(vec![
            tidb_model::GoShared::new(tidb_model::IndexInfo {
                id: 101,
                columns: vec![tidb_model::IndexColumn {
                    offset: 0,
                    ..tidb_model::IndexColumn::default()
                }].into(),
                ..tidb_model::IndexInfo::default()
            }),
            tidb_model::GoShared::new(tidb_model::IndexInfo {
                id: 102,
                columns: vec![tidb_model::IndexColumn {
                    offset: 1,
                    ..tidb_model::IndexColumn::default()
                }].into(),
                ..tidb_model::IndexInfo::default()
            }),
        ]);
        source.all_possible_access_paths = vec![
            AccessPath::fill_content_for_table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into(),
            tidb_planner_util::path::AccessPath::index_path(source.table_indices()[0].clone()).into(),
            tidb_planner_util::path::AccessPath::index_path(source.table_indices()[1].clone()).into(),
        ];
        source.pushed_down_conds = vec![tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "eq",
            FieldType::new(FieldTypeCode::Tiny),
            vec![Expression::Column(first.clone()), Expression::Column(first)],
        ).unwrap()].into();

        let (returned, changed) = CollectPredicateColumnsPoint
            .optimize(&context, plan)
            .expect("statistics request");
        assert!(!changed);
        let LogicalPlan::DataSource(returned) = returned else {
            unreachable!()
        };
        assert_eq!(returned.interesting_columns.len(), 1);
        assert_eq!(returned.interesting_columns[0].unique_id, 1);
        assert_eq!(returned.all_possible_access_paths.len(), 2);
        assert_eq!(requester.kept.borrow().get(&7), Some(&HashSet::from([101])));
    }

    #[test]
    fn sync_wait_rule_uses_the_later_go_rule_position() {
        struct Requester {
            requests: Cell<usize>,
            waits: Cell<usize>,
            initializations: Cell<usize>,
        }

        impl StatisticsLoadRequester for Requester {
            fn request(&self, _usage: &ColumnStatsUsage) -> Result<(), PlanError> {
                self.requests.set(self.requests.get() + 1);
                Ok(())
            }

            fn wait(&self) -> Result<(), PlanError> {
                self.waits.set(self.waits.get() + 1);
                Ok(())
            }

            fn initialize(
                &self,
                plan: LogicalPlan,
            ) -> Result<LogicalPlan, (LogicalPlan, PlanError)> {
                assert_eq!(self.waits.get(), 1);
                self.initializations.set(self.initializations.get() + 1);
                Ok(plan)
            }
        }

        let allocator = PlanIdAllocator::new();
        let requester = Requester {
            requests: Cell::new(0),
            waits: Cell::new(0),
            initializations: Cell::new(0),
        };
        let mut context = test_context(&allocator);
        context.statistics_load = Some(&requester);
        let plan = source(1, 7, &[(11, 1)]);

        let (plan, _) = CollectPredicateColumnsPoint
            .optimize(&context, plan)
            .expect("start statistics load");
        assert_eq!(requester.requests.get(), 1);
        assert_eq!(requester.waits.get(), 0);
        assert_eq!(requester.initializations.get(), 0);
        SyncWaitStatsLoadPoint
            .optimize(&context, plan)
            .expect("wait for statistics load");
        assert_eq!(requester.waits.get(), 1);
        assert_eq!(requester.initializations.get(), 1);
    }

    #[test]
    fn sync_wait_preserves_statistics_initialization_errors_and_plan() {
        struct Requester {
            fail_wait: bool,
            initializations: Cell<usize>,
        }
        impl StatisticsLoadRequester for Requester {
            fn request(&self, _: &ColumnStatsUsage) -> Result<(), PlanError> {
                Ok(())
            }
            fn wait(&self) -> Result<(), PlanError> {
                if self.fail_wait {
                    Err(PlanError::from(
                        tidb_plannererrors::ERR_INTERNAL
                            .gen_with_stack_by_args(&["wait failed".into()]),
                    ))
                } else {
                    Ok(())
                }
            }
            fn initialize(
                &self,
                plan: LogicalPlan,
            ) -> Result<LogicalPlan, (LogicalPlan, PlanError)> {
                self.initializations.set(self.initializations.get() + 1);
                Err((
                    plan,
                    PlanError::from(
                        tidb_plannererrors::ERR_INTERNAL
                            .gen_with_stack_by_args(&["estimation failed".into()]),
                    ),
                ))
            }
        }
        for fail_wait in [true, false] {
            let allocator = PlanIdAllocator::new();
            let requester = Requester {
                fail_wait,
                initializations: Cell::new(0),
            };
            let mut context = test_context(&allocator);
            context.statistics_load = Some(&requester);
            let plan = source(1, 7, &[(11, 1)]);
            let (returned, error) = SyncWaitStatsLoadPoint
                .optimize(&context, plan)
                .expect_err("failed statistics must prevent further optimization");
            let LogicalPlan::DataSource(returned) = returned else {
                panic!("failed plan must be preserved");
            };
            assert_eq!(returned.table_id(), 7);
            assert_eq!(
                error,
                PlanError::from(
                    tidb_plannererrors::ERR_INTERNAL.gen_with_stack_by_args(&[
                        (if fail_wait {
                            "wait failed"
                        } else {
                            "estimation failed"
                        })
                        .into()
                    ])
                )
            );
            assert_eq!(requester.initializations.get(), usize::from(!fail_wait));
        }
    }

    #[test]
    fn a_matching_index_ndv_becomes_the_source_group_ndv() {
        let mut plan = source(1, 7, &[(11, 1), (12, 2)]);
        let LogicalPlan::DataSource(source) = &mut plan else {
            unreachable!()
        };
        source.asked_column_group = vec![vec![column(1), column(2)]];
        // Go `getGroupNDVs` matches an index whose WHOLE column list equals
        // an asked group, in any order; a narrower index publishes nothing.
        let index = |id, ndv, columns: usize| tidb_stats::index::Index {
            histogram: tidb_stats::Histogram {
                id,
                ndv,
                ..tidb_stats::Histogram::default()
            },
            info: Some(tidb_model::GoShared::new(tidb_model::IndexInfo {
                id,
                columns: vec![tidb_model::IndexColumn::default(); columns].into(),
                ..tidb_model::IndexInfo::default()
            })),
            ..tidb_stats::index::Index::default()
        };
        let hist_coll = tidb_planner_property::stats_info::loaded_hist_coll_for_test(
            false,
            1_000,
            0,
            [],
            [(5, index(5, 800, 2), vec![2, 1]), (6, index(6, 900, 1), vec![1])],
        );
        source.table_stats =
            Some(StatsInfo::new(1_000.0, [(1, 500.0), (2, 400.0)]).with_hist_coll(hist_coll).into());
        // The plan profile is the table profile already scaled by a filter;
        // Go's single `StatsInfo.Scale` call is what scales the group NDVs.
        source
            .base
            .base
            .set_stats(Some(StatsInfo::new(100.0, [(1, 50.0), (2, 40.0)])));

        InterestingColumnPruner::refresh_group_ndvs(source, tidb_planner_cardinality::derive_stats::DEF_SCALE_NDV_SKEW_RATIO);

        let table_stats = source.table_stats.as_ref().expect("table statistics");
        assert_eq!(table_stats.group_ndvs().len(), 1);
        assert_eq!(table_stats.group_ndvs()[0].columns, vec![1, 2]);
        assert_eq!(table_stats.group_ndvs()[0].ndv, 800.0);
        let live = source.base.base.stats_info().expect("plan statistics");
        assert_eq!(live.group_ndvs().len(), 1);
        // `ScaleNDV` with the default skew ratio 1.0 is
        // `ndv * selected / original` = 800 * 100 / 1000.
        assert_eq!(live.group_ndvs()[0].ndv, 80.0);
    }
}
