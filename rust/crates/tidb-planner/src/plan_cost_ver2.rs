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

//! Go `pkg/planner/core/plan_cost_ver2.go`: cost model version 2, TiDB's
//! default. [`Ver2Coster`] holds what Go reads from the session, walks the
//! plan and keeps each operator's cost; the functions here price one operator.
//! `pkg/planner/util/costusage`, the arithmetic of costs and their traces, is
//! [`tidb_planner_costusage`].

use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_expression_aggregation::ByItems;
use tidb_kv::store_type::StoreType;
use tidb_planner_cardinality::row_size::{get_avg_row_size_data_in_disk_by_rows, RowSizeColumn};
use tidb_planner_core_base::LogicalJoinType;
use tidb_planner_core_operator_physicalop::{
    BatchPointGetPlan, ExchangeType, PhysicalApply, PhysicalHashAgg, PhysicalHashJoin, PhysicalIndexJoin,
    PhysicalIndexLookUpReader, PhysicalIndexMergeReader, PhysicalIndexReader, PhysicalIndexScan, PhysicalMergeJoin,
    PhysicalPlan, PhysicalProjection, PhysicalSelection, PhysicalSort, PhysicalStreamAgg, PhysicalTableReader,
    PhysicalTableScan, PhysicalTopN, PhysicalUnionAll, PointGetPlan,
};
use tidb_planner_costusage::{
    add_cost_without_trace, div_cost_ver2, mul_cost_ver2, new_cost_ver2, new_zero_cost_ver2, sum_cost_ver2, trace_cost,
    CostVer2, CostVer2Factor, PlanCostOption, ZERO_COST_VER2,
};
use tidb_planner_property::stats_info::{StatsInfo, TableColHists};
use tidb_planner_property::task_type::TaskType;
use tidb_vardef::tidb_vars as vars;

use crate::find_best_task::coster::Ver2Coster;

/// Minimum row count used to avoid underestimation (`MinNumRows`).
const MIN_NUM_ROWS: f64 = 1.0;
/// Minimum column length used by costing (`MinRowSize`).
const MIN_ROW_SIZE: f64 = 2.0;
/// Startup row penalty that steers small scans away from TiFlash.
const TIFLASH_STARTUP_ROW_PENALTY: f64 = 10000.0;
/// Row count added as a penalty to a high-risk full table scan.
pub const MAX_PENALTY_ROW_COUNT: f64 = 1000.0;
/// What an enforced MPP plan's cost is divided by.
const MPP_ENFORCED_DISCOUNT: f64 = 1_000_000_000.0;

/// Go `getAvgRowSize`: without a `HistColl` (an aggregate, a projection or a
/// join builds its statistics anew) only the static type widths count, without
/// the per-column overhead of `GetAvgRowSizeDataInDiskByRows`.
#[must_use]
pub fn get_avg_row_size<'a>(columns: impl Iterator<Item = &'a Column>, stats: Option<&StatsInfo>) -> f64 {
    let Some(hist_coll) = stats.and_then(StatsInfo::hist_coll) else {
        return columns.map(|column| RowSizeColumn::of(column, None).estimated_width.max(0.0)).sum();
    };
    let columns: smallvec::SmallVec<[_; 8]> = columns.map(|column| RowSizeColumn::of(column, Some(hist_coll))).collect();
    get_avg_row_size_data_in_disk_by_rows(&columns, hist_coll.pseudo, hist_coll.realtime_count).max(0.0)
}

/// [`get_avg_row_size`] of the plan's own columns.
pub(crate) fn schema_row_size(plan: &PhysicalPlan) -> f64 {
    get_avg_row_size(plan.schema().into_iter().flat_map(|schema| &schema.columns), plan.stats_info())
}

/// The `costVer2Factors` table. Values are `defaultVer2Factors`.
#[derive(Clone, Debug, PartialEq)]
pub struct Ver2Factors {
    /// Operations on a TiDB temporary table.
    pub tidb_temp: CostVer2Factor,
    /// TiKV ascending scan, per byte.
    pub tikv_scan: CostVer2Factor,
    /// TiKV descending scan, per byte.
    pub tikv_desc_scan: CostVer2Factor,
    /// TiFlash scan, per byte.
    pub tiflash_scan: CostVer2Factor,
    /// TiDB CPU, per column or expression.
    pub tidb_cpu: CostVer2Factor,
    /// TiKV CPU, per column or expression.
    pub tikv_cpu: CostVer2Factor,
    /// TiFlash CPU, per column or expression.
    pub tiflash_cpu: CostVer2Factor,
    /// TiDB-to-TiKV network, per byte.
    pub tidb_to_kv_net: CostVer2Factor,
    /// TiDB-to-TiFlash network, per byte.
    pub tidb_to_flash_net: CostVer2Factor,
    /// TiFlash MPP network, per byte.
    pub tiflash_mpp_net: CostVer2Factor,
    /// TiDB memory, per byte.
    pub tidb_mem: CostVer2Factor,
    /// TiKV memory, per byte.
    pub tikv_mem: CostVer2Factor,
    /// TiFlash memory, per byte.
    pub tiflash_mem: CostVer2Factor,
    /// TiDB disk, per byte.
    pub tidb_disk: CostVer2Factor,
    /// TiDB request, per network request.
    pub tidb_request: CostVer2Factor,
    /// ANN index warm-up cost, related to row count.
    pub ann_index_start: CostVer2Factor,
    /// ANN index scan cost, by row.
    pub ann_index_scan_row: CostVer2Factor,
    /// ANN index without top-k: the source uses `math.MaxUint64`.
    pub ann_index_no_topk: CostVer2Factor,
    /// Inverted index search cost, related to row count.
    pub inverted_index_search: CostVer2Factor,
    /// Inverted index scan penalty, related to row count.
    pub inverted_index_scan: CostVer2Factor,
    /// Late-materialization rest-column scan penalty.
    pub late_materialization_scan: CostVer2Factor,
}

impl Default for Ver2Factors {
    fn default() -> Self {
        Self {
            tidb_temp: CostVer2Factor::new("tidb_temp_table_factor", 0.00),
            tikv_scan: CostVer2Factor::new("tikv_scan_factor", 40.70),
            tikv_desc_scan: CostVer2Factor::new("tikv_desc_scan_factor", 61.05),
            tiflash_scan: CostVer2Factor::new("tiflash_scan_factor", 11.60),
            tidb_cpu: CostVer2Factor::new("tidb_cpu_factor", 49.90),
            tikv_cpu: CostVer2Factor::new("tikv_cpu_factor", 49.90),
            tiflash_cpu: CostVer2Factor::new("tiflash_cpu_factor", 2.40),
            tidb_to_kv_net: CostVer2Factor::new("tidb_kv_net_factor", 3.96),
            tidb_to_flash_net: CostVer2Factor::new("tidb_flash_net_factor", 2.20),
            tiflash_mpp_net: CostVer2Factor::new("tiflash_mpp_net_factor", 1.00),
            tidb_mem: CostVer2Factor::new("tidb_mem_factor", 0.20),
            tikv_mem: CostVer2Factor::new("tikv_mem_factor", 0.20),
            tiflash_mem: CostVer2Factor::new("tiflash_mem_factor", 0.05),
            tidb_disk: CostVer2Factor::new("tidb_disk_factor", 200.00),
            tidb_request: CostVer2Factor::new("tidb_request_factor", 6000000.00),
            ann_index_start: CostVer2Factor::new("ann_index_start_factor", 0.000144),
            ann_index_scan_row: CostVer2Factor::new("ann_index_scan_factor", 1.65),
            ann_index_no_topk: CostVer2Factor::new("ann_index_no_topk_factor", u64::MAX as f64),
            inverted_index_search: CostVer2Factor::new("inverted_index_search_factor", 139.2),
            inverted_index_scan: CostVer2Factor::new("inverted_index_scan_factor", 1.5),
            late_materialization_scan: CostVer2Factor::new("lm_scan_factor", 1.5),
        }
    }
}

impl Ver2Factors {
    /// Go `costVer2Factors.tolist`.
    pub(crate) fn tolist(&self) -> [&CostVer2Factor; 15] {
        [
            &self.tidb_temp,
            &self.tikv_scan,
            &self.tikv_desc_scan,
            &self.tiflash_scan,
            &self.tidb_cpu,
            &self.tikv_cpu,
            &self.tiflash_cpu,
            &self.tidb_to_kv_net,
            &self.tidb_to_flash_net,
            &self.tiflash_mpp_net,
            &self.tidb_mem,
            &self.tikv_mem,
            &self.tiflash_mem,
            &self.tidb_disk,
            &self.tidb_request,
        ]
    }

    fn get_task_cpu_factor_ver2(&self, task_type: TaskType) -> &CostVer2Factor {
        match task_type {
            TaskType::Root => &self.tidb_cpu,
            TaskType::Mpp => &self.tiflash_cpu,
            _ => &self.tikv_cpu,
        }
    }

    fn get_task_mem_factor_ver2(&self, task_type: TaskType) -> &CostVer2Factor {
        match task_type {
            TaskType::Root => &self.tidb_mem,
            TaskType::Mpp => &self.tiflash_mem,
            _ => &self.tikv_mem,
        }
    }

    fn get_task_scan_factor_ver2(&self, plan: &PhysicalPlan, store_type: StoreType, task_type: TaskType) -> &CostVer2Factor {
        if is_temporary_table(plan) {
            return &self.tidb_temp;
        }
        if store_type == StoreType::TiFlash || task_type == TaskType::Mpp {
            return &self.tiflash_scan;
        }
        match plan {
            PhysicalPlan::IndexScan(scan) if scan.desc => &self.tikv_desc_scan,
            PhysicalPlan::TableScan(scan) if scan.desc => &self.tikv_desc_scan,
            _ => &self.tikv_scan,
        }
    }

    fn get_task_net_factor_ver2(&self, plan: &PhysicalPlan) -> &CostVer2Factor {
        if is_temporary_table(plan) {
            return &self.tidb_temp;
        }
        match plan {
            PhysicalPlan::ExchangeReceiver(_) => &self.tiflash_mpp_net,
            // TiDB to TiFlash with mpp protocol
            PhysicalPlan::TableReader(reader) if matches!(reader.table_plan, Some(PhysicalPlan::ExchangeSender(_))) => {
                &self.tidb_to_flash_net
            }
            _ => &self.tidb_to_kv_net,
        }
    }

    fn get_task_request_factor_ver2(&self, plan: &PhysicalPlan) -> &CostVer2Factor {
        if is_temporary_table(plan) {
            return &self.tidb_temp;
        }
        &self.tidb_request
    }
}

/// The session state the ver2 cost functions read, with the Go defaults from
/// `pkg/sessionctx/vardef/tidb_vars.go`.
///
/// `ConcurrencyUnset` variables (`tidb_index_lookup_concurrency`,
/// `tidb_index_lookup_join_concurrency`, `tidb_projection_concurrency`,
/// `tidb_hashagg_final_concurrency`, union concurrency) resolve to
/// `tidb_executor_concurrency`, whose default is 5; that resolution is
/// already applied here.
#[derive(Clone, Debug, PartialEq)]
pub struct CostSessionOpts {
    /// Session settings consumed by TiDB's histogram cardinality estimators.
    pub estimator_options: tidb_planner_cardinality::row_count_estimator::EstimatorOptions,
    /// Correlation settings consumed by ordered scan row-count adjustment.
    pub correlation_options: tidb_planner_cardinality::cross_estimation::CorrelationOptions,
    /// `tidb_hash_join_concurrency`, resolved and stamped on each
    /// `PhysicalHashJoin` candidate when it is built.
    pub hash_join_concurrency: f64,
    /// Session inputs for shuffle planning alongside the cost settings.
    pub shuffle_options: crate::shuffle_optimize::ShuffleOptions,
    /// Go `SessionVars.RiskGroupNDVSkewRatio`, shared by logical, physical,
    /// and cost cardinality estimates.
    pub group_ndv_skew_ratio: f64,
    /// Go SessionVars.RiskScaleNDVSkewRatio for filtered/scaled profiles.
    pub scale_ndv_skew_ratio: f64,
    /// Go `SessionVars.EnableSkipScan` (`tidb_opt_enable_skip_scan`).
    pub enable_skip_scan: bool,
    /// `tidb_distsql_scan_concurrency`.
    pub distsql_scan_concurrency: f64,
    /// `tidb_index_lookup_concurrency`, resolved.
    pub index_lookup_concurrency: f64,
    /// `tidb_index_lookup_join_concurrency`, resolved.
    pub index_lookup_join_concurrency: f64,
    /// `tidb_projection_concurrency`, resolved.
    pub projection_concurrency: f64,
    /// `tidb_hashagg_final_concurrency`, resolved.
    pub hashagg_final_concurrency: f64,
    /// `tidb_hashagg_partial_concurrency`, resolved (Go
    /// `HashAggPartialConcurrency()`, read by version 1's `CPUCostDivisor`).
    pub hashagg_partial_concurrency: f64,
    /// `tidb_opt_join_reorder_threshold`, which version 1's
    /// `EstimateFullJoinRowCount` reads.
    pub join_reorder_threshold: i32,
    /// Union-all concurrency, resolved.
    pub union_concurrency: f64,
    /// `tidb_index_lookup_size`.
    pub index_lookup_size: f64,
    /// `tidb_index_join_batch_size`.
    pub index_join_batch_size: f64,
    /// `tidb_index_join_double_read_penalty_cost_rate`.
    pub index_join_double_read_penalty_cost_rate: f64,
    /// `tidb_enable_tmp_storage_on_oom`.
    pub enable_tmp_storage_on_oom: bool,
    /// The statement memory quota; `<= 0` disables sort spilling.
    pub mem_quota: i64,
    /// `tidb_enable_paging`.
    pub enable_paging: bool,
    /// Go `SessionVars.MinPagingSize` (`tidb_min_paging_size`).
    pub min_paging_size: u64,
    /// Go `SessionVars.MaxPagingSize` (`tidb_max_paging_size`).
    pub max_paging_size: u64,
    /// Go `SessionVars.UseHashJoinV2`: `tidb_hash_join_version` selects the
    /// optimized hash join and the build supports it. The planner then
    /// enumerates Go's second shape for semi and anti-semi joins, the build
    /// on the outer side (`getHashJoins` in `exhaust_physical_plans.go`).
    pub use_hash_join_v2: bool,
    /// Go `SessionVars.IsMPPAllowed()`.
    pub mpp_allowed: bool,
    /// Go `SessionVars.IsMPPEnforced()`: both allow and enforce are on.
    pub mpp_enforced: bool,
    /// Go `SessionVars.IsTiFlashCopBanned()`: `tidb_allow_tiflash_cop` off.
    pub tiflash_cop_banned: bool,
    /// Go `SessionVars.TiFlashFastScan` (`tiflash_fastscan`).
    pub tiflash_fast_scan: bool,
    /// Go `SessionVars.EnableLateMaterialization`
    /// (`tidb_opt_enable_late_materialization`).
    pub enable_late_materialization: bool,
    /// Go `SessionVars.AllowBatchCop` (`tidb_allow_batch_cop`).
    pub allow_batch_cop: i64,
    /// Go `config.GetGlobalConfig().DisaggregatedTiFlash`.
    pub disaggregated_tiflash: bool,
    /// Go `SessionVars`' MPP join switches.
    pub mpp_join: MppJoinSession,
    /// Go `SessionVars.EnableChunkRPC` (`tidb_enable_chunk_rpc`): readers
    /// size their network rows in chunk format.
    pub enable_chunk_rpc: bool,
}

/// Go `SessionVars`' inputs to `tryToGetMppHashJoin` and `preferMppBCJ`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct MppJoinSession {
    /// `BroadcastJoinThresholdSize` (`tidb_broadcast_join_threshold_size`).
    pub bcj_threshold_size: i64,
    /// `BroadcastJoinThresholdCount` (`tidb_broadcast_join_threshold_count`).
    pub bcj_threshold_count: i64,
    /// `PreferBCJByExchangeDataSize`.
    pub prefer_bcj_by_exchange_data_size: bool,
    /// `AllowCartesianBCJ` (`tidb_opt_broadcast_cartesian_join`).
    pub allow_cartesian_bcj: i64,
    /// `MPPOuterJoinFixedBuildSide`.
    pub outer_join_fixed_build_side: bool,
    /// `CopTiFlashConcurrencyFactor`, an MPP join's `Concurrency`.
    pub tiflash_concurrency_factor: f64,
}

impl Default for MppJoinSession {
    fn default() -> Self {
        Self {
            bcj_threshold_size: 100 * 1024 * 1024,
            bcj_threshold_count: 10 * 1024,
            prefer_bcj_by_exchange_data_size: false,
            allow_cartesian_bcj: 1,
            outer_join_fixed_build_side: false,
            tiflash_concurrency_factor: 24.0,
        }
    }
}

impl Default for CostSessionOpts {
    fn default() -> Self {
        Self {
            estimator_options: Default::default(),
            correlation_options: Default::default(),
            hash_join_concurrency: 5.0,
            shuffle_options: Default::default(),
            group_ndv_skew_ratio: tidb_vardef::defaults::DEF_OPT_RISK_GROUP_NDV_SKEW_RATIO,
            scale_ndv_skew_ratio: tidb_planner_cardinality::derive_stats::DEF_SCALE_NDV_SKEW_RATIO,
            enable_skip_scan: false,
            distsql_scan_concurrency: 15.0,
            index_lookup_concurrency: 5.0,
            index_lookup_join_concurrency: 5.0,
            projection_concurrency: 5.0,
            hashagg_final_concurrency: 5.0,
            hashagg_partial_concurrency: 5.0,
            join_reorder_threshold: 0,
            union_concurrency: 5.0,
            index_lookup_size: 20000.0,
            index_join_batch_size: 25000.0,
            index_join_double_read_penalty_cost_rate: 0.0,
            enable_tmp_storage_on_oom: true,
            mem_quota: 0,
            enable_paging: true,
            min_paging_size: tidb_paging::MIN_PAGING_SIZE,
            max_paging_size: tidb_paging::MIN_ALLOWED_MAX_PAGING_SIZE,
            use_hash_join_v2: true,
            mpp_allowed: true,
            mpp_enforced: false,
            // Go `DefTiDBAllowTiFlashCop` is false.
            tiflash_cop_banned: true,
            tiflash_fast_scan: false,
            enable_late_materialization: true,
            allow_batch_cop: 1,
            disaggregated_tiflash: false,
            mpp_join: MppJoinSession::default(),
            enable_chunk_rpc: true,
        }
    }
}

/// The per-operator `tidb_opt_*_cost_factor` multipliers, all defaulting to
/// `1.0`. Each field is applied at exactly the point its Go operator applies
/// it, after the operator's own cost is complete.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct CostFactorVars {
    /// `tidb_opt_index_scan_cost_factor`.
    pub index_scan: f64,
    /// `tidb_opt_table_row_id_scan_cost_factor`.
    pub table_row_id_scan: f64,
    /// `tidb_opt_table_range_scan_cost_factor`.
    pub table_range_scan: f64,
    /// `tidb_opt_table_full_scan_cost_factor`.
    pub table_full_scan: f64,
    /// `tidb_opt_table_tiflash_scan_cost_factor`.
    pub table_tiflash_scan: f64,
    /// `tidb_opt_index_reader_cost_factor`.
    pub index_reader: f64,
    /// `tidb_opt_table_reader_cost_factor`.
    pub table_reader: f64,
    /// `tidb_opt_index_lookup_cost_factor`.
    pub index_lookup: f64,
    /// `tidb_opt_index_merge_cost_factor`.
    pub index_merge: f64,
    /// `tidb_opt_limit_cost_factor`.
    pub limit: f64,
    /// `tidb_opt_sort_cost_factor`.
    pub sort: f64,
    /// `tidb_opt_topn_cost_factor`.
    pub topn: f64,
    /// `tidb_opt_stream_agg_cost_factor`.
    pub stream_agg: f64,
    /// `tidb_opt_hash_agg_cost_factor`.
    pub hash_agg: f64,
    /// `tidb_opt_merge_join_cost_factor`.
    pub merge_join: f64,
    /// `tidb_opt_hash_join_cost_factor`.
    pub hash_join: f64,
    /// `tidb_opt_index_join_cost_factor`.
    pub index_join: f64,
}

impl Default for CostFactorVars {
    fn default() -> Self {
        Self {
            index_scan: 1.0,
            table_row_id_scan: 1.0,
            table_range_scan: 1.0,
            table_full_scan: 1.0,
            table_tiflash_scan: 1.0,
            index_reader: 1.0,
            table_reader: 1.0,
            index_lookup: 1.0,
            index_merge: 1.0,
            limit: 1.0,
            sort: 1.0,
            topn: 1.0,
            stream_agg: 1.0,
            hash_agg: 1.0,
            merge_join: 1.0,
            hash_join: 1.0,
            index_join: 1.0,
        }
    }
}

/// Go `SessionVars.RecordRelevantOptVar` at the cost-factor multiply.
pub(crate) fn record_relevant_opt_var(var_name: &str) {
    tidb_variable::relevant_opt::record_relevant_opt_var(var_name);
}

/// A number of a formula, printed as Go's `%v` prints a float.
struct V(f64);

impl std::fmt::Display for V {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&tidb_datatype::format_float_g_shortest(self.0))
    }
}

/// What a scalar function counts among the expressions an operator evaluates;
/// a column or a constant counts the empirical 0.01.
fn num_functions(exprs: &[Expression]) -> f64 {
    exprs.iter().fold(0.0, |num, expr| if matches!(expr, Expression::ScalarFunction(_)) { num + 1.0 } else { num + 0.01 })
}

/// [`num_functions`] of `count` columns (Go `expression.Column2Exprs`).
fn num_columns(count: usize) -> f64 {
    (0..count).fold(0.0, |num, _| num + 0.01)
}

/// Go multiplies an operator's cost by its `tidb_opt_*_cost_factor`, 1 unless
/// the user changes it to influence the cost model, and records the variable
/// as one the plan depends on.
fn mul_cost_factor(cost: &CostVer2, factor: f64, var_name: &str) -> CostVer2 {
    record_relevant_opt_var(var_name);
    mul_cost_ver2(cost, factor)
}

type Trace<'a> = Option<&'a PlanCostOption>;

fn index_join_seeking_cost_ver2(option: Trace<'_>, build_rows: f64, num_ranges: f64, scan_factor: &CostVer2Factor) -> CostVer2 {
    if build_rows <= 1.0 || num_ranges <= 1.0 {
        // ignore seeking cost
        return ZERO_COST_VER2;
    }
    // Large IN lists like `a in (1, 2, 3...)` could generate a large number of
    // ranges and seeking operations, which an index join magnifies (#62499). A
    // seek is treated as a scan of 10 rows with 8 row-width.
    new_cost_ver2(option, scan_factor, build_rows * 10.0 * 8.0_f64.log2() * num_ranges * scan_factor.value(), || {
        format!("seeking({}*{}*10*log2(8)*{scan_factor})", V(build_rows), V(num_ranges))
    })
}

/// [`index_join_seeking_cost_ver2`]'s model without the build rows.
fn range_seek_cost_ver2(option: Trace<'_>, num_ranges: f64, scan_factor: &CostVer2Factor) -> CostVer2 {
    new_cost_ver2(option, scan_factor, num_ranges * 10.0 * 8.0_f64.log2() * scan_factor.value(), || {
        format!("rangeSeek({}*10*log2(8)*{scan_factor})", V(num_ranges))
    })
}

fn scan_cost_ver2(option: Trace<'_>, rows: f64, row_size: f64, scan_factor: &CostVer2Factor) -> CostVer2 {
    let row_size = if row_size < 1.0 { 1.0 } else { row_size };
    // rows * log(row-size) * scanFactor, log2 from experiments
    new_cost_ver2(option, scan_factor, rows * row_size.log2().max(0.0) * scan_factor.value(), || {
        format!("scan({}*logrowsize({})*{scan_factor})", V(rows), V(row_size))
    })
}

fn net_cost_ver2(option: Trace<'_>, rows: f64, row_size: f64, net_factor: &CostVer2Factor) -> CostVer2 {
    new_cost_ver2(option, net_factor, rows * row_size * net_factor.value(), || {
        format!("net({}*rowsize({})*{net_factor})", V(rows), V(row_size))
    })
}

/// `num_funcs` is the filters' [`num_functions`].
fn filter_cost_ver2(option: Trace<'_>, rows: f64, num_funcs: f64, cpu_factor: &CostVer2Factor) -> CostVer2 {
    new_cost_ver2(option, cpu_factor, rows * num_funcs * cpu_factor.value(), || {
        format!("cpu({}*filters({})*{cpu_factor})", V(rows), V(num_funcs))
    })
}

fn agg_cost_ver2(option: Trace<'_>, rows: f64, agg_funcs: usize, cpu_factor: &CostVer2Factor) -> CostVer2 {
    new_cost_ver2(option, cpu_factor, rows * agg_funcs as f64 * cpu_factor.value(), || {
        format!("agg({}*aggs({agg_funcs})*{cpu_factor})", V(rows))
    })
}

/// `num_funcs` is the group items' [`num_functions`].
fn group_cost_ver2(option: Trace<'_>, rows: f64, num_funcs: f64, cpu_factor: &CostVer2Factor) -> CostVer2 {
    new_cost_ver2(option, cpu_factor, rows * num_funcs * cpu_factor.value(), || {
        format!("group({}*cols({})*{cpu_factor})", V(rows), V(num_funcs))
    })
}

/// Unlike [`num_functions`], an item that is no function costs nothing here.
fn order_cost_ver2(option: Trace<'_>, rows: f64, n: f64, by_items: &[ByItems], cpu_factor: &CostVer2Factor) -> CostVer2 {
    let num_funcs = by_items.iter().filter(|item| matches!(item.expr, Expression::ScalarFunction(_))).count();
    let expr_cost = new_cost_ver2(option, cpu_factor, rows * num_funcs as f64 * cpu_factor.value(), || {
        format!("exprCPU({}*{num_funcs}*{cpu_factor})", V(rows))
    });
    let order_cost = new_cost_ver2(option, cpu_factor, (rows * n.log2()).max(0.0) * cpu_factor.value(), || {
        format!("orderCPU({}*log({})*{cpu_factor})", V(rows), V(n))
    });
    sum_cost_ver2(&[expr_cost, order_cost])
}

fn hash_build_cost_ver2(
    option: Trace<'_>,
    build_rows: f64,
    build_row_size: f64,
    n_keys: f64,
    cpu_factor: &CostVer2Factor,
    mem_factor: &CostVer2Factor,
) -> CostVer2 {
    let hash_key_cost = new_cost_ver2(option, cpu_factor, build_rows * n_keys * cpu_factor.value(), || {
        format!("hashkey({}*{}*{cpu_factor})", V(build_rows), V(n_keys))
    });
    let hash_mem_cost = new_cost_ver2(option, mem_factor, build_rows * build_row_size * mem_factor.value(), || {
        format!("hashmem({}*{}*{mem_factor})", V(build_rows), V(build_row_size))
    });
    let hash_build_cost = new_cost_ver2(option, cpu_factor, build_rows * cpu_factor.value(), || {
        format!("hashbuild({}*{cpu_factor})", V(build_rows))
    });
    sum_cost_ver2(&[hash_key_cost, hash_mem_cost, hash_build_cost])
}

fn hash_probe_cost_ver2(option: Trace<'_>, probe_rows: f64, n_keys: f64, cpu_factor: &CostVer2Factor) -> CostVer2 {
    let hash_key_cost = new_cost_ver2(option, cpu_factor, probe_rows * n_keys * cpu_factor.value(), || {
        format!("hashkey({}*{}*{cpu_factor})", V(probe_rows), V(n_keys))
    });
    let hash_probe_cost = new_cost_ver2(option, cpu_factor, probe_rows * cpu_factor.value(), || {
        format!("hashprobe({}*{cpu_factor})", V(probe_rows))
    });
    sum_cost_ver2(&[hash_key_cost, hash_probe_cost])
}

/// For simplicity and robust, only operators that need double-read like
/// IndexLookup and IndexJoin consider this cost.
fn double_read_cost_ver2(option: Trace<'_>, num_tasks: f64, request_factor: &CostVer2Factor) -> CostVer2 {
    new_cost_ver2(option, request_factor, num_tasks * request_factor.value(), || {
        format!("doubleRead(tasks({})*{request_factor})", V(num_tasks))
    })
}

/// The 10 rows * 3 functions an operator pays to start.
fn start_cost(option: Trace<'_>, cpu_factor: &CostVer2Factor) -> CostVer2 {
    new_cost_ver2(option, cpu_factor, 10.0 * 3.0 * cpu_factor.value(), || format!("cpu(10*3*{cpu_factor})"))
}

/// Go `isTemporaryTable(getTableInfo(p))`: whether the table a plan reads is
/// temporary. A plan with several inputs is judged by its first.
pub(crate) fn is_temporary_table(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::IndexReader(reader) => reader.index_plan.as_ref().is_some_and(is_temporary_table),
        PhysicalPlan::TableReader(reader) => reader.table_plan.as_ref().is_some_and(is_temporary_table),
        PhysicalPlan::IndexLookUpReader(reader) => reader.table_plan.as_ref().is_some_and(is_temporary_table),
        PhysicalPlan::IndexMergeReader(reader) => {
            reader.table_plan.as_ref().or_else(|| reader.partial_plans_raw.first()).is_some_and(is_temporary_table)
        }
        PhysicalPlan::TableScan(scan) => scan.is_temporary,
        PhysicalPlan::IndexScan(scan) => scan.is_temporary,
        _ => plan.children().first().is_some_and(is_temporary_table),
    }
}

/// Go `getNumberOfRanges`: the ranges of every scan under a plan. A large IN
/// list may make many, which slow the query down.
fn get_number_of_ranges(plan: &PhysicalPlan) -> usize {
    match plan {
        PhysicalPlan::TableReader(reader) => reader.table_plan.as_ref().map_or(0, get_number_of_ranges),
        PhysicalPlan::IndexReader(reader) => reader.index_plan.as_ref().map_or(0, get_number_of_ranges),
        PhysicalPlan::IndexLookUpReader(reader) => {
            reader.index_plan.iter().chain(&reader.table_plan).map(get_number_of_ranges).sum()
        }
        PhysicalPlan::TableScan(scan) => scan.ranges.len(),
        PhysicalPlan::IndexScan(scan) => scan.ranges.len(),
        _ => plan.children().iter().map(get_number_of_ranges).sum(),
    }
}

/// Go `childCanProvideOrderForStreamAgg`: whether a child keeps the order of a
/// base-table access path. Conservative: the path may still need a Sort, but
/// the possible properties already dropped the stream aggregates no index can
/// satisfy.
fn child_can_provide_order_for_stream_agg(mut child: &PhysicalPlan) -> bool {
    loop {
        match child {
            PhysicalPlan::Projection(_) | PhysicalPlan::Selection(_) | PhysicalPlan::UnionScan(_) => {
                let [next] = child.children() else {
                    return false;
                };
                child = next;
            }
            PhysicalPlan::IndexReader(_)
            | PhysicalPlan::IndexLookUpReader(_)
            | PhysicalPlan::IndexMergeReader(_)
            | PhysicalPlan::TableReader(_) => return true,
            _ => return false,
        }
    }
}

/// The pushed-down side of a reader, which every built reader has.
fn side(plan: &Option<PhysicalPlan>) -> &PhysicalPlan {
    plan.as_ref().expect("a reader reads a pushed-down plan")
}

/// The cost of each operator. A function named after Go's
/// `getPlanCostVer24<Operator>` prices `plan`, whose operator is `p`;
/// `is_child_of_inl` is Go's variadic `isChildOfINL`, true below the table
/// side of an index lookup or index merge.
impl Ver2Coster {
    /// Go `GetPlanCostVer2`'s dispatch, without its cache.
    pub(crate) fn get_plan_cost_ver2(&self, plan: &PhysicalPlan, task_type: TaskType, is_child_of_inl: Option<bool>) -> CostVer2 {
        match plan {
            PhysicalPlan::Selection(p) => self.get_plan_cost_ver2_4_physical_selection(plan, p, task_type, is_child_of_inl),
            PhysicalPlan::Projection(p) => self.get_plan_cost_ver2_4_physical_projection(plan, p, task_type, is_child_of_inl),
            PhysicalPlan::IndexScan(p) => self.get_plan_cost_ver2_4_physical_index_scan(plan, p, task_type),
            PhysicalPlan::TableScan(p) => self.get_plan_cost_ver2_4_physical_table_scan(plan, p, task_type, is_child_of_inl),
            PhysicalPlan::IndexReader(p) => self.get_plan_cost_ver2_4_physical_index_reader(plan, p),
            PhysicalPlan::TableReader(p) => self.get_plan_cost_ver2_4_physical_table_reader(plan, p),
            PhysicalPlan::IndexLookUpReader(p) => self.get_plan_cost_ver2_4_physical_index_look_up_reader(plan, p, task_type),
            PhysicalPlan::IndexMergeReader(p) => self.get_plan_cost_ver2_4_physical_index_merge_reader(plan, p, task_type),
            PhysicalPlan::Sort(p) => self.get_plan_cost_ver2_4_physical_sort(plan, p, task_type, is_child_of_inl),
            PhysicalPlan::TopN(p) => self.get_plan_cost_ver2_4_physical_top_n(plan, p, task_type, is_child_of_inl),
            PhysicalPlan::StreamAgg(p) => self.get_plan_cost_ver2_4_physical_stream_agg(plan, p, task_type, is_child_of_inl),
            PhysicalPlan::HashAgg(p) => self.get_plan_cost_ver2_4_physical_hash_agg(plan, p, task_type, is_child_of_inl),
            PhysicalPlan::MergeJoin(p) => self.get_plan_cost_ver2_4_physical_merge_join(plan, p, task_type),
            PhysicalPlan::HashJoin(p) => self.get_plan_cost_ver2_4_physical_hash_join(plan, p, task_type),
            PhysicalPlan::IndexJoin(p) => self.get_index_join_cost_ver2_4_physical_index_join(plan, p, task_type, false),
            PhysicalPlan::IndexHashJoin(p) => {
                self.get_index_join_cost_ver2_4_physical_index_join(plan, &p.physical_index_join, task_type, true)
            }
            PhysicalPlan::Apply(p) => self.get_plan_cost_ver2_4_physical_apply(plan, p, task_type),
            PhysicalPlan::UnionAll(p) => self.get_plan_cost_ver2_4_physical_union_all(plan, p, task_type),
            PhysicalPlan::PointGet(p) => self.get_plan_cost_ver2_4_point_get_plan(plan, p),
            PhysicalPlan::BatchPointGet(p) => self.get_plan_cost_ver2_4_batch_point_get_plan(plan, p),
            PhysicalPlan::ExchangeReceiver(_) => self.get_plan_cost_ver2_physical_exchange_receiver(plan, task_type),
            PhysicalPlan::CTE(_) => self.get_plan_cost_ver2_4_physical_cte(plan, task_type),
            // `BasePhysicalPlan.GetPlanCostVer2`: the children, which do not
            // learn of `isChildOfINL`.
            _ if plan.children().is_empty() => new_zero_cost_ver2(trace_cost(self.cost_option())),
            _ => sum_cost_ver2(&self.child_costs(plan, task_type)),
        }
    }

    fn child_costs(&self, plan: &PhysicalPlan, task_type: TaskType) -> smallvec::SmallVec<[CostVer2; 2]> {
        plan.children().iter().map(|child| self.get_plan_cost(child, task_type, None)).collect()
    }

    /// plan-cost = child-cost + filter-cost
    fn get_plan_cost_ver2_4_physical_selection(
        &self,
        plan: &PhysicalPlan,
        p: &PhysicalSelection,
        task_type: TaskType,
        is_child_of_inl: Option<bool>,
    ) -> CostVer2 {
        let child = &plan.children()[0];
        let input_rows = self.get_cardinality(child);
        let cpu_factor = self.factors.get_task_cpu_factor_ver2(task_type);

        let filter_cost = filter_cost_ver2(self.cost_option(), input_rows, num_functions(&p.conditions), cpu_factor);
        let child_cost = self.get_plan_cost(child, task_type, is_child_of_inl);
        sum_cost_ver2(&[filter_cost, child_cost])
    }

    /// plan-cost = child-cost + proj-cost / concurrency
    /// proj-cost = input-rows * len(expressions) * cpu-factor
    fn get_plan_cost_ver2_4_physical_projection(
        &self,
        plan: &PhysicalPlan,
        p: &PhysicalProjection,
        task_type: TaskType,
        is_child_of_inl: Option<bool>,
    ) -> CostVer2 {
        let child = &plan.children()[0];
        let input_rows = self.get_cardinality(child);
        let cpu_factor = self.factors.get_task_cpu_factor_ver2(task_type);
        let mut concurrency = self.session.projection_concurrency;
        if concurrency == 0.0 {
            concurrency = 1.0; // un-parallel execution
        }

        let proj_cost = filter_cost_ver2(self.cost_option(), input_rows, num_functions(&p.exprs), cpu_factor);
        let child_cost = self.get_plan_cost(child, task_type, is_child_of_inl);
        sum_cost_ver2(&[child_cost, div_cost_ver2(&proj_cost, concurrency)])
    }

    /// plan-cost = rows * log2(row-size) * scan-factor
    /// log2(row-size) is from experiments.
    fn get_plan_cost_ver2_4_physical_index_scan(&self, plan: &PhysicalPlan, p: &PhysicalIndexScan, task_type: TaskType) -> CostVer2 {
        let option = self.cost_option();
        let rows = self.get_cardinality(plan);
        let row_size = schema_row_size(plan); // consider all index columns
        let scan_factor = self.factors.get_task_scan_factor_ver2(plan, StoreType::TiKv, task_type);

        let mut cost = scan_cost_ver2(option, rows, row_size, scan_factor);
        // Each range is a separate seek in TiKV; charge it so that many-range
        // scans (typically from IN-lists) are not costed as if they were one
        // contiguous scan. An IndexJoin inner scan (RangeInfo set) is skipped:
        // `index_join_seeking_cost_ver2` already charges its seeks per build
        // row.
        if p.ranges.len() > 1 && p.range_info.is_empty() {
            cost = sum_cost_ver2(&[cost, range_seek_cost_ver2(option, p.ranges.len() as f64, scan_factor)]);
        }
        let cost = mul_cost_factor(&cost, self.session_factors.index_scan, vars::TIDB_OPT_INDEX_SCAN_COST_FACTOR);
        // A small tie-breaker from the last 2 digits of the index ID tells
        // indexes apart that would otherwise cost the same. The trace leaves
        // it out.
        if p.index.is_none() {
            return cost;
        }
        add_cost_without_trace(cost, (p.index_id % 100) as f64 / 1_000_000.0)
    }

    /// plan-cost = rows * log2(row-size) * scan-factor
    /// log2(row-size) is from experiments.
    fn get_plan_cost_ver2_4_physical_table_scan(
        &self,
        plan: &PhysicalPlan,
        p: &PhysicalTableScan,
        task_type: TaskType,
        is_child_of_inl: Option<bool>,
    ) -> CostVer2 {
        let option = self.cost_option();
        let is_row_id_scan = is_child_of_inl == Some(true);
        let columns = if p.store_type == StoreType::TiKv {
            p.tbl_cols.as_slice() // Assume all columns for TiKV
        } else {
            plan.schema().map_or(&[][..], |schema| schema.columns.as_slice())
        };
        // _tidb_commit_ts is not a real extra column stored in the disk, so it
        // brings no extra cost.
        let columns = columns.iter().filter(|column| column.id != crate::plan_builder::EXTRA_COMMIT_TS_ID);
        let mut rows = self.get_cardinality(plan);
        let mut row_size = get_avg_row_size(columns, plan.stats_info());
        if !is_row_id_scan {
            // a reasonable minimum value avoids underestimation
            rows = rows.max(MIN_NUM_ROWS);
            row_size = row_size.max(MIN_ROW_SIZE);
        }
        let scan_factor = self.factors.get_task_scan_factor_ver2(plan, p.store_type, task_type);
        if p.store_type == StoreType::TiFlash {
            return self.tiflash_table_scan_cost(plan, p, rows, row_size, scan_factor);
        }

        let unsigned_int_handle = p.table.as_ref().is_some_and(|table| {
            let table = table.read();
            table.pk_is_handle && table.get_pk_col_info().is_some_and(|column| column.read().field_type.is_unsigned())
        });
        let has_full_range_scan = tidb_ranger::types::has_full_range(&p.ranges, unsigned_int_handle);
        let mut cost = scan_cost_ver2(option, rows, row_size, scan_factor);
        // Charge per-range TiKV seeks as for index scans. RowID scans under
        // IndexLookUp and IndexJoin inner scans (RangeInfo set) are skipped;
        // their seeks are costed by the parent.
        if p.store_type == StoreType::TiKv && p.ranges.len() > 1 && p.range_info.is_empty() && !is_row_id_scan {
            cost = sum_cost_ver2(&[cost, range_seek_cost_ver2(option, p.ranges.len() as f64, scan_factor)]);
        }
        if !is_row_id_scan && has_full_range_scan {
            let new_row_count = self.get_table_scan_penalty(p, rows);
            if new_row_count > 0.0 {
                cost = sum_cost_ver2(&[cost, scan_cost_ver2(option, new_row_count, row_size, scan_factor)]);
            }
        }
        let factors = &self.session_factors;
        if is_row_id_scan {
            mul_cost_factor(&cost, factors.table_row_id_scan, vars::TIDB_OPT_TABLE_ROW_ID_SCAN_COST_FACTOR)
        } else if !has_full_range_scan {
            // a predicate exists on the PK
            mul_cost_factor(&cost, factors.table_range_scan, vars::TIDB_OPT_TABLE_RANGE_SCAN_COST_FACTOR)
        } else {
            mul_cost_factor(&cost, factors.table_full_scan, vars::TIDB_OPT_TABLE_FULL_SCAN_COST_FACTOR)
        }
    }

    /// The second half of Go `getPlanCostVer24PhysicalTableScan`, for TiFlash.
    fn tiflash_table_scan_cost(
        &self,
        plan: &PhysicalPlan,
        p: &PhysicalTableScan,
        rows: f64,
        row_size: f64,
        scan_factor: &CostVer2Factor,
    ) -> CostVer2 {
        let option = self.cost_option();
        let mut cost = if p.late_materialization_filter_condition.is_empty() {
            sum_cost_ver2(&[
                scan_cost_ver2(option, rows, row_size, scan_factor),
                // Apply TiFlash startup cost to prefer TiKV for small table scans
                scan_cost_ver2(option, TIFLASH_STARTUP_ROW_PENALTY, row_size, scan_factor),
            ])
        } else {
            // The filter columns are scanned for all rows of the table or the
            // given range first. The rows of the rest columns after filtering
            // may be discrete, so they get a penalty.
            let cols = tidb_expr::simple_expr::extract_columns_from_expressions(&p.late_materialization_filter_condition, None);
            let lm_row_size = get_avg_row_size(cols.iter(), plan.stats_info());
            let total_row_count = rows / p.late_materialization_selectivity + TIFLASH_STARTUP_ROW_PENALTY;
            let lm_factor = self.factors.late_materialization_scan.value();
            let rest_row_size = row_size - lm_row_size;
            sum_cost_ver2(&[
                new_cost_ver2(option, scan_factor, total_row_count * lm_row_size.log2().max(0.0) * scan_factor.value(), || {
                    format!("lm_col_scan({}*logrowsize({})*{scan_factor})", V(total_row_count), V(lm_row_size))
                }),
                new_cost_ver2(option, scan_factor, rows * rest_row_size.log2().max(0.0) * scan_factor.value() * lm_factor, || {
                    format!("lm_rest_col_scan({}*logrowsize({})*{scan_factor}*lm_scan_factor({}))", V(rows), V(rest_row_size), V(lm_factor))
                }),
            ])
        };

        // Add penalty for search index. Go's `QueryInfo == nil` arm
        // (`ann-index-no-topk`) is unreachable: `buildVectorIndexExtra` always
        // sets the query, which is not optional here.
        for idx in &p.used_columnar_indexes {
            let index_info = idx.index_info.read();
            if index_info.vector_info.is_some() {
                let top_k = match &idx.query_info.index {
                    Some(tidb_proto::tipb::columnar_index_info::Index::AnnQueryInfo(ann)) => ann.top_k(),
                    _ => 0,
                };
                let (start, scan_row) = (&self.factors.ann_index_start, &self.factors.ann_index_scan_row);
                cost = sum_cost_ver2(&[
                    cost,
                    new_cost_ver2(option, start, rows * start.value(), || format!("ann-index-start({}*{start})", V(rows))),
                ]);
                cost = sum_cost_ver2(&[
                    cost,
                    new_cost_ver2(option, scan_row, f64::from(top_k) * scan_row.value(), || {
                        format!("ann-index-topk({top_k}*{scan_row})")
                    }),
                ]);
            } else if index_info.inverted_info.is_some() {
                // penalty = rows * inverted-index-scan-factor + inverted-index-search-factor * rows
                let search = &self.factors.inverted_index_search;
                cost = sum_cost_ver2(&[
                    mul_cost_ver2(&cost, self.factors.inverted_index_scan.value()),
                    new_cost_ver2(option, search, rows * search.value(), || format!("inverted-index-search({}*{search})", V(rows))),
                ]);
            }
        }
        mul_cost_factor(&cost, self.session_factors.table_tiflash_scan, vars::TIDB_OPT_TABLE_TIFLASH_SCAN_COST_FACTOR)
    }

    /// plan-cost = (child-cost + net-cost) / concurrency
    /// net-cost = rows * row-size * net-factor
    fn get_plan_cost_ver2_4_physical_index_reader(&self, plan: &PhysicalPlan, p: &PhysicalIndexReader) -> CostVer2 {
        let index_plan = side(&p.index_plan);
        let rows = self.get_cardinality(index_plan);
        let net_factor = self.factors.get_task_net_factor_ver2(plan);

        let net_cost = net_cost_ver2(self.cost_option(), rows, schema_row_size(plan), net_factor);
        let child_cost = self.get_plan_cost(index_plan, TaskType::CopSingleRead, None);
        let cost = div_cost_ver2(&sum_cost_ver2(&[child_cost, net_cost]), self.session.distsql_scan_concurrency);
        mul_cost_factor(&cost, self.session_factors.index_reader, vars::TIDB_OPT_INDEX_READER_COST_FACTOR)
    }

    /// plan-cost = (child-cost + net-cost) / concurrency
    /// net-cost = rows * row-size * net-factor
    fn get_plan_cost_ver2_4_physical_table_reader(&self, plan: &PhysicalPlan, p: &PhysicalTableReader) -> CostVer2 {
        let table_plan = side(&p.table_plan);
        let rows = self.get_cardinality(table_plan);
        let row_size = schema_row_size(plan).max(MIN_ROW_SIZE);
        let net_factor = self.factors.get_task_net_factor_ver2(plan);
        let is_tiflash = p.store_type == StoreType::TiFlash;
        let child_type = if is_tiflash { TaskType::Mpp } else { TaskType::CopSingleRead }; // mpp protocol

        let net_cost = net_cost_ver2(self.cost_option(), rows, row_size, net_factor);
        let child_cost = self.get_plan_cost(table_plan, child_type, None);
        let mut cost = div_cost_ver2(&sum_cost_ver2(&[child_cost, net_cost]), self.session.distsql_scan_concurrency);
        // consider tidb_enforce_mpp
        if is_tiflash && self.session.mpp_enforced && !self.recalculates() {
            // show the real cost in explain-statements
            cost = div_cost_ver2(&cost, MPP_ENFORCED_DISCOUNT);
        }
        mul_cost_factor(&cost, self.session_factors.table_reader, vars::TIDB_OPT_TABLE_READER_COST_FACTOR)
    }

    /// plan-cost = index-side-cost + (table-side-cost + double-read-cost) / double-read-concurrency
    /// index-side-cost = (index-child-cost + index-net-cost) / dist-concurrency # same with IndexReader
    /// table-side-cost = (table-child-cost + table-net-cost) / dist-concurrency # same with TableReader
    /// double-read-cost = double-read-request-cost + double-read-cpu-cost
    /// double-read-request-cost = double-read-tasks * request-factor
    /// double-read-cpu-cost = index-rows * cpu-factor
    /// double-read-tasks = index-rows / batch-size * task-per-batch # task-per-batch is a magic number now
    fn get_plan_cost_ver2_4_physical_index_look_up_reader(
        &self,
        plan: &PhysicalPlan,
        p: &PhysicalIndexLookUpReader,
        task_type: TaskType,
    ) -> CostVer2 {
        let option = self.cost_option();
        let (index_plan, table_plan) = (side(&p.index_plan), side(&p.table_plan));
        let mut index_rows = self.get_cardinality(index_plan);
        let mut table_rows = self.get_cardinality(table_plan);
        if let Some(limit) = &p.pushed_limit {
            index_rows = index_rows.min(limit.count as f64); // rows returned from the index side
            table_rows = table_rows.min(limit.count as f64); // rows to scan on the table side
        }

        let index_row_size = index_plan.cop_avg_row_size(true, self.session.enable_chunk_rpc);
        let table_row_size = table_plan.cop_avg_row_size(false, self.session.enable_chunk_rpc);
        let cpu_factor = self.factors.get_task_cpu_factor_ver2(task_type);
        let net_factor = self.factors.get_task_net_factor_ver2(plan);
        let request_factor = self.factors.get_task_request_factor_ver2(plan);
        let dist_concurrency = self.session.distsql_scan_concurrency;

        // index-side
        let index_net_cost = net_cost_ver2(option, index_rows, index_row_size, net_factor);
        let index_child_cost = self.get_plan_cost(index_plan, TaskType::CopMultiRead, None);
        let index_side_cost = div_cost_ver2(&sum_cost_ver2(&[index_net_cost, index_child_cost]), dist_concurrency);

        // table-side
        let table_net_cost = net_cost_ver2(option, table_rows, table_row_size, net_factor);
        let table_child_cost = self.get_plan_cost(table_plan, TaskType::CopMultiRead, Some(true));
        let table_side_cost = div_cost_ver2(&sum_cost_ver2(&[table_net_cost, table_child_cost]), dist_concurrency);

        let double_read_cpu_cost = new_cost_ver2(option, cpu_factor, index_rows * cpu_factor.value(), || {
            format!("double-read-cpu({}*{cpu_factor})", V(index_rows))
        });
        let task_per_batch = 32.0;
        let double_read_tasks = index_rows / self.session.index_lookup_size * task_per_batch;
        let double_read_request_cost = double_read_cost_ver2(option, double_read_tasks, request_factor);
        let double_read_cost = sum_cost_ver2(&[double_read_cpu_cost, double_read_request_cost]);

        let mut cost = sum_cost_ver2(&[
            index_side_cost,
            div_cost_ver2(&sum_cost_ver2(&[table_side_cost, double_read_cost]), self.session.index_lookup_concurrency),
        ]);
        if self.session.enable_paging && p.expected_cnt > 0 && p.expected_cnt <= tidb_paging::THRESHOLD {
            // if the expectCnt is below the paging threshold, using paging API
            cost = mul_cost_ver2(&cost, 0.6);
        }
        if p.pushed_limit.as_ref().is_some_and(|limit| table_rows <= limit.count as f64) {
            cost = mul_cost_factor(&cost, self.session_factors.limit, vars::TIDB_OPT_LIMIT_COST_FACTOR);
        }
        mul_cost_factor(&cost, self.session_factors.index_lookup, vars::TIDB_OPT_INDEX_LOOKUP_COST_FACTOR)
    }

    /// plan-cost = table-side-cost + sum(index-side-cost)
    /// index-side-cost = (index-child-cost + index-net-cost) / dist-concurrency # same with IndexReader
    /// table-side-cost = (table-child-cost + table-net-cost) / dist-concurrency # same with TableReader
    fn get_plan_cost_ver2_4_physical_index_merge_reader(
        &self,
        plan: &PhysicalPlan,
        p: &PhysicalIndexMergeReader,
        task_type: TaskType,
    ) -> CostVer2 {
        let net_factor = self.factors.get_task_net_factor_ver2(plan);
        let side_cost = |path: &PhysicalPlan, is_child_of_inl: Option<bool>| {
            let net_cost = net_cost_ver2(self.cost_option(), self.get_cardinality(path), schema_row_size(path), net_factor);
            let child_cost = self.get_plan_cost(path, task_type, is_child_of_inl);
            div_cost_ver2(&sum_cost_ver2(&[net_cost, child_cost]), self.session.distsql_scan_concurrency)
        };
        let table_side_cost = p.table_plan.as_ref().map_or(ZERO_COST_VER2, |path| side_cost(path, Some(true)));
        let index_side_cost: smallvec::SmallVec<[_; 4]> =
            p.partial_plans_raw.iter().map(|path| side_cost(path, None)).collect();

        let mut cost = sum_cost_ver2(&[table_side_cost, sum_cost_ver2(&index_side_cost)]);
        // give a bias to pushDown limit, since it will get the same cost with
        // NON_PUSH_DOWN_LIMIT case via expect count. push down limit case may
        // reduce cop request consumption if any in some cases.
        if p.pushed_limit.is_some() {
            cost = mul_cost_ver2(&cost, 0.99);
            cost = mul_cost_factor(&cost, self.session_factors.limit, vars::TIDB_OPT_LIMIT_COST_FACTOR);
        }
        mul_cost_factor(&cost, self.session_factors.index_merge, vars::TIDB_OPT_INDEX_MERGE_COST_FACTOR)
    }

    /// plan-cost = child-cost + sort-cpu-cost + sort-mem-cost + sort-disk-cost
    /// sort-cpu-cost = rows * log2(rows) * len(sort-items) * cpu-factor
    /// if no spill:
    /// 1. sort-mem-cost = rows * row-size * mem-factor
    /// 2. sort-disk-cost = 0
    ///
    /// else if spill:
    /// 1. sort-mem-cost = mem-quota * mem-factor
    /// 2. sort-disk-cost = rows * row-size * disk-factor
    fn get_plan_cost_ver2_4_physical_sort(
        &self,
        plan: &PhysicalPlan,
        p: &PhysicalSort,
        task_type: TaskType,
        is_child_of_inl: Option<bool>,
    ) -> CostVer2 {
        let option = self.cost_option();
        let child = &plan.children()[0];
        let rows = self.get_cardinality(child).max(MIN_NUM_ROWS);
        let row_size = schema_row_size(plan).max(MIN_ROW_SIZE);
        let cpu_factor = self.factors.get_task_cpu_factor_ver2(task_type);
        let mem_factor = self.factors.get_task_mem_factor_ver2(task_type);
        let disk_factor = &self.factors.tidb_disk;
        let mem_quota = self.session.mem_quota;
        let spill = task_type == TaskType::Root // only TiDB can spill
            && self.session.enable_tmp_storage_on_oom // spill is enabled
            && mem_quota > 0 // mem-quota is set
            && row_size * rows > mem_quota as f64; // exceed the mem-quota

        let sort_cpu_cost = order_cost_ver2(option, rows, rows, &p.by_items, cpu_factor);
        let (sort_mem_cost, sort_disk_cost) = if spill {
            (
                new_cost_ver2(option, mem_factor, mem_quota as f64 * mem_factor.value(), || {
                    format!("sortMem({mem_quota}*{mem_factor})")
                }),
                new_cost_ver2(option, disk_factor, rows * row_size * disk_factor.value(), || {
                    format!("sortDisk({}*{}*{disk_factor})", V(rows), V(row_size))
                }),
            )
        } else {
            (
                new_cost_ver2(option, mem_factor, rows * row_size * mem_factor.value(), || {
                    format!("sortMem({}*{}*{mem_factor})", V(rows), V(row_size))
                }),
                ZERO_COST_VER2,
            )
        };
        let child_cost = self.get_plan_cost(child, task_type, is_child_of_inl);
        let cost = sum_cost_ver2(&[child_cost, sort_cpu_cost, sort_mem_cost, sort_disk_cost]);
        mul_cost_factor(&cost, self.session_factors.sort, vars::TIDB_OPT_SORT_COST_FACTOR)
    }

    /// plan-cost = child-cost + topn-cpu-cost + topn-mem-cost
    /// topn-cpu-cost = rows * log2(N) * len(sort-items) * cpu-factor
    /// topn-mem-cost = N * row-size * mem-factor
    fn get_plan_cost_ver2_4_physical_top_n(
        &self,
        plan: &PhysicalPlan,
        p: &PhysicalTopN,
        task_type: TaskType,
        is_child_of_inl: Option<bool>,
    ) -> CostVer2 {
        let option = self.cost_option();
        let child = &plan.children()[0];
        let rows = self.get_cardinality(child).max(MIN_NUM_ROWS);
        let mut n = MIN_NUM_ROWS.max(p.count.wrapping_add(p.offset) as f64);
        let min_top_n_threshold = 100.0; // set a minimum of 100 to avoid too low n
        if n > min_top_n_threshold {
            // `rows` may be under-estimated. We need to adjust 'n' to ensure we keep a reasonable value.
            n = if rows < p.offset as f64 { rows + p.offset as f64 } else { n.min(rows).max(min_top_n_threshold) };
        }
        let row_size = schema_row_size(plan).max(MIN_ROW_SIZE);
        let cpu_factor = self.factors.get_task_cpu_factor_ver2(task_type);
        let mem_factor = self.factors.get_task_mem_factor_ver2(task_type);

        let top_n_cpu_cost = order_cost_ver2(option, rows, n, &p.by_items, cpu_factor);
        let top_n_mem_cost = new_cost_ver2(option, mem_factor, n * row_size * mem_factor.value(), || {
            format!("topMem({}*{}*{mem_factor})", V(n), V(row_size))
        });
        let child_cost = self.get_plan_cost(child, task_type, is_child_of_inl);
        let cost = sum_cost_ver2(&[child_cost, top_n_cpu_cost, top_n_mem_cost]);
        mul_cost_factor(&cost, self.session_factors.topn, vars::TIDB_OPT_TOP_N_COST_FACTOR)
    }

    /// plan-cost = child-cost + agg-cost + group-cost
    fn get_plan_cost_ver2_4_physical_stream_agg(
        &self,
        plan: &PhysicalPlan,
        p: &PhysicalStreamAgg,
        task_type: TaskType,
        is_child_of_inl: Option<bool>,
    ) -> CostVer2 {
        let option = self.cost_option();
        let child = &plan.children()[0];
        let rows = self.get_cardinality(child);
        let cpu_factor = self.factors.get_task_cpu_factor_ver2(task_type);

        let agg_cost = agg_cost_ver2(option, rows, p.agg_funcs.len(), cpu_factor);
        let group_cost = group_cost_ver2(option, rows, num_functions(&p.group_by_items), cpu_factor);
        let child_cost = self.get_plan_cost(child, task_type, is_child_of_inl);
        let cost = sum_cost_ver2(&[child_cost, agg_cost, group_cost]);
        mul_cost_factor(&cost, self.session_factors.stream_agg, vars::TIDB_OPT_STREAM_AGG_COST_FACTOR)
    }

    /// For TiDB root tasks:
    ///
    /// plan-cost = child-cost + hash-mem-cost + (agg-cost + group-cost + hash-build-cpu-cost + hash-probe-cost) / concurrency
    ///
    /// The partial workers share the CPU work, but each keeps a hash table of
    /// its own, so the memory is not divided. It is charged only when the
    /// child can provide the order on the GROUP BY keys: otherwise the stream
    /// aggregate would need a Sort whose own cost already disfavors it.
    ///
    /// For TiFlash MPP and TiKV cop tasks:
    ///
    /// plan-cost = child-cost + (agg-cost + group-cost + hash-build-cost + hash-probe-cost) / concurrency
    fn get_plan_cost_ver2_4_physical_hash_agg(
        &self,
        plan: &PhysicalPlan,
        p: &PhysicalHashAgg,
        task_type: TaskType,
        is_child_of_inl: Option<bool>,
    ) -> CostVer2 {
        let option = self.cost_option();
        let child = &plan.children()[0];
        let input_rows = self.get_cardinality(child).max(MIN_NUM_ROWS);
        let output_rows = self.get_cardinality(plan).max(MIN_NUM_ROWS);
        let output_row_size = schema_row_size(plan).max(MIN_ROW_SIZE);
        let cpu_factor = self.factors.get_task_cpu_factor_ver2(task_type);
        let mem_factor = self.factors.get_task_mem_factor_ver2(task_type);
        let concurrency = self.session.hashagg_final_concurrency;
        let n_keys = p.group_by_items.len() as f64;

        let agg_cost = agg_cost_ver2(option, input_rows, p.agg_funcs.len(), cpu_factor);
        let group_cost = group_cost_ver2(option, input_rows, num_functions(&p.group_by_items), cpu_factor);
        let hash_probe_cost = hash_probe_cost_ver2(option, input_rows, n_keys, cpu_factor);
        let child_cost = self.get_plan_cost(child, task_type, is_child_of_inl);

        let (hash_mem_cost, hash_build_cost) = if task_type == TaskType::Root {
            let hash_mem_cost = if child_can_provide_order_for_stream_agg(child) {
                new_cost_ver2(option, mem_factor, concurrency * output_rows * output_row_size * mem_factor.value(), || {
                    format!("hashmem({}*{}*{}*{mem_factor})", V(concurrency), V(output_rows), V(output_row_size))
                })
            } else {
                ZERO_COST_VER2
            };
            // just the CPU portion of the hash build (key computation + build)
            let hash_build_cpu = output_rows * n_keys * cpu_factor.value() + output_rows * cpu_factor.value();
            let hash_build_cpu_cost = new_cost_ver2(option, cpu_factor, hash_build_cpu, || {
                format!("hashkey({}*{}*{cpu_factor})+hashbuild({}*{cpu_factor})", V(output_rows), V(n_keys), V(output_rows))
            });
            (hash_mem_cost, hash_build_cpu_cost)
        } else {
            (ZERO_COST_VER2, hash_build_cost_ver2(option, output_rows, output_row_size, n_keys, cpu_factor, mem_factor))
        };
        let cost = sum_cost_ver2(&[
            start_cost(option, cpu_factor),
            child_cost,
            hash_mem_cost,
            div_cost_ver2(&sum_cost_ver2(&[agg_cost, group_cost, hash_build_cost, hash_probe_cost]), concurrency),
        ]);
        mul_cost_factor(&cost, self.session_factors.hash_agg, vars::TIDB_OPT_HASH_AGG_COST_FACTOR)
    }

    /// plan-cost = left-child-cost + right-child-cost + filter-cost + group-cost
    fn get_plan_cost_ver2_4_physical_merge_join(&self, plan: &PhysicalPlan, p: &PhysicalMergeJoin, task_type: TaskType) -> CostVer2 {
        let option = self.cost_option();
        let (left, right) = (&plan.children()[0], &plan.children()[1]);
        let left_rows = self.get_cardinality(left).max(MIN_NUM_ROWS);
        let right_rows = self.get_cardinality(right).max(MIN_NUM_ROWS);
        let cpu_factor = self.factors.get_task_cpu_factor_ver2(task_type);

        let filter_cost = sum_cost_ver2(&[
            filter_cost_ver2(option, left_rows, num_functions(&p.left_conditions), cpu_factor),
            filter_cost_ver2(option, right_rows, num_functions(&p.right_conditions), cpu_factor),
            // OtherConditions are applied to both sides
            filter_cost_ver2(option, left_rows + right_rows, num_functions(&p.other_conditions), cpu_factor),
        ]);
        let group_cost = sum_cost_ver2(&[
            group_cost_ver2(option, left_rows, num_columns(p.left_join_keys.len()), cpu_factor),
            group_cost_ver2(option, right_rows, num_columns(p.right_join_keys.len()), cpu_factor),
        ]);
        let left_child_cost = self.get_plan_cost(left, task_type, None);
        let right_child_cost = self.get_plan_cost(right, task_type, None);
        let cost = sum_cost_ver2(&[left_child_cost, right_child_cost, filter_cost, group_cost]);
        mul_cost_factor(&cost, self.session_factors.merge_join, vars::TIDB_OPT_MERGE_JOIN_COST_FACTOR)
    }

    /// plan-cost = build-child-cost + probe-child-cost +
    /// build-hash-cost + build-filter-cost +
    /// (probe-filter-cost + probe-hash-cost + scan-build-unmatched-cost) / concurrency
    fn get_plan_cost_ver2_4_physical_hash_join(&self, plan: &PhysicalPlan, p: &PhysicalHashJoin, task_type: TaskType) -> CostVer2 {
        let option = self.cost_option();
        let (mut build, mut probe) = (&plan.children()[0], &plan.children()[1]);
        let (mut build_filters, mut probe_filters) = (&p.left_conditions, &p.right_conditions);
        let (build_keys, probe_keys) = (&p.left_join_keys, &p.right_join_keys);
        if (p.inner_child_idx == 1) != p.use_outer_to_build {
            (build, probe) = (probe, build);
            (build_filters, probe_filters) = (probe_filters, build_filters);
        }
        let build_rows = self.get_cardinality(build).max(MIN_NUM_ROWS);
        let probe_rows = self.get_cardinality(probe);
        let build_row_size = schema_row_size(build).max(MIN_ROW_SIZE);
        let mpp_concurrency = 3.0;
        let cpu_factor = self.factors.get_task_cpu_factor_ver2(task_type);
        let mem_factor = self.factors.get_task_mem_factor_ver2(task_type);

        let build_filter_cost = filter_cost_ver2(option, build_rows, num_functions(build_filters), cpu_factor);
        let build_hash_cost =
            hash_build_cost_ver2(option, build_rows, build_row_size, build_keys.len() as f64, cpu_factor, mem_factor);
        let probe_filter_cost = filter_cost_ver2(option, probe_rows, num_functions(probe_filters), cpu_factor);
        let probe_hash_cost = hash_probe_cost_ver2(option, probe_rows, probe_keys.len() as f64, cpu_factor);
        let scan_build_side_cost = if p.join_type == LogicalJoinType::FullOuter {
            // Probe tail still needs to scan build-side rows to emit unmatched rows.
            new_cost_ver2(option, cpu_factor, build_rows * cpu_factor.value(), || {
                format!("scanBuildUnmatched({}*{cpu_factor})", V(build_rows))
            })
        } else {
            ZERO_COST_VER2
        };
        let build_child_cost = self.get_plan_cost(build, task_type, None);
        let probe_child_cost = self.get_plan_cost(probe, task_type, None);

        let cost = if task_type == TaskType::Mpp {
            // BCast or Shuffle Join, use mppConcurrency
            let work = [build_hash_cost, build_filter_cost, probe_hash_cost, probe_filter_cost, scan_build_side_cost];
            sum_cost_ver2(&[build_child_cost, probe_child_cost, div_cost_ver2(&sum_cost_ver2(&work), mpp_concurrency)])
        } else {
            // TiDB HashJoin
            let probe_work = [probe_filter_cost, probe_hash_cost, scan_build_side_cost];
            sum_cost_ver2(&[
                start_cost(option, cpu_factor),
                build_child_cost,
                probe_child_cost,
                build_hash_cost,
                build_filter_cost,
                div_cost_ver2(&sum_cost_ver2(&probe_work), p.concurrency as f64),
            ])
        };
        mul_cost_factor(&cost, self.session_factors.hash_join, vars::TIDB_OPT_HASH_JOIN_COST_FACTOR)
    }

    /// plan-cost = build-child-cost + build-filter-cost + build-task-cost + seeking-cost +
    /// (double-read-cost + probe-cost + probe-filter-cost + hash-table-cost) / probe-concurrency
    fn get_index_join_cost_ver2_4_physical_index_join(
        &self,
        plan: &PhysicalPlan,
        p: &PhysicalIndexJoin,
        task_type: TaskType,
        is_index_hash_join: bool,
    ) -> CostVer2 {
        let option = self.cost_option();
        let (build, probe) = (&plan.children()[1 - p.inner_child_idx], &plan.children()[p.inner_child_idx]);
        let build_rows = self.get_cardinality(build);
        let probe_rows_one = self.get_cardinality(probe);
        let probe_rows_tot = probe_rows_one * build_rows;
        let cpu_factor = self.factors.get_task_cpu_factor_ver2(task_type);
        let mem_factor = self.factors.get_task_mem_factor_ver2(task_type);
        let request_factor = self.factors.get_task_request_factor_ver2(plan);
        let scan_factor = self.factors.get_task_scan_factor_ver2(plan, StoreType::TiKv, task_type);

        // Go takes the left conditions as the build side's whichever side
        // that is.
        let build_filter_cost = filter_cost_ver2(option, build_rows, num_functions(&p.left_conditions), cpu_factor);
        let build_child_cost = self.get_plan_cost(build, task_type, None);
        let build_task_cost = new_cost_ver2(option, cpu_factor, build_rows * 10.0 * cpu_factor.value(), || {
            format!("cpu({}*10*{cpu_factor})", V(build_rows))
        });
        let probe_filter_cost = filter_cost_ver2(option, probe_rows_tot, num_functions(&p.right_conditions), cpu_factor);
        let probe_child_cost = self.get_plan_cost(probe, task_type, None);

        let (hash_rows, hash_side) = if is_index_hash_join { (build_rows, build) } else { (probe_rows_tot, probe) };
        // Go counts `LeftJoinKeys` / `RightJoinKeys`, which an index join never
        // fills: its keys are `OuterJoinKeys` and `InnerJoinKeys`.
        let hash_table_cost =
            hash_build_cost_ver2(option, hash_rows, schema_row_size(hash_side), 0.0, cpu_factor, mem_factor);

        // IndexJoin executes a batch of rows at a time, so the actual cost of
        // this part should be `innerCostPerBatch * numberOfBatches` instead of
        // `innerCostPerRow * numberOfOuterRow`. An empirical value handles it.
        let batch_ratio = 6.0;
        let mut probe_cost = div_cost_ver2(&mul_cost_ver2(&probe_child_cost, build_rows), batch_ratio);
        // A batch reads ALL matching inner rows, so unlike Apply a semi join
        // cannot stop at a key's first match: scale by the inner rows per key.
        if probe_rows_one > 1.0 && p.join_type.is_semi_join() {
            probe_cost = mul_cost_ver2(&probe_cost, probe_rows_one);
        }

        // Double Read Cost
        let penalty_rate = self.session.index_join_double_read_penalty_cost_rate;
        let double_read_cost = if penalty_rate > 0.0 {
            let task_per_batch = 1024.0;
            let double_read_tasks = build_rows / self.session.index_join_batch_size * task_per_batch;
            mul_cost_ver2(&double_read_cost_ver2(option, double_read_tasks, request_factor), penalty_rate)
        } else {
            ZERO_COST_VER2
        };

        // the seeking cost of the probe side might be magnified by index join, see #62499.
        let seeking_cost = index_join_seeking_cost_ver2(option, build_rows, get_number_of_ranges(probe) as f64, scan_factor);

        let probe_work = [double_read_cost, probe_cost, probe_filter_cost, hash_table_cost];
        let cost = sum_cost_ver2(&[
            start_cost(option, cpu_factor),
            build_child_cost,
            build_filter_cost,
            build_task_cost,
            seeking_cost,
            div_cost_ver2(&sum_cost_ver2(&probe_work), self.session.index_lookup_join_concurrency),
        ]);
        mul_cost_factor(&cost, self.session_factors.index_join, vars::TIDB_OPT_INDEX_JOIN_COST_FACTOR)
    }

    /// plan-cost = build-child-cost + build-filter-cost + probe-cost + probe-filter-cost
    /// probe-cost = probe-child-cost * build-rows
    fn get_plan_cost_ver2_4_physical_apply(&self, plan: &PhysicalPlan, p: &PhysicalApply, task_type: TaskType) -> CostVer2 {
        let option = self.cost_option();
        let (build, probe) = (&plan.children()[0], &plan.children()[1]);
        let build_rows = self.get_cardinality(build);
        let probe_rows_tot = build_rows * self.get_cardinality(probe);
        let cpu_factor = self.factors.get_task_cpu_factor_ver2(task_type);

        let build_filter_cost = filter_cost_ver2(option, build_rows, num_functions(&p.hash_join.left_conditions), cpu_factor);
        let build_child_cost = self.get_plan_cost(build, task_type, None);
        let probe_filter_cost = filter_cost_ver2(option, probe_rows_tot, num_functions(&p.hash_join.right_conditions), cpu_factor);
        let probe_child_cost = self.get_plan_cost(probe, task_type, None);
        let probe_cost = mul_cost_ver2(&probe_child_cost, build_rows);
        sum_cost_ver2(&[build_child_cost, build_filter_cost, probe_cost, probe_filter_cost])
    }

    /// plan-cost = sum(child-cost) / concurrency
    fn get_plan_cost_ver2_4_physical_union_all(&self, plan: &PhysicalPlan, p: &PhysicalUnionAll, task_type: TaskType) -> CostVer2 {
        let cost = div_cost_ver2(&sum_cost_ver2(&self.child_costs(plan, task_type)), self.session.union_concurrency);
        if p.mpp && self.session.mpp_enforced && !self.recalculates() {
            // Keep enforced MPP UnionAll comparable through cost instead of
            // bypassing the normal plan comparison path.
            return div_cost_ver2(&cost, MPP_ENFORCED_DISCOUNT);
        }
        cost
    }

    fn get_plan_cost_ver2_4_point_get_plan(&self, plan: &PhysicalPlan, p: &PointGetPlan) -> CostVer2 {
        if p.access_cols.is_none() {
            return ZERO_COST_VER2; // from fast plan code path
        }
        net_cost_ver2(self.cost_option(), 1.0, schema_row_size(plan), self.factors.get_task_net_factor_ver2(plan))
    }

    /// plan-cost = child-cost + net-cost
    fn get_plan_cost_ver2_physical_exchange_receiver(&self, plan: &PhysicalPlan, task_type: TaskType) -> CostVer2 {
        let child = &plan.children()[0];
        let rows = self.get_cardinality(plan);
        let net_factor = self.factors.get_task_net_factor_ver2(plan);
        let is_bcast = matches!(child, PhysicalPlan::ExchangeSender(sender) if sender.exchange_type == ExchangeType::Broadcast);
        let num_node = 3.0;

        let mut net_cost = net_cost_ver2(self.cost_option(), rows, schema_row_size(plan), net_factor);
        if is_bcast {
            net_cost = mul_cost_ver2(&net_cost, num_node);
        }
        let child_cost = self.get_plan_cost(child, task_type, None);
        sum_cost_ver2(&[child_cost, net_cost])
    }

    fn get_plan_cost_ver2_4_batch_point_get_plan(&self, plan: &PhysicalPlan, p: &BatchPointGetPlan) -> CostVer2 {
        if p.access_cols.is_none() {
            return ZERO_COST_VER2; // from fast plan code path
        }
        let rows = self.get_cardinality(plan);
        net_cost_ver2(self.cost_option(), rows, schema_row_size(plan), self.factors.get_task_net_factor_ver2(plan))
    }

    fn get_plan_cost_ver2_4_physical_cte(&self, plan: &PhysicalPlan, task_type: TaskType) -> CostVer2 {
        let input_rows = self.get_cardinality(plan);
        let cpu_factor = self.factors.get_task_cpu_factor_ver2(task_type);
        let columns = plan.schema().map_or(0, |schema| schema.columns.len());
        filter_cost_ver2(self.cost_option(), input_rows, num_columns(columns), cpu_factor)
    }

    /// Go `getTableScanPenalty`: the rows added to a full scan that carries a
    /// high risk of underestimation, but not to the inner scan of an index
    /// join (RangeInfo set).
    fn get_table_scan_penalty(&self, p: &PhysicalTableScan, rows: f64) -> f64 {
        if !p.range_info.is_empty() {
            return 0.0;
        }
        // Go `SessionVars.GetAllowPreferRangeScan` records the variable.
        record_relevant_opt_var(vars::TIDB_OPT_PREFER_RANGE_SCAN);
        let hists = p.tbl_col_hists.as_deref().map(TableColHists::get);
        let original_rows = hists.map_or(0, |hists| hists.analyze_row_count() as i64);
        let modify_count = hists.map_or(0, |hists| hists.modify_count);

        // pseudo or zero stats
        let has_unreliable_stats = hists.is_none_or(|hists| hists.pseudo) || original_rows < 1;
        // auto-analyze had not yet updated the table row count
        let has_high_modify_count = modify_count > original_rows;
        let has_low_estimate = rows > 1.0 && modify_count < original_rows && rows as i64 <= modify_count;
        // same as in skylinePruning
        let prefer_range_scan_condition =
            self.allow_prefer_range_scan && (has_unreliable_stats || has_high_modify_count || has_low_estimate);
        // A USE/FORCE index is assumed to force a range scan, so the penalty
        // goes to any full table scan of the query.
        if !(self.index_force || prefer_range_scan_condition) {
            return 0.0;
        }
        let min_rows = MAX_PENALTY_ROW_COUNT.max(rows);
        // a partition level scan is not penalized by the table's ModifyCount
        let has_partition_scan = p.plan_part_info.as_ref().is_some_and(|info| !info.pruning_conds.is_empty());
        if has_partition_scan {
            return min_rows;
        }
        min_rows.max(modify_count as f64)
    }
}
