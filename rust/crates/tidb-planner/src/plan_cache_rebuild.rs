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

//! Execute-time rebuilding for cached physical plans.
//!
//! This is the Rust counterpart of Go
//! `pkg/planner/core/plan_cache_rebuild.go`.  A cache entry retains one
//! [`PhysicalPlan`] tree. A hit resolves every `ParamMarker`/deferred constant
//! on that retained tree and recursively rebuilds scan ranges in both ordinary
//! child lists and the pushed-down plans owned by reader operators. The cache
//! owner serializes this mutation, matching Go's in-place rebuild of a
//! session-local cached plan.
//!
//! Range construction deliberately uses a zero memory limit.  Go does the
//! same: the original plan already proved that the complete access range can
//! be built, and an execute-time range fallback could widen the storage read
//! while the cached plan no longer carries the residual filter needed to make
//! that widening safe.

use std::fmt;
use tidb_planner_core_operator_physicalop::range_rebuild::{
    PointConstantsRebuild, PointKeyConstant, PointKeyKind, PointRangeRebuild,
};
use tidb_sessionctx::StmtContext;

use crate::point_get_plan::{closed_point_ranges, BatchKeys};

use tidb_datatype::Datum;
use tidb_expr::expression::Expression;

use tidb_planner_core_operator_physicalop::{PhysicalPlan, PhysicalTableScan};
use tidb_ranger::types::{Ranges, has_full_range};

/// Session inputs read by Go's `isPlanCacheable` /
/// `isPhysicalPlanCacheable` after physical optimization.
#[derive(Clone, Copy, Debug)]
pub struct PlanCacheabilityContext {
    /// Number of prepared-statement parameters in the statement.
    pub parameter_count: usize,
    /// Fix 45798: whether plans accessing multi-valued indexes may be cached.
    pub enable_generated_columns: bool,
    /// `@@tidb_plan_cache_max_plan_size`; zero disables the size limit.
    pub max_plan_size: u64,
}

/// The physical tree footprint used by cache admission and session accounting:
/// Go's `PhysicalPlan.MemoryUsage()`, which already includes the push-down
/// plans a reader owns and the select plan under a DML root.
pub fn cached_plan_memory_usage(plan: &PhysicalPlan) -> u64 {
    u64::try_from(plan.memory_usage()).unwrap_or(u64::MAX)
}

fn physical_plan_cacheable(
    plan: &PhysicalPlan,
    context: PlanCacheabilityContext,
    under_index_merge: bool,
) -> Result<(), String> {
    if !plan.base().base.get_noncacheable_reason().is_empty() {
        return Err(plan.base().base.get_noncacheable_reason().to_owned());
    }

    let mut index_merge = under_index_merge;
    // Go walks `Children()` and the readers' own sub-plans; a CTE's seed and
    // recursive plans are `PhysicalCTE` fields, not children, so a
    // `select ? c1` seed does not make the statement a TableDual plan.
    let hidden: Vec<&PhysicalPlan> = match plan {
        PhysicalPlan::TableDual(_) if context.parameter_count > 0 => {
            return Err("get a TableDual plan".to_owned());
        }
        PhysicalPlan::Shuffle(_) | PhysicalPlan::ShuffleReceiver(_) => {
            return Err("get a Shuffle plan".to_owned());
        }
        PhysicalPlan::MemTable(_) => {
            return Err("PhysicalMemTable plan is un-cacheable".to_owned());
        }
        PhysicalPlan::TableReader(reader)
            if reader.store_type == tidb_kv::store_type::StoreType::TiFlash =>
        {
            return Err("TiFlash plan is un-cacheable".to_owned());
        }
        PhysicalPlan::Apply(_) => {
            return Err("PhysicalApply plan is un-cacheable".to_owned());
        }
        PhysicalPlan::IndexMergeReader(reader) => {
            if reader.access_mv_index && !context.enable_generated_columns {
                return Err(
                    "the plan with IndexMerge accessing Multi-Valued Index is un-cacheable"
                        .to_owned(),
                );
            }
            index_merge = true;
            reader.partial_plans_raw.iter().collect()
        }
        PhysicalPlan::IndexScan(scan) if under_index_merge && scan.is_full_scan() => {
            return Err("IndexMerge plan with full-scan is un-cacheable".to_owned());
        }
        PhysicalPlan::TableScan(scan) if under_index_merge && scan.is_full_scan() => {
            return Err("IndexMerge plan with full-scan is un-cacheable".to_owned());
        }
        PhysicalPlan::TableReader(reader) => reader.table_plan.as_ref().into_iter().collect(),
        PhysicalPlan::IndexReader(reader) => reader.index_plan.as_ref().into_iter().collect(),
        // Go deliberately checks only the index side of IndexLookUpReader.
        PhysicalPlan::IndexLookUpReader(reader) => {
            reader.index_plan.as_ref().into_iter().collect()
        }
        PhysicalPlan::Dml(dml) => dml.select_plan.as_ref().into_iter().collect(),
        _ => Vec::new(),
    };

    for child in hidden.into_iter().chain(plan.children()) {
        physical_plan_cacheable(child, context, index_merge)?;
    }
    Ok(())
}

/// Go `isSafePointGetPath4PlanCache` (`plan_cache_utils.go`): whether a
/// Batch/PointGet built from `access_conds` stays correct for any later
/// parameters. A PointGet may rest on an over-optimized assumption, like
/// `a>=? and a<=?` collapsing to `a=1`, that new parameters break.
///
/// `range_width` is the first range's width (`Range.Width`) and
/// `range_count` the number of ranges. Scenarios 2-4 are behind fix control
/// 44830, off by default.
#[must_use]
pub fn is_safe_point_get_path_4_plan_cache(
    access_conds: &[Expression],
    range_width: usize,
    range_count: usize,
    fix_44830: bool,
) -> bool {
    fn function_name(expression: &Expression) -> Option<&str> {
        match expression {
            Expression::ScalarFunction(function) => Some(function.func_name.lowercase()),
            _ => None,
        }
    }
    // Scenario 1: each column corresponds to a single EQ.
    if range_count > 0
        && range_width == access_conds.len()
        && access_conds
            .iter()
            .all(|condition| function_name(condition) == Some("eq"))
    {
        return true;
    }
    if !fix_44830 || range_count == 0 {
        return false;
    }
    // Scenario 2: a single IN predicate without duplicated values.
    if let [Expression::ScalarFunction(function)] = access_conds {
        if function.func_name.lowercase() == "in" {
            return range_count == function.args.len().saturating_sub(1);
        }
        // Scenario 3: a simple DNF like `key=? or key=?`.
        if function.func_name.lowercase() == "or" {
            let dnf = tidb_expr::expr_util::normal_form::flatten_dnf_conditions(function);
            if range_count != dnf.len() {
                return false;
            }
            return dnf.iter().all(|item| match item {
                Expression::ScalarFunction(item) => match item.func_name.lowercase() {
                    "eq" => true,
                    "and" => {
                        let cnf = tidb_expr::expr_util::normal_form::flatten_cnf_conditions(item);
                        range_width == cnf.len()
                            && cnf.iter().all(|leaf| function_name(leaf) == Some("eq"))
                    }
                    _ => false,
                },
                _ => false,
            });
        }
    }
    // Scenario 4: EQs on every key column but one, which has a single IN.
    if access_conds.len() < 2 || range_width != access_conds.len() {
        return false;
    }
    let mut in_arguments = None;
    for condition in access_conds {
        let Expression::ScalarFunction(function) = condition else {
            return false;
        };
        match function.func_name.lowercase() {
            "eq" => {}
            "in" if in_arguments.is_none() => in_arguments = Some(function.args.len()),
            _ => return false,
        }
    }
    in_arguments.is_some_and(|arguments| range_count == arguments.saturating_sub(1))
}

/// Go `isPlanCacheable` over the physical operators represented by this
/// planner. Every represented refusal is checked
/// recursively, including reader-owned subplans.
pub fn is_plan_cacheable(
    plan: &PhysicalPlan,
    context: PlanCacheabilityContext,
) -> Result<(), String> {
    let physical = match plan {
        PhysicalPlan::Dml(dml) => match dml.select_plan.as_ref() {
            Some(select) => select,
            None => return Ok(()),
        },
        physical => physical,
    };
    if context.max_plan_size > 0 && cached_plan_memory_usage(physical) > context.max_plan_size {
        return Err(
            "plan is too large(decided by the variable @@tidb_plan_cache_max_plan_size)".to_owned(),
        );
    }
    physical_plan_cacheable(physical, context, false)
}

/// An evaluator for a deferred constant such as a non-deterministic function.
pub type DeferredExpressionEvaluator<'a> =
    dyn Fn(&Expression) -> Result<Datum, tidb_exprctx::EvalError> + Send + Sync + 'a;

/// Per-execution inputs to cached-plan rebuilding.
pub struct CachedPlanRebuildContext<'a> {
    parameters: &'a [Datum],
    deferred_evaluator: Option<&'a DeferredExpressionEvaluator<'a>>,
    /// The executing statement, or where a rebuild without one reports that
    /// it needs it.
    statement: Option<Result<&'a StmtContext, &'a std::sync::atomic::AtomicBool>>,
    /// The executing statement's Go `RangerContext` switches.
    ranger_options: tidb_ranger::detacher::RangerOptions,
    /// The first reason the ranger passed to Go's `SetSkipPlanCache` while
    /// rebuilding; like Go, the rebuild goes on to its range checks.
    skip_plan_cache: std::sync::OnceLock<String>,
}

impl<'a> CachedPlanRebuildContext<'a> {
    /// A context with bound prepared-statement parameters and no deferred
    /// expressions.  Encountering a deferred expression fails closed.
    #[must_use]
    pub const fn new(parameters: &'a [Datum]) -> Self {
        Self {
            parameters,
            deferred_evaluator: None,
            statement: None,
            ranger_options: tidb_ranger::detacher::RangerOptions {
                regard_null_as_point: true,
                opt_prefix_index_single_scan: true,
                fix_44389: false,
                fix_54337: false,
            },
            skip_plan_cache: std::sync::OnceLock::new(),
        }
    }

    /// Installs the statement evaluator used by deferred constants and ranges.
    #[must_use]
    pub const fn with_deferred_evaluator(
        mut self,
        evaluator: &'a DeferredExpressionEvaluator<'a>,
    ) -> Self {
        self.deferred_evaluator = Some(evaluator);
        self
    }

    /// Installs the executing statement, whose type context point keys are
    /// converted under, or the flag that asks for it.
    #[must_use]
    pub const fn with_statement(
        mut self,
        statement: Result<&'a StmtContext, &'a std::sync::atomic::AtomicBool>,
    ) -> Self {
        self.statement = Some(statement);
        self
    }

    /// Whether `expression` has one value for these parameters, whatever
    /// statement evaluates it.
    fn determines(&self, expression: &Expression) -> bool {
        match expression {
            Expression::Constant(constant) => {
                constant.deferred_expr.as_deref().is_none_or(|deferred| self.determines(deferred))
            }
            Expression::ScalarFunction(function) => {
                function.pb_code() == tidb_proto::tipb::ScalarFuncSig::CastIntAsInt
                    && function.args.iter().all(|arg| self.is_integer(arg))
            }
            _ => false,
        }
    }

    /// Whether `expression` is a literal or a parameter that holds an integer.
    fn is_integer(&self, expression: &Expression) -> bool {
        let Expression::Constant(constant) = expression else {
            return false;
        };
        let value = match constant.param_marker {
            Some(marker) => usize::try_from(marker.order).ok().and_then(|order| self.parameters.get(order)),
            None => constant.deferred_expr.is_none().then_some(&constant.value),
        };
        matches!(value, Some(Datum::Int(_) | Datum::UInt(_)))
    }

    /// Go `convertConstant2Datum` over one parameter: the key value it makes
    /// for `field_type`, under the statement's type context.
    fn convert_constant_to_datum(
        &self,
        field_type: &tidb_parser_types::field_type::FieldType,
        parameter: &Datum,
    ) -> Result<Datum, PlanCacheRebuildError> {
        use crate::point_get_value::{convert_constant_to_datum, convert_constant_without_statement, ConvertConstantError};
        let converted = match self.statement {
            Some(Ok(statement)) => convert_constant_to_datum(statement, field_type, parameter),
            waiting => convert_constant_without_statement(field_type, parameter).unwrap_or_else(|| {
                if let Some(Err(needs_statement)) = waiting {
                    needs_statement.store(true, std::sync::atomic::Ordering::Relaxed);
                }
                Err(ConvertConstantError::Changed)
            }),
        };
        converted.map_err(|error| match error {
            ConvertConstantError::Conversion(error) => PlanCacheRebuildError::Conversion(error.to_string()),
            ConvertConstantError::Changed => PlanCacheRebuildError::ConstantChanged,
        })
    }

    fn evaluate(&self, expression: &Expression) -> Result<Datum, tidb_exprctx::EvalError> {
        match self.deferred_evaluator {
            Some(evaluate) => evaluate(expression),
            None => tidb_expr::eval_expression_once(expression, self),
        }
    }
}

impl tidb_exprctx::Columns for CachedPlanRebuildContext<'_> {
    fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
        None
    }

    fn get_param_value(&self, order: usize) -> Result<Datum, tidb_exprctx::EvalError> {
        self.parameters
            .get(order)
            .cloned()
            .ok_or(tidb_exprctx::EvalError::ParamIndexExceedParamCounts)
    }
}

/// Why a cached plan was unsafe to reuse for the current execution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlanCacheRebuildError {
    /// A marker referenced a parameter absent from this `EXECUTE`.
    MissingParameter(i64),
    /// A cached deferred expression had no statement evaluator.
    MissingDeferredEvaluator,
    /// The statement evaluator rejected a deferred expression.
    DeferredEvaluation(String),
    /// Ranger could not build the retained access conditions.
    RangeBuild(String),
    /// Rebuilding consumed fewer predicates, produced an empty range, or
    /// widened a previously restricted range to a full scan.
    UnsafeRange {
        /// The physical scan whose access range became unsafe.
        plan_id: i32,
    },
    /// Index/common-handle metadata was internally inconsistent.
    InvalidMetadata {
        /// The physical scan carrying the inconsistent metadata.
        plan_id: i32,
        /// The invariant the retained metadata violated.
        detail: &'static str,
    },
    /// Go `convertConstant2Datum`: the statement's type context refuses a
    /// parameter as a value of the key column.
    Conversion(String),
    /// Go `convertConstant2Datum`: a parameter no longer equals itself once
    /// moved into the key column's domain.
    ConstantChanged,
    /// Go's ranger called `SetSkipPlanCache` while rebuilding (`a>=? and
    /// a<=?` merged into a point for these parameters):
    /// `RebuildPlan4CachedPlan` sees `UseCache` flip and refuses the hit.
    SkipPlanCache(String),
    /// The ranger called `SetSkipPlanCache` and the rebuild then failed
    /// (`c1 >= 3 and c1 <= 1` came out empty): Go has warned the skip and
    /// warns the failure after it.
    SkippedThenFailed {
        /// The ranger's skip reason.
        reason: String,
        /// The failure `rebuildRange` returned.
        error: Box<PlanCacheRebuildError>,
    },
    /// Go's Batch_Point_Get check: the previous execution read fewer
    /// handles than the statement names.
    HandlesLengthDiff,
    /// The same check over a common handle or a unique index.
    IndexValueLengthDiff,
    /// A point or batch-point rebuild changed the number of point keys.
    RangeCountChanged {
        /// The point plan whose key count changed.
        plan_id: i32,
        /// The number of keys retained by the cached plan.
        expected: usize,
        /// The number produced by this execution's parameters.
        actual: usize,
    },
}

impl fmt::Display for PlanCacheRebuildError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingParameter(order) => write!(formatter, "missing parameter {order}"),
            Self::MissingDeferredEvaluator => formatter.write_str("missing deferred evaluator"),
            Self::DeferredEvaluation(error) => {
                write!(formatter, "deferred expression evaluation failed: {error}")
            }
            Self::RangeBuild(error) => write!(formatter, "{error}"),
            Self::SkipPlanCache(reason) => write!(formatter, "{reason}"),
            Self::SkippedThenFailed { error, .. } => write!(formatter, "{error}"),
            Self::Conversion(error) => formatter.write_str(error),
            Self::ConstantChanged => formatter.write_str(
                "Convert constant to datum is failed, because the constant has changed after the covert",
            ),
            // Go `buildRangeForTableScan` / `buildRangeForIndexScan`.
            Self::UnsafeRange { .. } => formatter.write_str("rebuild to get an unsafe range"),
            Self::HandlesLengthDiff => formatter.write_str("rebuild to get an unsafe range, Handles length diff"),
            Self::IndexValueLengthDiff => {
                formatter.write_str("rebuild to get an unsafe range, IndexValue length diff")
            }
            Self::InvalidMetadata { plan_id, detail } => {
                write!(
                    formatter,
                    "plan {plan_id} has invalid range metadata: {detail}"
                )
            }
            Self::RangeCountChanged {
                plan_id,
                expected,
                actual,
            } => write!(
                formatter,
                "plan {plan_id} rebuilt {actual} point ranges, expected {expected}"
            ),
        }
    }
}

impl std::error::Error for PlanCacheRebuildError {}

fn bind_expression(
    expression: &mut Expression,
    context: &CachedPlanRebuildContext<'_>,
) -> Result<(), PlanCacheRebuildError> {
    match expression {
        Expression::Column(_) | Expression::CorrelatedColumn(_) | Expression::ScalarSubQuery(_) => {
            Ok(())
        }
        Expression::Constant(constant) => {
            if let Some(marker) = constant.param_marker {
                let value = usize::try_from(marker.order)
                    .ok()
                    .and_then(|order| context.parameters.get(order))
                    .ok_or(PlanCacheRebuildError::MissingParameter(marker.order))?;
                constant.replace_cached_value(value.clone());
                // Keep the marker on the retained cached tree so the next
                // execution can replace the value again. Go's Constant reads
                // the current session parameter through the same persistent
                // marker during every RebuildPlan4CachedPlan call.
                return Ok(());
            }
            if let Some(deferred) = constant.deferred_expr.as_mut() {
                bind_expression(deferred, context)?;
                let evaluator = context
                    .deferred_evaluator
                    .ok_or(PlanCacheRebuildError::MissingDeferredEvaluator)?;
                let value = evaluator(deferred).map_err(|error| {
                    PlanCacheRebuildError::DeferredEvaluation(format!("{error:?}"))
                })?;
                constant.replace_cached_value(value);
            }
            Ok(())
        }
        Expression::ScalarFunction(function) => {
            for argument in &mut function.args {
                bind_expression(argument, context)?;
            }
            function.invalidate_cached_arguments();
            Ok(())
        }
    }
}

fn bind_conditions(
    conditions: &mut [Expression],
    context: &CachedPlanRebuildContext<'_>,
) -> Result<(), PlanCacheRebuildError> {
    for condition in conditions {
        bind_expression(condition, context)?;
    }
    Ok(())
}

// Constant.StringWithCtx reads parameters but renders a deferred expression
// without evaluating it. EXPLAIN snapshots must not add statement evaluations.
fn bind_aggregate_expressions(
    functions: &mut [tidb_expression_aggregation::AggFuncDesc],
    group_by: &mut [Expression],
    context: &CachedPlanRebuildContext<'_>,
) -> Result<(), PlanCacheRebuildError> {
    for function in functions {
        bind_conditions(&mut function.base.args, context)?;
        for item in &mut function.order_by_items {
            bind_expression(&mut item.expr, context)?;
        }
    }
    bind_conditions(group_by, context)
}

/// Go parameter constants read the current execute values through the
/// session expression context. Refresh cached values without dropping marker
/// provenance; range construction and execution still read the current context.
fn bind_plan_expressions(
    plan: &mut PhysicalPlan,
    context: &CachedPlanRebuildContext<'_>,
) -> Result<(), PlanCacheRebuildError> {
    match &mut *plan {
        PhysicalPlan::ShuffleReceiver(_) => {}
        PhysicalPlan::ExchangeReceiver(_) => {}
        PhysicalPlan::Shuffle(shuffle) => {
            for items in &mut shuffle.by_item_arrays {
                bind_conditions(items, context)?;
            }
        }
        PhysicalPlan::Selection(selection) => {
            bind_conditions(&mut selection.conditions, context)?;
        }
        PhysicalPlan::UnionScan(union_scan) => {
            bind_conditions(&mut union_scan.conditions, context)?;
        }
        PhysicalPlan::Projection(projection) => {
            bind_conditions(&mut projection.exprs, context)?;
        }
        PhysicalPlan::HashJoin(join) => {
            bind_conditions(&mut join.left_conditions, context)?;
            bind_conditions(&mut join.right_conditions, context)?;
            bind_conditions(&mut join.other_conditions, context)?;
        }
        PhysicalPlan::MergeJoin(join) => {
            bind_conditions(&mut join.left_conditions, context)?;
            bind_conditions(&mut join.right_conditions, context)?;
            bind_conditions(&mut join.other_conditions, context)?;
        }
        PhysicalPlan::Window(window) => {
            for descriptor in &mut window.window_func_descs {
                bind_conditions(&mut descriptor.base.args, context)?;
            }
        }
        PhysicalPlan::Expand(expand) => {
            for grouping_set in expand.grouping_sets.iter_mut() {
                for grouping_exprs in grouping_set.iter_mut() {
                    bind_conditions(grouping_exprs, context)?;
                }
            }
            for level in &mut expand.level_exprs {
                bind_conditions(level, context)?;
            }
        }
        index_join_node @ (PhysicalPlan::IndexJoin(_) | PhysicalPlan::IndexHashJoin(_)) => { let Some(join) = index_join_node.index_join_mut() else { unreachable!("an index join arm") };
            bind_conditions(&mut join.left_conditions, context)?;
            bind_conditions(&mut join.right_conditions, context)?;
            bind_conditions(&mut join.other_conditions, context)?;
            if let Some(compare_filters) = &mut join.compare_filters {
                bind_conditions(&mut compare_filters.args, context)?;
            }
        }
        PhysicalPlan::Apply(apply) => {
            bind_conditions(&mut apply.hash_join.left_conditions, context)?;
            bind_conditions(&mut apply.hash_join.right_conditions, context)?;
            bind_conditions(&mut apply.hash_join.other_conditions, context)?;
        }
        PhysicalPlan::Sort(sort) => {
            for item in &mut sort.by_items {
                bind_expression(&mut item.expr, context)?;
            }
        }
        PhysicalPlan::TopN(topn) => {
            for item in &mut topn.by_items {
                bind_expression(&mut item.expr, context)?;
            }
        }
        PhysicalPlan::HashAgg(aggregation) => { let aggregation = &mut **aggregation; bind_aggregate_expressions(
            &mut aggregation.agg_funcs,
            &mut aggregation.group_by_items,
            context,
        )? },
        PhysicalPlan::StreamAgg(aggregation) => { let aggregation = &mut **aggregation; bind_aggregate_expressions(
            &mut aggregation.agg_funcs,
            &mut aggregation.group_by_items,
            context,
        )? },
        // Go `rebuildRange` rebuilds an Update or Delete through its
        // `SelectPlan` only (below): the assignments are evaluated when the
        // update runs, reading this execute's parameters (`Constant.Eval`),
        // so rebuilding them needs no statement.
        PhysicalPlan::Dml(_)
        | PhysicalPlan::Limit(_)
        | PhysicalPlan::TableScan(_)
        | PhysicalPlan::TableSample(_)
        | PhysicalPlan::MemTable(_)
        | PhysicalPlan::TableDual(_)
        | PhysicalPlan::MaxOneRow(_)
        | PhysicalPlan::NominalSort(_)
        | PhysicalPlan::CTE(_)
        | PhysicalPlan::CTEStorage(_)
        | PhysicalPlan::CTESink(_)
        | PhysicalPlan::CTESource(_)
        | PhysicalPlan::CTETable(_)
        | PhysicalPlan::Show(_)
        | PhysicalPlan::ShowDDLJobs(_)
        | PhysicalPlan::Lock(_)
        | PhysicalPlan::UnionAll(_)
        | PhysicalPlan::Sequence(_)
        | PhysicalPlan::CalcFoundRows(_)
        | PhysicalPlan::TableReader(_)
        | PhysicalPlan::ExchangeSender(_)
        | PhysicalPlan::IndexScan(_)
        | PhysicalPlan::IndexReader(_)
        | PhysicalPlan::IndexLookUpReader(_)
        | PhysicalPlan::LocalIndexLookUp(_)
        | PhysicalPlan::PointGet(_)
        | PhysicalPlan::BatchPointGet(_)
        | PhysicalPlan::IndexMergeReader(_) => {}
    }
    Ok(())
}

/// Go `RebuildPlan4CachedPlan`: a `SetSkipPlanCache` from the ranger while
/// rebuilding flips `UseCache`; the rebuild still runs its range checks, and
/// the hit is refused once it finishes.
fn note_skipped(context: &CachedPlanRebuildContext<'_>, reason: &Option<String>) {
    if let Some(reason) = reason {
        let _ = context.skip_plan_cache.set(reason.clone());
    }
}

fn range_is_safe(
    original: &Ranges,
    rebuilt: &Ranges,
    access_condition_count: usize,
    used_condition_count: usize,
    remained_condition_count: usize,
    unsigned_int_handle: bool,
) -> bool {
    if remained_condition_count != 0
        || used_condition_count != access_condition_count
        || rebuilt.is_empty()
    {
        return false;
    }
    !(access_condition_count != 0
        && has_full_range(rebuilt, unsigned_int_handle)
        && !original.is_empty()
        && !has_full_range(original, unsigned_int_handle))
}

/// Go `buildRangeForTableScan`.
fn build_range_for_table_scan(
    scan: &mut PhysicalTableScan,
    context: &CachedPlanRebuildContext<'_>,
) -> Result<(), PlanCacheRebuildError> {
    let plan_id = scan.base.base.id();
    // Read through Go's shared pointer: the rebuild only reads the table's
    // metadata, which every execute would otherwise copy whole.
    let table = scan
        .table
        .as_ref()
        .ok_or(PlanCacheRebuildError::InvalidMetadata {
            plan_id,
            detail: "table scan has no table",
        })?
        .read();
    bind_conditions(&mut scan.access_condition, context)?;
    let schema_columns = scan
        .base
        .base
        .schema()
        .map_or(&[][..], |schema| &schema.columns[..]);
    if table.is_common_handle {
        let pk = tidb_table::tables::scan_from_infos::find_primary_index(&table).ok_or(
            PlanCacheRebuildError::InvalidMetadata {
                plan_id,
                detail: "common-handle table has no primary index",
            },
        )?;
        let pk = pk.read();
        let mut pk_cols = Vec::with_capacity(pk.columns.len());
        let mut pk_cols_len = Vec::with_capacity(pk.columns.len());
        for col_info in pk.columns.iter_deref() {
            let col_info = col_info.read();
            let Some(table_column) = usize::try_from(col_info.offset)
                .ok()
                .and_then(|offset| table.columns.get(offset))
            else {
                continue;
            };
            let table_column_id = table_column.read().id;
            if let Some(pk_col) = tidb_expr::column::column_by_id(schema_columns, table_column_id) {
                // We need to consider the prefix index.
                // For example: when we have 'a varchar(50), index idx(a(10))'
                // So we will get 'colInfo.Length = 50' and 'pkCol.RetType.flen = 10'.
                // In 'hasPrefix' function from 'util/ranger/ranger.go' file,
                // we use 'columnLength == types.UnspecifiedLength' to check whether we have prefix index.
                if col_info.length != tidb_datatype::UNSPECIFIED_LENGTH
                    && Some(col_info.length) == pk_col.ret_type.as_deref().map(|ty| ty.flen())
                {
                    pk_cols_len.push(tidb_datatype::UNSPECIFIED_LENGTH);
                } else {
                    pk_cols_len.push(col_info.length);
                }
                pk_cols.push(pk_col.clone());
            }
        }
        if pk_cols.is_empty() {
            if !scan.access_condition.is_empty() {
                return Err(PlanCacheRebuildError::RangeBuild(
                    "fail to build ranges, cannot get the primary key column".to_owned(),
                ));
            }
            scan.ranges = tidb_ranger::points::full_range().into();
        } else {
            let result = tidb_ranger::detacher::rebuild_range_for_index(
                &scan.access_condition,
                &pk_cols,
                &pk_cols_len,
                &|expr: &Expression| context.evaluate(expr),
                context.ranger_options,
            )
            .map_err(|error| PlanCacheRebuildError::RangeBuild(error.to_string()))?;
            note_skipped(context, &result.skip_plan_cache_reason);
            if !range_is_safe(
                &scan.ranges,
                &result.ranges,
                scan.access_condition.len(),
                result.access_conds.len(),
                result.remained_conds.len(),
                false,
            ) {
                return Err(PlanCacheRebuildError::UnsafeRange { plan_id });
            }
            scan.ranges = result.ranges.into();
        }
    } else {
        let pk_col = table
            .pk_is_handle
            .then(|| table.get_pk_col_info())
            .flatten()
            .and_then(|pk_col_info| {
                tidb_expr::column::column_by_id(schema_columns, pk_col_info.read().id).cloned()
            });
        if let Some(pk_col) = pk_col {
            let pk_type =
                pk_col
                    .ret_type
                    .clone()
                    .ok_or(PlanCacheRebuildError::InvalidMetadata {
                        plan_id,
                        detail: "the primary key column has no type",
                    })?;
            let result = tidb_ranger::ranger::build_table_range(
                &scan.access_condition,
                &pk_type,
                0,
                &|expr: &Expression| context.evaluate(expr),
            )
            .map_err(|error| PlanCacheRebuildError::RangeBuild(error.to_string()))?;
            note_skipped(context, &result.skip_plan_cache_reason);
            // Go hands `isSafeRange` the scan's OLD ranges as the rebuilt
            // result here, so an integer handle only refuses when the
            // previous execution's ranges were empty: `c1>=3 and c1<=1` still
            // reuses the plan with no range, and the execution after it
            // rebuilds again.
            if !range_is_safe(
                &scan.ranges,
                &scan.ranges,
                scan.access_condition.len(),
                result.access_conds.len(),
                result.remained_conds.len(),
                true,
            ) {
                return Err(PlanCacheRebuildError::UnsafeRange { plan_id });
            }
            scan.ranges = result.ranges.into();
        } else {
            if !scan.access_condition.is_empty() {
                return Err(PlanCacheRebuildError::RangeBuild(
                    "fail to build ranges, cannot get the primary key column".to_owned(),
                ));
            }
            scan.ranges = tidb_ranger::points::full_int_range(false).into();
        }
    }
    // Rebuild GroupedRanges if GroupByColIdxs is set
    scan.grouped_ranges =
        crate::find_best_task::match_property::group_ranges_by_cols(&scan.ranges, &scan.group_by_col_idxs, &[])
            .map_err(PlanCacheRebuildError::RangeBuild)?;
    Ok(())
}

/// Go `buildRangeForIndexScan`.
fn build_range_for_index_scan(
    scan: &mut tidb_planner_core_operator_physicalop::PhysicalIndexScan,
    context: &CachedPlanRebuildContext<'_>,
) -> Result<(), PlanCacheRebuildError> {
    if scan.idx_cols.is_empty() {
        // the original range is already a full-range.
        if has_full_range(&scan.ranges, false) {
            scan.ranges = tidb_ranger::points::full_range().into();
            return Ok(());
        }
        return Err(PlanCacheRebuildError::RangeBuild(
            "unexpected range for PhysicalIndexScan".to_owned(),
        ));
    }
    bind_conditions(&mut scan.access_condition, context)?;
    let result = tidb_ranger::detacher::rebuild_range_for_index(
        &scan.access_condition,
        &scan.idx_cols,
        &scan.idx_col_lens,
        &|expr: &Expression| context.evaluate(expr),
        context.ranger_options,
    )
    .map_err(|error| PlanCacheRebuildError::RangeBuild(error.to_string()))?;
    note_skipped(context, &result.skip_plan_cache_reason);
    if !range_is_safe(
        &scan.ranges,
        &result.ranges,
        scan.access_condition.len(),
        result.access_conds.len(),
        result.remained_conds.len(),
        false,
    ) {
        return Err(PlanCacheRebuildError::UnsafeRange {
            plan_id: scan.base.base.id(),
        });
    }
    scan.ranges = result.ranges.into();
    // Rebuild GroupedRanges if GroupByColIdxs is set
    scan.grouped_ranges =
        crate::find_best_task::match_property::group_ranges_by_cols(&scan.ranges, &scan.group_by_col_idxs, &scan.nulls_high_col_idxs)
            .map_err(PlanCacheRebuildError::RangeBuild)?;
    Ok(())
}

fn rebuild_point_ranges(
    plan_id: i32,
    ranges: &mut Ranges,
    rebuild: &mut PointRangeRebuild,
    expected_count: Option<usize>,
    context: &CachedPlanRebuildContext<'_>,
    rebuilt_range_info: &mut Option<String>,
) -> Result<(), PlanCacheRebuildError> {
    if let PointRangeRebuild::Constants(constants) = rebuild {
        return rebuild_point_constants_into(constants, plan_id, context, ranges);
    }
    let original = ranges.clone();
    let rebuilt = match rebuild {
        PointRangeRebuild::Table(rebuild) => {
            bind_conditions(&mut rebuild.access_conditions, context)?;
            if let Some(handle_type) = &rebuild.handle_type {
                let result = tidb_ranger::ranger::build_table_range(
                    &rebuild.access_conditions,
                    handle_type,
                    0,
                    &|expr: &Expression| context.evaluate(expr),
                )
                .map_err(|error| PlanCacheRebuildError::RangeBuild(error.to_string()))?;
                note_skipped(context, &result.skip_plan_cache_reason);
                if !range_is_safe(
                    &original,
                    &result.ranges,
                    rebuild.access_conditions.len(),
                    result.access_conds.len(),
                    result.remained_conds.len(),
                    rebuild.unsigned_int_handle,
                ) {
                    return Err(PlanCacheRebuildError::UnsafeRange { plan_id });
                }
                result.ranges
            } else {
                if rebuild.common_handle_columns.is_empty()
                    || rebuild.common_handle_columns.len() != rebuild.common_handle_lengths.len()
                {
                    return Err(PlanCacheRebuildError::InvalidMetadata {
                        plan_id,
                        detail: "common-handle columns and lengths must be non-empty and aligned",
                    });
                }
                // Go `buildRangesForPointGet` (`plan_cache_rebuild.go:263`):
                // a point get carrying access conditions is one the optimizer
                // built, and its ranges come from the detacher, nothing else.
                let result = tidb_ranger::detacher::rebuild_range_for_index(
                    &rebuild.access_conditions,
                    &rebuild.common_handle_columns,
                    &rebuild.common_handle_lengths,
                    &|expr: &Expression| context.evaluate(expr),
                    context.ranger_options,
                )
                .map_err(|error| PlanCacheRebuildError::RangeBuild(error.to_string()))?;
                note_skipped(context, &result.skip_plan_cache_reason);
                if !range_is_safe(
                    &original,
                    &result.ranges,
                    rebuild.access_conditions.len(),
                    result.access_conds.len(),
                    result.remained_conds.len(),
                    false,
                ) {
                    return Err(PlanCacheRebuildError::UnsafeRange { plan_id });
                }
                result.ranges
            }
        }
        PointRangeRebuild::IndexJoin(rebuild) => {
            for conditions in rebuild.conditions_mut() {
                bind_conditions(conditions, context)?;
            }
            // Go `mutableIndexJoinRange.Rebuild`: an empty or no-longer-built
            // range, or one whose count or width changed, is refused.
            let (rebuilt, skip_plan_cache) =
                crate::find_best_task::index_join_path::rebuild_index_join_path(
                    rebuild,
                    &|expr: &Expression| context.evaluate(expr),
                )
                .map_err(|error| PlanCacheRebuildError::RangeBuild(error.to_string()))?;
            note_skipped(context, &skip_plan_cache);
            let (rebuilt, range_info) =
                rebuilt.ok_or(PlanCacheRebuildError::UnsafeRange { plan_id })?;
            *rebuilt_range_info = Some(range_info);
            if rebuilt.len() != original.len()
                || rebuilt.first().map(|range| range.width())
                    != original.first().map(|range| range.width())
            {
                return Err(PlanCacheRebuildError::UnsafeRange { plan_id });
            }
            rebuilt
        }
        PointRangeRebuild::Index(rebuild) => {
            if rebuild.index_columns.is_empty()
                || rebuild.index_columns.len() != rebuild.index_column_lengths.len()
            {
                return Err(PlanCacheRebuildError::InvalidMetadata {
                    plan_id,
                    detail: "index columns and lengths must be non-empty and aligned",
                });
            }
            bind_conditions(&mut rebuild.access_conditions, context)?;
            // Go `buildRangesForPointGet` (`plan_cache_rebuild.go:265`):
            // `DetachCondAndBuildRangeForIndex` on the access conditions.
            let result = tidb_ranger::detacher::rebuild_range_for_index(
                &rebuild.access_conditions,
                &rebuild.index_columns,
                &rebuild.index_column_lengths,
                &|expr: &Expression| context.evaluate(expr),
                context.ranger_options,
            )
            .map_err(|error| PlanCacheRebuildError::RangeBuild(error.to_string()))?;
            note_skipped(context, &result.skip_plan_cache_reason);
            if !range_is_safe(
                &original,
                &result.ranges,
                rebuild.access_conditions.len(),
                result.access_conds.len(),
                result.remained_conds.len(),
                false,
            ) {
                return Err(PlanCacheRebuildError::UnsafeRange { plan_id });
            }
            result.ranges
        }
        PointRangeRebuild::Constants(_) => unreachable!("rebuilt above"),
    };
    if expected_count.is_some_and(|expected| rebuilt.len() != expected) {
        return Err(PlanCacheRebuildError::RangeCountChanged {
            plan_id,
            expected: expected_count.expect("checked as present"),
            actual: rebuilt.len(),
        });
    }
    *ranges = rebuilt;
    Ok(())
}

fn update_inner_scan_ranges(
    plan: &mut PhysicalPlan,
    ranges: &Ranges,
    range_info: Option<&str>,
) -> bool {
    match plan {
        PhysicalPlan::TableScan(scan) => {
            scan.ranges = ranges.clone().into();
            if let Some(range_info) = range_info {
                scan.range_info = range_info.to_owned();
            }
            true
        }
        PhysicalPlan::IndexScan(scan) => {
            scan.ranges = ranges.clone().into();
            if let Some(range_info) = range_info {
                scan.range_info = range_info.to_owned();
            }
            true
        }
        // Go's index-join inner scan may carry a pushed-down Selection (the
        // `IndexRangeScan -> Selection` shape `constructDS2IndexScanTask`
        // builds); the runtime ranges still belong to the scan below it.
        PhysicalPlan::Selection(selection) => selection
            .base
            .children_mut()
            .first_mut()
            .is_some_and(|plan| update_inner_scan_ranges(plan, ranges, range_info)),
        PhysicalPlan::TableReader(reader) => reader
            .table_plan
            .as_mut()
            .is_some_and(|plan| update_inner_scan_ranges(plan, ranges, range_info)),
        PhysicalPlan::IndexReader(reader) => reader
            .index_plan
            .as_mut()
            .is_some_and(|plan| update_inner_scan_ranges(plan, ranges, range_info)),
        PhysicalPlan::IndexLookUpReader(reader) => reader
            .index_plan
            .as_mut()
            .is_some_and(|plan| update_inner_scan_ranges(plan, ranges, range_info)),
        _ => false,
    }
}

/// Go `rebuildRange(x.IndexPlans[0])` for `PhysicalIndexLookUpReader`:
/// `IndexPlans` is `FlattenTreePushDownPlan`'s post-order list, whose head
/// is the leftmost leaf -- the index scan, also under a pushed-down
/// `LocalIndexLookUp`. Only that scan's ranges are rebuilt; the rest of the
/// index side (a `LocalIndexLookUp`'s probe `TableRowIDScan`, Selections)
/// only has its parameters bound.
fn rebuild_index_plans_head(
    plan: &mut PhysicalPlan,
    context: &CachedPlanRebuildContext<'_>,
) -> Result<(), PlanCacheRebuildError> {
    if plan.children().is_empty() {
        return rebuild_ranges_for_cached_plan(plan, context);
    }
    bind_plan_expressions(plan, context)?;
    let mut children = plan.base_mut().children_mut().iter_mut();
    if let Some(head) = children.next() {
        rebuild_index_plans_head(head, context)?;
    }
    for child in children {
        bind_subtree_expressions(child, context)?;
    }
    Ok(())
}

/// Binds the parameters of a subtree whose ranges Go never rebuilds -- the
/// table side of a lookup or index-merge reader is `(Selection) +
/// TableRowIDScan` -- without re-deriving any range.
fn bind_subtree_expressions(
    plan: &mut PhysicalPlan,
    context: &CachedPlanRebuildContext<'_>,
) -> Result<(), PlanCacheRebuildError> {
    bind_plan_expressions(plan, context)?;
    for child in plan.base_mut().children_mut() {
        bind_subtree_expressions(child, context)?;
    }
    Ok(())
}

/// Recursively rebuilds every parameter-dependent range in one retained plan.
/// Reader-owned pushed-down trees are walked explicitly because they are not
/// ordinary `PhysicalPlan::children()` entries.
pub fn rebuild_ranges_for_cached_plan(
    plan: &mut PhysicalPlan,
    context: &CachedPlanRebuildContext<'_>,
) -> Result<(), PlanCacheRebuildError> {
    bind_plan_expressions(plan, context)?;
    match &mut *plan {
        PhysicalPlan::CTE(cte) => {
            rebuild_ranges_for_cached_plan(&mut cte.seed_plan, context)?;
            if let Some(recursive) = cte.recur_plan.as_mut() {
                rebuild_ranges_for_cached_plan(recursive, context)?;
            }
        }
        PhysicalPlan::TableScan(scan) => build_range_for_table_scan(scan, context)?,
        PhysicalPlan::IndexScan(scan) => build_range_for_index_scan(scan, context)?,
        PhysicalPlan::TableReader(reader) => {
            if let Some(table_plan) = reader.table_plan.as_mut() {
                rebuild_ranges_for_cached_plan(table_plan, context)?;
            }
        }
        PhysicalPlan::IndexReader(reader) => {
            if let Some(index_plan) = reader.index_plan.as_mut() {
                rebuild_ranges_for_cached_plan(index_plan, context)?;
            }
        }
        PhysicalPlan::IndexLookUpReader(reader) => {
            if let Some(index_plan) = reader.index_plan.as_mut() {
                rebuild_index_plans_head(index_plan, context)?;
            }
            // Go reads a parameter's value at evaluation time; this port
            // binds it into the expression, so the table side's Selection
            // needs the new value as much as the index side's ranges do.
            if let Some(table_plan) = reader.table_plan.as_mut() {
                bind_subtree_expressions(table_plan, context)?;
            }
        }
        index_join_node @ (PhysicalPlan::IndexJoin(_) | PhysicalPlan::IndexHashJoin(_)) => { let Some(join) = index_join_node.index_join_mut() else { unreachable!("an index join arm") };
            let plan_id = join.base.base.id();
            if let Some(rebuild) = join.range_rebuild.as_mut() {
                // Go `rebuildRange`: `updateRange(innerPlan, x.Ranges.Range(),
                // mutableRange.rangeInfo)`.
                let mut range_info = None;
                rebuild_point_ranges(
                    plan_id,
                    &mut join.ranges,
                    rebuild,
                    None,
                    context,
                    &mut range_info,
                )?;
                let Some(inner) = join.base.children_mut().get_mut(join.inner_child_idx) else {
                    return Err(PlanCacheRebuildError::InvalidMetadata {
                        plan_id,
                        detail: "index join inner child is missing",
                    });
                };
                if !update_inner_scan_ranges(inner, &join.ranges, range_info.as_deref()) {
                    return Err(PlanCacheRebuildError::InvalidMetadata {
                        plan_id,
                        detail: "index join inner child has no range-bearing scan",
                    });
                }
            }
        }
        PhysicalPlan::PointGet(point) => { let point = &mut **point;
            let plan_id = point.base.base.id();
            let Some(rebuild) = point.range_rebuild.as_mut() else {
                return Ok(());
            };
            rebuild_point_ranges(
                plan_id,
                &mut point.ranges,
                rebuild,
                Some(1),
                context,
                &mut None,
            )?;
        }
        PhysicalPlan::BatchPointGet(batch) => { let batch = &mut **batch;
            let plan_id = batch.base.base.id();
            let expected_count = batch.ranges.len();
            let Some(rebuild) = batch.range_rebuild.as_mut() else {
                return Ok(());
            };
            // Go `PrunePartitionsAndValues` leaves in the plan only the keys
            // it reads (`p.Handles = handles`, `p.IndexValues =
            // filteredValues`), so a plan last run with fewer is not reused.
            // An execution whose handles had no partition at all returns
            // before that and leaves the plan as it was.
            if let PointRangeRebuild::Constants(constants) = &*rebuild {
                let none_had_a_partition = batch.partition_ids.as_ref().is_some_and(Vec::is_empty);
                if !none_had_a_partition && batch.ranges.len() != constants.rows.len() {
                    return Err(match constants.kind {
                        PointKeyKind::IntHandle => PlanCacheRebuildError::HandlesLengthDiff,
                        _ => PlanCacheRebuildError::IndexValueLengthDiff,
                    });
                }
            }
            rebuild_point_ranges(
                plan_id,
                &mut batch.ranges,
                rebuild,
                Some(expected_count),
                context,
                &mut None,
            )?;
        }
        PhysicalPlan::IndexMergeReader(reader) => {
            for partial_plan in &mut reader.partial_plans_raw {
                rebuild_ranges_for_cached_plan(partial_plan, context)?;
            }
            // The final table plan's recheck Selection carries the same
            // parameters as the partials (`a = ? or b = 1`).
            if let Some(table_plan) = reader.table_plan.as_mut() {
                bind_subtree_expressions(table_plan, context)?;
            }
        }
        PhysicalPlan::Dml(dml) => {
            if let Some(select_plan) = dml.select_plan.as_mut() {
                rebuild_ranges_for_cached_plan(select_plan, context)?;
            }
        }
        _ => {}
    }
    for child in plan.base_mut().children_mut() {
        rebuild_ranges_for_cached_plan(child, context)?;
    }
    Ok(())
}

/// Go `RebuildPlan4CachedPlan` (`plan_cache_rebuild.go`) over a retained
/// cached physical tree: core's rebuild, written over the operators.
pub trait RebuildPlanForCache: Sized {
    /// Rebuilds this retained cached tree for the current execution.
    ///
    /// # Errors
    ///
    /// Why the cached plan cannot be reused.
    fn rebuild_plan_for_cache_in_place(
        &mut self,
        context: &CachedPlanRebuildContext<'_>,
    ) -> Result<(), PlanCacheRebuildError>;

    /// Produces a privately rebuilt copy without changing this template.
    ///
    /// # Errors
    ///
    /// Why the cached plan cannot be reused.
    fn rebuild_plan_for_cache(
        &self,
        context: &CachedPlanRebuildContext<'_>,
    ) -> Result<Self, PlanCacheRebuildError>;
}

impl RebuildPlanForCache for PhysicalPlan {
    /// Rebuilds this retained cached tree for the current execution.
    ///
    /// The caller must serialize access to the tree. This is Go's
    /// `RebuildPlan4CachedPlan` ownership model: a session cache entry is
    /// reused and its parameter-derived state is refreshed in place.
    fn rebuild_plan_for_cache_in_place(
        &mut self,
        context: &CachedPlanRebuildContext<'_>,
    ) -> Result<(), PlanCacheRebuildError> {
        let rebuilt = rebuild_ranges_for_cached_plan(self, context);
        match (rebuilt, context.skip_plan_cache.get()) {
            (rebuilt, None) => rebuilt,
            (Ok(()), Some(reason)) => Err(PlanCacheRebuildError::SkipPlanCache(reason.clone())),
            (Err(error), Some(reason)) => Err(PlanCacheRebuildError::SkippedThenFailed {
                reason: reason.clone(),
                error: Box::new(error),
            }),
        }
    }

    /// Produces a privately rebuilt copy without changing this template.
    ///
    /// This remains useful to callers that do not own a serialized cache
    /// entry. The prepared-plan cache uses the in-place method above.
    fn rebuild_plan_for_cache(
        &self,
        context: &CachedPlanRebuildContext<'_>,
    ) -> Result<Self, PlanCacheRebuildError> {
        let mut rebuilt = self.deep_clone();
        rebuilt.rebuild_plan_for_cache_in_place(context)?;
        Ok(rebuilt)
    }
}

/// Go `convertConstant2Datum` over every parameter part, giving the
/// closed point ranges this execution reads.
/// Go `rebuildRange`'s `PointGetPlan` case: the key the execute's
/// parameters name, written over the plan's own ranges (Go sets `x.Handle`
/// / `x.IndexValues` in place). The ranges are only ever this rebuild's
/// output, so a plan whose ranges already have the constants' shape is
/// rewritten without building any; a batch over a handle, which may drop
/// repeated keys, is built afresh.
fn rebuild_point_constants_into(
    constants: &PointConstantsRebuild,
    plan_id: i32,
    context: &CachedPlanRebuildContext<'_>,
    ranges: &mut Ranges,
) -> Result<(), PlanCacheRebuildError> {
    let in_place = matches!(constants.kind, PointKeyKind::Single | PointKeyKind::UniqueIndex)
        && ranges.len() == constants.rows.len()
        && ranges.iter().zip(&constants.rows).all(|(range, row)| {
            range.low_val.len() == row.len() && range.high_val.len() == row.len() && range.collators.len() == row.len()
        });
    if !in_place {
        *ranges = rebuild_point_constants(constants, plan_id, context)?;
        return Ok(());
    }
    for (range, row) in ranges.iter_mut().zip(&constants.rows) {
        check_point_row(row, constants, plan_id)?;
        for (column, (part, field_type)) in row.iter().zip(&constants.field_types).enumerate() {
            let value = point_key_part(part, field_type, constants, context)?;
            range.high_val[column] = value.clone();
            range.low_val[column] = value;
        }
        range.collators.fill(tidb_charset::Collation::Binary);
        range.low_exclude = false;
        range.high_exclude = false;
    }
    let mut batch_keys = BatchKeys::new(constants.kind, 0);
    ranges.retain(|range| batch_keys.admits(&range.low_val));
    Ok(())
}

fn check_point_row(
    row: &[PointKeyConstant],
    constants: &PointConstantsRebuild,
    plan_id: i32,
) -> Result<(), PlanCacheRebuildError> {
    if row.len() != constants.field_types.len() {
        return Err(PlanCacheRebuildError::InvalidMetadata {
            plan_id,
            detail: "point key constants and their column types must be aligned",
        });
    }
    Ok(())
}

/// One column of a point key: the plan's constant, or the parameter its
/// marker names converted to the column's type (a batch's unsigned handle
/// read as the signed handle it encodes).
fn point_key_part(
    part: &PointKeyConstant,
    field_type: &tidb_parser_types::field_type::FieldType,
    constants: &PointConstantsRebuild,
    context: &CachedPlanRebuildContext<'_>,
) -> Result<Datum, PlanCacheRebuildError> {
    let Some(order) = part.marker else {
        return Ok(part.value.clone());
    };
    let parameter = context
        .parameters
        .get(order)
        .ok_or(PlanCacheRebuildError::MissingParameter(order as i64))?;
    let value = context.convert_constant_to_datum(field_type, parameter)?;
    // Only a batch over an index names a NULL; an integer handle is none.
    if value.is_null() && matches!(constants.kind, PointKeyKind::Single | PointKeyKind::IntHandle) {
        return Err(PlanCacheRebuildError::ConstantChanged);
    }
    Ok(match (constants.kind, value) {
        (PointKeyKind::IntHandle, Datum::UInt(handle)) => Datum::Int(handle as i64),
        (_, value) => value,
    })
}

#[inline(never)] // seldom run: kept out of its hot caller
fn rebuild_point_constants(
    constants: &PointConstantsRebuild,
    plan_id: i32,
    context: &CachedPlanRebuildContext<'_>,
) -> Result<Ranges, PlanCacheRebuildError> {
    let mut keys: Vec<Vec<Datum>> = Vec::with_capacity(constants.rows.len());
    let mut batch_keys = BatchKeys::new(constants.kind, constants.rows.len());
    for row in &constants.rows {
        check_point_row(row, constants, plan_id)?;
        let mut key = Vec::with_capacity(row.len());
        for (part, field_type) in row.iter().zip(&constants.field_types) {
            key.push(point_key_part(part, field_type, constants, context)?);
        }
        if batch_keys.admits(&key) {
            keys.push(key);
        }
    }
    Ok(closed_point_ranges(keys))
}

/// Why a cached plan could not be rebuilt for an execute.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CachedPlanBindFailure {
    /// The rebuild reached a deferred expression (`NOW()`) and was given no
    /// statement to evaluate it in: the entry stays, and a bind with the
    /// executing statement rebuilds it.
    NeedsStatement,
    /// Go rejects an entry whose in-place rebuild fails.
    Rejected {
        /// Go `RebuildPlan4CachedPlan`'s `rebuildRange` error, which it
        /// reports as "skip plan-cache: plan rebuild failed, %s".
        rebuild_error: Option<String>,
        /// The reason Go's ranger passed to `SetSkipPlanCache` while
        /// rebuilding: the hit is refused and the replanned statement is not
        /// cached either.
        skip_plan_cache: Option<String>,
    },
}

impl CachedPlanBindFailure {
    /// The failure Go's `RebuildPlan4CachedPlan` reports for `error`.
    #[must_use]
    pub fn rebuild_failed(error: crate::plan_cache_rebuild::PlanCacheRebuildError) -> Self {
        match error {
            crate::plan_cache_rebuild::PlanCacheRebuildError::SkipPlanCache(reason) => {
                Self::Rejected {
                    rebuild_error: None,
                    skip_plan_cache: Some(reason),
                }
            }
            crate::plan_cache_rebuild::PlanCacheRebuildError::SkippedThenFailed {
                reason,
                error,
            } => Self::Rejected {
                rebuild_error: Some(error.to_string()),
                skip_plan_cache: Some(reason),
            },
            error => Self::Rejected {
                rebuild_error: Some(error.to_string()),
                skip_plan_cache: None,
            },
        }
    }

    /// The statement-binding failure, which carries no rebuild reason.
    #[must_use]
    pub const fn unbound() -> Self {
        Self::Rejected {
            rebuild_error: None,
            skip_plan_cache: None,
        }
    }

    /// What Go `RebuildPlan4CachedPlan` warns before `generateNewPlan`
    /// replans. The entry stays: a cacheable new plan replaces it under the
    /// same key, an uncacheable one leaves it for the next execute.
    pub fn warn(&self, ctx: &StmtContext) {
        let Self::Rejected {
            rebuild_error,
            skip_plan_cache,
        } = self
        else {
            return;
        };
        if let Some(reason) = skip_plan_cache {
            ctx.start_prepared_range_tracking();
            ctx.set_skip_plan_cache(reason.as_str());
        }
        if let Some(error) = rebuild_error {
            ctx.append_warning_parts(
                1105,
                &format!("skip plan-cache: plan rebuild failed, {error}"),
            );
        }
    }
}

/// One evaluation during a cached plan's rebuild. A bound parameter, a
/// literal and an integer cast to an integer type (`c_w_id = w_id AND
/// w_id = ?` leaves `c_w_id = CAST(? AS INT)`) have one value in every
/// statement, so a context-free probe rebuilds the same ranges the statement
/// would. Anything else -- a deferred `NOW()` or a function of a parameter
/// (`FROM_UNIXTIME(?)`, which reads the session time zone) -- is evaluated in
/// the executing statement,
/// and the probe reports `NeedsStatement` instead of building from a value
/// computed without it.
pub fn rebuild_evaluate(
    expression: &tidb_expr::expression::Expression,
    statement: Option<&StmtContext>,
    parameters: &crate::plan_cache_rebuild::CachedPlanRebuildContext<'_>,
    needs_statement: &std::sync::atomic::AtomicBool,
) -> Result<tidb_datatype::Datum, tidb_exprctx::EvalError> {
    if let Some(statement) = statement {
        return tidb_expr::eval_expression_once(expression, statement);
    }
    if parameters.determines(expression) {
        return tidb_expr::eval_expression_once(expression, parameters);
    }
    needs_statement.store(true, std::sync::atomic::Ordering::Relaxed);
    Err(tidb_exprctx::EvalError::Unsupported("the expression needs the executing statement"))
}

/// The context a cached plan's rebuild evaluates a deferred expression in:
/// Go re-evaluates `NOW()` and its kin under the executing statement's own
/// session context (clock, time zone, variables) with this execute's
/// parameters. Without a statement there is no clock to read.
pub fn deferred_rebuild_context(
    ctx: Option<&StmtContext>,
    values: &[tidb_datatype::Datum],
) -> Option<StmtContext> {
    ctx.map(|ctx| {
        ctx.clone()
            .with_prepared_params(std::sync::Arc::from(values))
    })
}
