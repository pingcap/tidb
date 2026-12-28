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


//! Go `ExplainInfo`, `ExplainNormalizedInfo` and `OperatorInfo` of the
//! physical operators (`pkg/planner/core/operator/physicalop`). A Go method
//! that renders both texts takes `normalized`, and so does its port.
//!
//! `EXPLAIN` shows the access object in a column of its own, so
//! [`OperatorExplainer::explain_info`] leaves it out; the normalized text
//! starts with it.

use std::borrow::Borrow;
use std::fmt::Write as _;

use tidb_expr::column::Column;
use tidb_expr::explain::{
    append_physical_column_text, append_physical_expression_text, redaction_mode, ExpressionTextStyle, RedactionMode,
};
use tidb_expr::expr_util::{
    explain_normalized_info, sorted_explain_expression_list_ignore_inlist, sorted_explain_normalized_expression_list,
    sorted_explain_normalized_scalar_func_list,
};
use tidb_expr::expression::{Expression, SharedScalarFunction};
use tidb_expr::schema::Schema;
use tidb_expression_aggregation::{AggFuncDesc, ByItems};
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_kv::store_type::StoreType;
use tidb_planner_core_access::AccessObject;
use tidb_planner_core_base::LogicalJoinType;
use tidb_planner_core_operator_logicalop::window::{BoundType, FrameBound, FrameType};
use tidb_planner_core_operator_physicalop::runtime_filter::RuntimeFilter;
use tidb_planner_core_operator_physicalop::{
    expand::PhysicalExpand, BasePhysicalPlan, BatchPointGetPlan, PhysicalHashJoin, PhysicalIndexJoin, PhysicalIndexScan,
    PhysicalMergeJoin, PhysicalPlan, PointGetPlan, PhysicalTableScan, PhysicalTopN, PhysicalWindow, RedactMode,
};
use tidb_proto::tipb::{self, columnar_index_info::Index as ColumnarIndex};
use tidb_ranger::types::Ranges;
use tidb_sessionctx::StmtContext;

use crate::flat_plan::physical_access;

/// What the operators' texts are rendered with; Go reads it off the session
/// each plan holds.
#[derive(Clone, Copy)]
pub(crate) struct OperatorExplainer<'a> {
    pub eval_ctx: &'a dyn tidb_exprctx::Columns,
    pub statement_context: &'a StmtContext,
    pub catalog: &'a SessionExtendedInfoSchema,
    /// Go `StmtCtx.IgnoreExplainIDSuffix`.
    pub ignore_explain_id_suffix: bool,
}

impl OperatorExplainer<'_> {
    /// Go `PhysicalPlan.ExplainInfo()` without the access object.
    pub fn explain_info(&self, plan: &PhysicalPlan) -> String {
        let mut out = String::new();
        match plan {
            PhysicalPlan::Selection(selection) => {
                out.push_str(&self.sorted_explain_expression_list(&selection.conditions, false));
                push_stream_count(&selection.base, &mut out);
            }
            PhysicalPlan::UnionScan(union_scan) => {
                out.push_str(&self.sorted_explain_expression_list(&union_scan.conditions, false));
            }
            PhysicalPlan::Projection(projection) => {
                self.explain_expression_list(&projection.exprs, projection.base.base.schema(), &mut out);
                push_stream_count(&projection.base, &mut out);
            }
            PhysicalPlan::HashJoin(join) => self.hash_join_explain_info(join, false, &mut out),
            // `PhysicalApply` embeds `PhysicalHashJoin`.
            PhysicalPlan::Apply(apply) => self.hash_join_explain_info(&apply.hash_join, false, &mut out),
            PhysicalPlan::MergeJoin(join) => self.merge_join_explain_info(join, false, &mut out),
            PhysicalPlan::IndexJoin(join) => self.index_join_explain_info_internal(join, false, &mut out),
            PhysicalPlan::IndexHashJoin(join) => {
                self.index_join_explain_info_internal(&join.physical_index_join, false, &mut out);
            }
            PhysicalPlan::HashAgg(agg) => {
                self.agg_explain_info(&agg.base, &agg.agg_funcs, &agg.group_by_items, false, &mut out);
            }
            PhysicalPlan::StreamAgg(agg) => {
                self.agg_explain_info(&agg.base, &agg.agg_funcs, &agg.group_by_items, false, &mut out);
            }
            PhysicalPlan::Sort(sort) => {
                self.explain_by_items(&sort.by_items, false, &mut out);
                push_stream_count(&sort.base, &mut out);
            }
            PhysicalPlan::TopN(topn) => self.topn_explain_info(topn, &mut out),
            PhysicalPlan::Limit(limit) => {
                return limit.explain_info(match self.eval_ctx.tidb_redact_log().as_str() {
                    "OFF" => RedactMode::Disable,
                    "MARKER" => RedactMode::Marker,
                    "ON" => RedactMode::Enable,
                    _ => RedactMode::Other,
                });
            }
            PhysicalPlan::Window(window) => self.window_explain_info(window, &mut out),
            PhysicalPlan::Expand(expand) => self.expand_explain_info(expand, &mut out),
            PhysicalPlan::TableScan(scan) => self.table_scan_operator_info(scan, false, &mut out),
            PhysicalPlan::IndexScan(scan) => self.index_scan_operator_info(scan, false, &mut out),
            PhysicalPlan::PointGet(point) => self.point_get_operator_info(point, false, &mut out),
            PhysicalPlan::BatchPointGet(batch) => self.batch_point_get_operator_info(batch, false, &mut out),
            PhysicalPlan::TableReader(reader) => {
                return reader.explain_info(self.ignore_explain_id_suffix, self.statement_context.mpp_version());
            }
            PhysicalPlan::IndexReader(reader) => {
                out.push_str("index:");
                if let Some(index_plan) = &reader.index_plan {
                    self.push_explain_id(index_plan, false, &mut out);
                }
            }
            // The children can be inferred by the relation symbol.
            PhysicalPlan::IndexLookUpReader(reader) => {
                if let Some(limit) = &reader.pushed_limit {
                    let _ = write!(out, "limit embedded(offset:{}, count:{})", limit.offset, limit.count);
                }
            }
            PhysicalPlan::LocalIndexLookUp(lookup) => {
                let _ = write!(out, "index handle offsets:{:?}", lookup.index_handle_offsets);
            }
            PhysicalPlan::IndexMergeReader(reader) => {
                out.push_str(if reader.is_intersection_type { "type: intersection" } else { "type: union" });
                if let Some(limit) = &reader.pushed_limit {
                    let _ = write!(out, ", limit embedded(offset:{}, count:{})", limit.offset, limit.count);
                }
            }
            PhysicalPlan::MemTable(scan) => {
                if let Some(extractor) = crate::memtable_predicate_extractor::extractor_of(scan) {
                    let session = MemTableExplainSession { eval_ctx: self.eval_ctx };
                    return extractor.explain_info(scan.table.read().name.original(), &session);
                }
            }
            PhysicalPlan::TableDual(dual) => return dual.explain_info(),
            PhysicalPlan::CTE(cte) => return cte.operator_info(),
            PhysicalPlan::CTEStorage(_) => {
                out.push_str(tidb_planner_core_operator_physicalop::PhysicalCTEStorage::explain_info());
            }
            PhysicalPlan::CTETable(table) => return table.explain_info(),
            PhysicalPlan::Lock(lock) => return lock.explain_info(),
            PhysicalPlan::Sequence(_) => {
                out.push_str(tidb_planner_core_operator_physicalop::PhysicalSequence::explain_info());
            }
            PhysicalPlan::ExchangeSender(sender) => {
                return sender.explain_info(self.eval_ctx, self.ignore_explain_id_suffix);
            }
            PhysicalPlan::ExchangeReceiver(receiver) => return receiver.explain_info(),
            PhysicalPlan::Shuffle(shuffle) => {
                return shuffle
                    .explain_info(self.ignore_explain_id_suffix)
                    .unwrap_or_else(|error| format!("{error:?}"));
            }
            // Go's INSERT, UPDATE and DELETE are no physical plans; what
            // EXPLAIN shows for one is decided where it is planned.
            PhysicalPlan::Dml(root) => return root.explain_info.clone().unwrap_or_else(|| "N/A".to_owned()),
            // The base `ExplainInfo`: empty.
            PhysicalPlan::TableSample(_)
            | PhysicalPlan::CTESink(_)
            | PhysicalPlan::CTESource(_)
            | PhysicalPlan::CalcFoundRows(_)
            | PhysicalPlan::MaxOneRow(_)
            | PhysicalPlan::ShuffleReceiver(_)
            | PhysicalPlan::NominalSort(_)
            | PhysicalPlan::Show(_)
            | PhysicalPlan::ShowDDLJobs(_)
            | PhysicalPlan::UnionAll(_) => {}
        }
        out
    }

    /// Go `PhysicalPlan.ExplainNormalizedInfo()`: constants as `?`, no ranges
    /// and no statistics, children by plan type. An operator that is not
    /// listed inherits the empty base method.
    pub fn explain_normalized_info(&self, plan: &PhysicalPlan, out: &mut String) {
        match plan {
            PhysicalPlan::Selection(selection) => {
                out.push_str(&self.explain_normalized_expression_list(&selection.conditions));
            }
            PhysicalPlan::Projection(projection) => {
                out.push_str(&self.explain_normalized_expression_list(&projection.exprs));
            }
            PhysicalPlan::TopN(topn) => self.topn_explain_normalized_info(topn, out),
            PhysicalPlan::HashAgg(agg) => {
                self.agg_explain_info(&agg.base, &agg.agg_funcs, &agg.group_by_items, true, out);
            }
            PhysicalPlan::StreamAgg(agg) => {
                self.agg_explain_info(&agg.base, &agg.agg_funcs, &agg.group_by_items, true, out);
            }
            PhysicalPlan::HashJoin(join) => self.hash_join_explain_info(join, true, out),
            PhysicalPlan::Apply(apply) => self.hash_join_explain_info(&apply.hash_join, true, out),
            PhysicalPlan::MergeJoin(join) => self.merge_join_explain_info(join, true, out),
            PhysicalPlan::IndexJoin(join) => self.index_join_explain_info_internal(join, true, out),
            PhysicalPlan::IndexHashJoin(join) => {
                self.index_join_explain_info_internal(&join.physical_index_join, true, out);
            }
            PhysicalPlan::IndexReader(reader) => {
                out.push_str("index:");
                if let Some(index_plan) = &reader.index_plan {
                    out.push_str(index_plan.tp());
                }
            }
            PhysicalPlan::TableScan(scan) => {
                self.push_normalized_access_object(plan, out);
                out.push_str(", ");
                self.table_scan_operator_info(scan, true, out);
            }
            PhysicalPlan::IndexScan(scan) => {
                self.push_normalized_access_object(plan, out);
                out.push_str(", ");
                self.index_scan_operator_info(scan, true, out);
            }
            PhysicalPlan::PointGet(point) => {
                self.push_normalized_access_object(plan, out);
                let end = out.len();
                out.push_str(", ");
                self.point_get_operator_info(point, true, out);
                if out.len() == end + 2 {
                    out.truncate(end);
                }
            }
            PhysicalPlan::BatchPointGet(batch) => {
                self.push_normalized_access_object(plan, out);
                out.push_str(", ");
                self.batch_point_get_operator_info(batch, true, out);
            }
            _ => {}
        }
    }

    /// `p.AccessObject().NormalizedString()`.
    fn push_normalized_access_object(&self, plan: &PhysicalPlan, out: &mut String) {
        if let Some(mut object) = physical_access(plan, self.catalog, self.statement_context.hypo_indexes()) {
            // Go names a point read's partition from `PartitionIdx(s)`,
            // which execution sets: a digest never has it.
            if let (PhysicalPlan::PointGet(_) | PhysicalPlan::BatchPointGet(_), AccessObject::Scan(scan)) =
                (plan, &mut object)
            {
                scan.partitions.clear();
            }
            object.append_normalized(out);
        }
    }

    fn redaction_mode(&self) -> RedactionMode {
        redaction_mode(&self.eval_ctx.tidb_redact_log_ref())
    }

    /// Go `Expression.ExplainInfo(ctx)`.
    fn push_expression(&self, expression: &Expression, out: &mut String) {
        let _ = append_physical_expression_text(self.eval_ctx, expression, ExpressionTextStyle::Explain, out);
    }

    /// Go `Expression.StringWithCtx(ctx, redact)`.
    fn push_string(&self, expression: &Expression, redact: RedactionMode, out: &mut String) {
        let _ = append_physical_expression_text(self.eval_ctx, expression, ExpressionTextStyle::StringWithCtx(redact), out);
    }

    /// Go `Column.ColumnExplainInfo(ctx, normalized)`.
    fn column_explain_info(&self, column: &Column, normalized: bool, out: &mut String) {
        if !normalized {
            let _ = append_physical_column_text(self.eval_ctx, column, out);
        } else if column.orig_name.is_empty() {
            out.push('?');
        } else {
            out.push_str(&column.orig_name);
        }
    }

    /// Go `Plan.TP()` when normalized, else `Plan.ExplainID()`.
    fn push_explain_id(&self, plan: &PhysicalPlan, normalized: bool, out: &mut String) {
        if normalized {
            out.push_str(plan.tp());
        } else {
            out.push_str(&plan.explain_id(self.ignore_explain_id_suffix));
        }
    }

    /// Go `expression.ExplainColumnList`.
    fn explain_column_list(&self, columns: &[Column], out: &mut String) {
        push_separated(out, columns, ", ", |column, out| self.column_explain_info(column, false, out));
    }

    /// Go `expression.SortedExplainExpressionList`, and
    /// `SortedExplainNormalizedExpressionList` when normalized.
    fn sorted_explain_expression_list(&self, expressions: &[Expression], normalized: bool) -> String {
        if normalized {
            return sorted_explain_normalized_expression_list(expressions);
        }
        let mut rendered = expressions
            .iter()
            .map(|expression| {
                let mut text = String::new();
                self.push_expression(expression, &mut text);
                text
            })
            .collect::<Vec<_>>();
        rendered.sort();
        rendered.join(", ")
    }

    /// Go `PhysicalSelection.ExplainNormalizedInfo` and
    /// `PhysicalProjection.ExplainNormalizedInfo`: IN lists collapse under
    /// `tidb_ignore_inlist_plan_digest`.
    fn explain_normalized_expression_list(&self, expressions: &[Expression]) -> String {
        if self.statement_context.ignore_inlist_plan_digest() {
            sorted_explain_expression_list_ignore_inlist(expressions)
        } else {
            sorted_explain_normalized_expression_list(expressions)
        }
    }

    /// `[a b]`: each expression through `StringWithCtx(ctx, PlanRedactLog())`,
    /// in the plan's order.
    fn push_bracketed<E: Borrow<Expression>>(&self, expressions: impl IntoIterator<Item = E>, out: &mut String) {
        let redact = self.redaction_mode();
        out.push('[');
        push_separated(out, expressions, " ", |expression, out| self.push_string(expression.borrow(), redact, out));
        out.push(']');
    }

    /// Go `expression.ExplainExpressionList`: every expression with its
    /// output column, `expr->col`, but a column that is its own output once.
    pub fn explain_expression_list(&self, expressions: &[Expression], schema: Option<&Schema>, out: &mut String) {
        let redact = self.redaction_mode();
        out.reserve(16 * expressions.len());
        let columns = schema.map_or(&[][..], |schema| &schema.columns);
        for (index, expression) in expressions.iter().enumerate() {
            if index != 0 {
                out.push_str(", ");
            }
            let start = out.len();
            self.push_string(expression, redact, out);
            let Some(output) = columns.get(index) else {
                continue;
            };
            let expression_end = out.len();
            out.push_str("->");
            let output_start = out.len();
            self.column_explain_info(output, false, out);
            if matches!(expression, Expression::Column(_) | Expression::CorrelatedColumn(_))
                && out[start..expression_end] == out[output_start..]
            {
                out.truncate(expression_end);
            }
        }
    }

    /// Go `util.ExplainByItems`, and `explainNormalizedByItems` when
    /// normalized.
    fn explain_by_items(&self, items: &[ByItems], normalized: bool, out: &mut String) {
        push_separated(out, items, ", ", |item, out| {
            if normalized {
                out.push_str(&explain_normalized_info(&item.expr));
            } else {
                self.push_expression(&item.expr, out);
            }
            if item.desc {
                out.push_str(":desc");
            }
        });
    }

    /// Go `property.ExplainPartitionBy`.
    fn explain_partition_by<'c>(
        &self,
        partition_by: impl ExactSizeIterator<Item = &'c Column>,
        normalized: bool,
        out: &mut String,
    ) {
        if partition_by.len() != 0 {
            out.push_str("partition by ");
            push_separated(out, partition_by, ", ", |column, out| self.column_explain_info(column, normalized, out));
        }
    }

    /// Go `explainJoinLeftSide`.
    fn explain_join_left_side(
        &self,
        join_type: LogicalJoinType,
        left_side: Option<&PhysicalPlan>,
        normalized: bool,
        out: &mut String,
    ) {
        if let Some(left_side) = left_side.filter(|_| join_type != LogicalJoinType::Inner) {
            out.push_str(", left side:");
            self.push_explain_id(left_side, normalized, out);
        }
    }

    /// `, <label>:<conditions>` of a join, through
    /// [`Self::sorted_explain_expression_list`]; nothing without conditions.
    fn push_join_conditions(&self, label: &str, conditions: &[Expression], normalized: bool, out: &mut String) {
        if !conditions.is_empty() {
            let _ = write!(out, ", {label}:{}", self.sorted_explain_expression_list(conditions, normalized));
        }
    }

    /// Go `PhysicalHashJoin.explainInfo`.
    fn hash_join_explain_info(&self, join: &PhysicalHashJoin, normalized: bool, out: &mut String) {
        if join.equal_conditions.is_empty() {
            out.push_str(if join.na_equal_conditions.is_empty() { "CARTESIAN " } else { "Null-aware " });
        }
        out.push_str(join.join_type.string());
        self.explain_join_left_side(join.join_type, join.base.children().first(), normalized, out);
        self.push_equal_conditions(&join.equal_conditions, normalized, out);
        self.push_equal_conditions(&join.na_equal_conditions, normalized, out);
        if normalized {
            self.push_join_conditions("left cond", &join.left_conditions, true, out);
        } else if !join.left_conditions.is_empty() {
            out.push_str(", left cond:");
            self.push_bracketed(join.left_conditions.iter(), out);
        }
        self.push_join_conditions("right cond", &join.right_conditions, normalized, out);
        self.push_join_conditions("other cond", &join.other_conditions, normalized, out);
        push_stream_count(&join.base, out);
        self.push_runtime_filters(&join.runtime_filter_list, true, out);
    }

    /// The `equal:` part of a hash join: the conditions as the statement
    /// wrote them.
    fn push_equal_conditions(&self, conditions: &[SharedScalarFunction], normalized: bool, out: &mut String) {
        if conditions.is_empty() {
            return;
        }
        out.push_str(", equal:");
        if normalized {
            out.push_str(&sorted_explain_normalized_scalar_func_list(conditions));
        } else {
            self.push_bracketed(conditions.iter().cloned().map(Expression::ScalarFunction), out);
        }
    }

    /// Go `PhysicalMergeJoin.explainInfo`.
    fn merge_join_explain_info(&self, join: &PhysicalMergeJoin, normalized: bool, out: &mut String) {
        out.push_str(join.join_type.string());
        self.explain_join_left_side(join.join_type, join.base.children().first(), normalized, out);
        self.push_join_keys("left key", &join.left_join_keys, out);
        self.push_join_keys("right key", &join.right_join_keys, out);
        self.push_join_conditions("left cond", &join.left_conditions, normalized, out);
        self.push_join_conditions("right cond", &join.right_conditions, normalized, out);
        self.push_join_conditions("other cond", &join.other_conditions, normalized, out);
    }

    /// `, <label>:<keys>`, the same text also when normalized.
    fn push_join_keys(&self, label: &str, keys: &[Column], out: &mut String) {
        if !keys.is_empty() {
            let _ = write!(out, ", {label}:");
            self.explain_column_list(keys, out);
        }
    }

    /// Go `PhysicalIndexJoin.ExplainInfoInternal`.
    fn index_join_explain_info_internal(&self, join: &PhysicalIndexJoin, normalized: bool, out: &mut String) {
        out.push_str(join.join_type.string());
        if let Some(inner) = join.base.children().get(join.inner_child_idx) {
            out.push_str(", inner:");
            self.push_explain_id(inner, normalized, out);
        }
        self.explain_join_left_side(join.join_type, join.base.children().first(), normalized, out);
        self.push_join_keys("outer key", &join.outer_join_keys, out);
        self.push_join_keys("inner key", &join.inner_join_keys, out);
        if !join.outer_hash_keys.is_empty() {
            let mut equal = join
                .outer_hash_keys
                .iter()
                .zip(&join.inner_hash_keys)
                .enumerate()
                .map(|(index, (outer, inner))| {
                    let null_eq = join.is_null_eq.get(index).copied().unwrap_or(false);
                    let mut text = String::from(if null_eq { "nulleq(" } else { "eq(" });
                    self.column_explain_info(outer, normalized, &mut text);
                    text.push_str(", ");
                    self.column_explain_info(inner, normalized, &mut text);
                    text.push(')');
                    text
                })
                .collect::<Vec<_>>();
            equal.sort();
            let _ = write!(out, ", equal cond:{}", equal.join(", "));
        }
        self.push_join_conditions("left cond", &join.left_conditions, normalized, out);
        self.push_join_conditions("right cond", &join.right_conditions, normalized, out);
        self.push_join_conditions("other cond", &join.other_conditions, normalized, out);
    }

    /// Go `BasePhysicalAgg.explainInfo`. An aggregate without functions
    /// keeps the separator after its GROUP BY items.
    fn agg_explain_info(
        &self,
        base: &BasePhysicalPlan,
        agg_funcs: &[AggFuncDesc],
        group_by_items: &[Expression],
        normalized: bool,
        out: &mut String,
    ) {
        if !group_by_items.is_empty() {
            let _ = write!(out, "group by:{}, ", self.sorted_explain_expression_list(group_by_items, normalized));
        }
        let columns = base.base.schema().map_or(&[][..], |schema| &schema.columns);
        for (index, agg_func) in agg_funcs.iter().enumerate() {
            if index != 0 {
                out.push_str(", ");
            }
            out.push_str("funcs:");
            out.push_str(&tidb_expression_aggregation::explain_agg_func(self.eval_ctx, agg_func, normalized));
            out.push_str("->");
            if let Some(column) = columns.get(index) {
                self.column_explain_info(column, normalized, out);
            }
        }
        push_stream_count(base, out);
    }

    /// The part `PhysicalTopN.ExplainInfo` and `ExplainNormalizedInfo` share:
    /// `order by` only separates the items from a partition.
    fn topn_explain_order(&self, topn: &PhysicalTopN, normalized: bool, out: &mut String) {
        if !topn.partition_by.is_empty() {
            self.explain_partition_by(topn.partition_by.iter().map(|item| &item.col), normalized, out);
            out.push(' ');
            if !topn.by_items.is_empty() {
                out.push_str("order by ");
            }
        }
        self.explain_by_items(&topn.by_items, normalized, out);
    }

    /// Go `PhysicalTopN.ExplainNormalizedInfo`.
    fn topn_explain_normalized_info(&self, topn: &PhysicalTopN, out: &mut String) {
        self.topn_explain_order(topn, true, out);
    }

    /// Go `PhysicalTopN.ExplainInfo`.
    fn topn_explain_info(&self, topn: &PhysicalTopN, out: &mut String) {
        self.topn_explain_order(topn, false, out);
        // Go switches on `PlanRedactLog()`; another value prints nothing.
        let (open, close) = match &*self.eval_ctx.tidb_redact_log_ref() {
            "OFF" => ("", ""),
            "MARKER" => ("‹", "›"),
            "ON" => {
                out.push_str(", offset:?, count:?");
                if topn.prefix_col.is_some() {
                    out.push_str(", prefix_col:?, prefix_len:?");
                }
                return;
            }
            _ => return,
        };
        let _ = write!(out, ", offset:{open}{}{close}, count:{open}{}{close}", topn.offset, topn.count);
        if let Some(prefix_col) = topn.prefix_col {
            let _ = write!(out, ", prefix_col:{open}");
            let columns = topn.base.base.schema().map_or(&[][..], |schema| &schema.columns);
            match columns.iter().find(|column| column.unique_id == prefix_col) {
                Some(column) => self.column_explain_info(column, false, out),
                None => out.push('?'),
            }
            let _ = write!(out, "{close}, prefix_len:{open}{}{close}", topn.prefix_len);
        }
    }

    /// Go `PhysicalWindow.ExplainInfo`.
    fn window_explain_info(&self, window: &PhysicalWindow, out: &mut String) {
        self.format_window_func_descs(window, out);
        out.push_str(" over(");
        let start = out.len();
        self.explain_partition_by(window.partition_by.iter().map(|item| &item.col), false, out);
        if !window.order_by.is_empty() {
            if out.len() != start {
                out.push(' ');
            }
            out.push_str("order by ");
            push_separated(out, &window.order_by, ", ", |item, out| {
                self.column_explain_info(&item.col, false, out);
                if item.desc {
                    out.push_str(" desc");
                }
            });
        }
        if let Some(frame) = &window.frame {
            if out.len() != start {
                out.push(' ');
            }
            out.push_str(match frame.frame_type {
                FrameType::Rows => "rows",
                FrameType::Ranges => "range",
                FrameType::Groups => "groups",
            });
            out.push_str(" between ");
            self.format_frame_bound(frame.start.as_ref(), out);
            out.push_str(" and ");
            self.format_frame_bound(frame.end.as_ref(), out);
        }
        out.push(')');
        push_stream_count(&window.base, out);
    }

    /// Go `FormatWindowFuncDescs`: each function with its output, the last
    /// columns of the schema. Go prints the arguments without redaction; see
    /// `docs/differences-from-go.md`.
    fn format_window_func_descs(&self, window: &PhysicalWindow, out: &mut String) {
        let redact = self.redaction_mode();
        let columns = window.base.base.schema().map_or(&[][..], |schema| &schema.columns);
        let outputs = &columns[columns.len().saturating_sub(window.window_func_descs.len())..];
        for (index, desc) in window.window_func_descs.iter().enumerate() {
            if index != 0 {
                out.push_str(", ");
            }
            let _ = write!(out, "{}(", desc.base.name);
            push_separated(out, &desc.base.args, ", ", |arg, out| self.push_string(arg, redact, out));
            out.push_str(")->");
            if let Some(output) = outputs.get(index) {
                self.column_explain_info(output, false, out);
            }
        }
    }

    /// Go `PhysicalWindow.formatFrameBound`: a RANGE bound prints the operand
    /// of its calculation, a ROWS bound its row count.
    fn format_frame_bound(&self, bound: Option<&FrameBound>, out: &mut String) {
        let Some(bound) = bound else {
            return;
        };
        if bound.bound_type == BoundType::CurrentRow {
            out.push_str("current row");
            return;
        }
        if bound.unbounded {
            out.push_str("unbounded");
        } else if let Some(calc) = bound.calc_funcs.first() {
            if let Expression::ScalarFunction(function) = calc {
                match (function.func_name.lowercase(), function.get_args()) {
                    // For `interval '2:30' minute_second`.
                    ("date_add" | "date_sub", [_, value, unit, ..]) => {
                        out.push_str("interval ");
                        self.push_expression(value, out);
                        out.push(' ');
                        self.push_expression(unit, out);
                    }
                    // For `1 preceding` of range frame.
                    ("plus" | "minus", [_, value, ..]) => self.push_expression(value, out),
                    _ => {}
                }
            }
        } else {
            // Go switches on `PlanRedactLog()`; another value prints nothing.
            let _ = match &*self.eval_ctx.tidb_redact_log_ref() {
                "OFF" => write!(out, "{}", bound.num),
                "MARKER" => write!(out, "‹{}›", bound.num),
                "ON" => write!(out, "?"),
                _ => Ok(()),
            };
        }
        out.push_str(if bound.bound_type == BoundType::Preceding { " preceding" } else { " following" });
    }

    /// Go `PhysicalExpand.ExplainInfo`.
    fn expand_explain_info(&self, expand: &PhysicalExpand, out: &mut String) {
        if !expand.level_exprs.is_empty() {
            self.expand_explain_info_v2(expand, out);
            return;
        }
        let _ = write!(out, "group set num:{}", expand.grouping_sets.len());
        if let Some(grouping_id_col) = &expand.grouping_id_col {
            out.push_str(", groupingID:");
            self.column_explain_info(grouping_id_col, false, out);
            out.push_str(", ");
        }
        out.push_str(&expand.grouping_sets.string_with_ctx(self.eval_ctx, RedactionMode::Disabled));
    }

    /// Go `PhysicalExpand.explainInfoV2`.
    fn expand_explain_info_v2(&self, expand: &PhysicalExpand, out: &mut String) {
        let schema = expand.base.base.schema();
        out.push_str("level-projection:");
        push_separated(out, &expand.level_exprs, ",", |level, out| {
            out.push('[');
            self.explain_expression_list(level, schema, out);
            out.push(']');
        });
        out.push_str("; schema: [");
        let columns = schema.map_or(&[][..], |schema| &schema.columns);
        push_separated(out, columns, ",", |column, out| self.column_explain_info(column, false, out));
        out.push(']');
    }

    /// The range part Go's `PhysicalTableScan.OperatorInfo` and
    /// `PhysicalIndexScan.OperatorInfo` begin with.
    fn push_scan_ranges(&self, scan: ScanRanges<'_>, normalized: bool, out: &mut String) {
        if !scan.range_info.is_empty() {
            if !normalized {
                let _ = write!(out, "range: decided by {}, ", scan.range_info);
            }
        } else if scan.have_cor_col {
            out.push_str("range: decided by ");
            if normalized {
                out.push_str(&sorted_explain_normalized_expression_list(scan.access_condition));
            } else {
                self.push_bracketed(scan.access_condition, out);
            }
            out.push_str(", ");
        } else if !scan.ranges.is_empty() {
            if normalized {
                out.push_str("range:[?,?], ");
            } else if !scan.is_full_scan {
                let redact = self.eval_ctx.tidb_redact_log_ref();
                out.push_str("range:");
                for range in scan.ranges.iter() {
                    out.push_str(&range.redact(&redact));
                    out.push_str(", ");
                }
            }
        }
    }

    /// The statistics part of both scans' `OperatorInfo`.
    fn push_scan_statistics(
        &self,
        used_stats: Option<&tidb_stmtctx::used_stats::SharedUsedStatsInfo>,
        physical_table_id: i64,
        base: &BasePhysicalPlan,
        out: &mut String,
    ) {
        let text = match used_stats {
            Some(used_stats) => format_used_stats_for_explain(used_stats, physical_table_id, self.catalog),
            None if base.base.stats_info().is_none_or(|stats| stats.stats_version() == tidb_stats::PSEUDO_VERSION) => {
                "stats:pseudo".to_owned()
            }
            None => String::new(),
        };
        if !text.is_empty() {
            out.push_str(", ");
            out.push_str(&text);
        }
    }

    /// Go `PhysicalTableScan.OperatorInfo`: nothing for a cluster table.
    fn table_scan_operator_info(&self, scan: &PhysicalTableScan, normalized: bool, out: &mut String) {
        if scan.store_type == StoreType::TiDb {
            return;
        }
        let ranges = ScanRanges {
            range_info: &scan.range_info,
            access_condition: &scan.access_condition,
            have_cor_col: scan.have_cor_col(),
            ranges: &scan.ranges,
            is_full_scan: scan.is_full_scan(),
        };
        self.push_scan_ranges(ranges, normalized, out);
        // Go also asks for `EnableLateMaterialization` and a filter; only
        // such a plan has a late materialization filter.
        if scan.store_type == StoreType::TiFlash && !scan.late_materialization_filter_condition.is_empty() {
            let filter = self.sorted_explain_expression_list(&scan.late_materialization_filter_condition, normalized);
            let _ = write!(out, "pushed down filter:{filter}, ");
        }
        push_keep_order(scan.keep_order, scan.desc, scan.skip_scan.then_some(scan.skip_scan_prefix_column_count), out);
        if !normalized {
            self.push_scan_statistics(scan.used_stats_info.as_ref(), scan.physical_table_id, &scan.base, out);
        }
        if scan.store_type == StoreType::TiFlash
            && scan.table.as_ref().is_some_and(|table| table.read().get_partition_info().is_some())
            && scan.is_mpp_or_batch_cop
            && !self.statement_context.static_partition_prune()
        {
            out.push_str(", PartitionTableScan:true");
        }
        self.push_runtime_filters(&scan.runtime_filter_list, false, out);
        self.explain_columnar_indexes(scan, normalized, out);
    }

    /// Go `PhysicalIndexScan.OperatorInfo`.
    fn index_scan_operator_info(&self, scan: &PhysicalIndexScan, normalized: bool, out: &mut String) {
        let ranges = ScanRanges {
            range_info: &scan.range_info,
            access_condition: &scan.access_condition,
            have_cor_col: scan.have_cor_col(),
            ranges: &scan.ranges,
            is_full_scan: scan.is_full_scan(),
        };
        self.push_scan_ranges(ranges, normalized, out);
        push_keep_order(scan.keep_order, scan.desc, scan.skip_scan.then_some(scan.skip_scan_prefix_column_count), out);
        if !normalized {
            self.push_scan_statistics(scan.used_stats_info.as_ref(), scan.physical_table_id, &scan.base, out);
        }
    }

    /// Go's `, runtime filter:` part of a hash join's and a table scan's text.
    fn push_runtime_filters(&self, filters: &[RuntimeFilter], is_build_node: bool, out: &mut String) {
        if filters.is_empty() {
            return;
        }
        out.push_str(", runtime filter:");
        push_separated(out, filters, ", ", |filter, out| {
            out.push_str(&filter.explain_info(is_build_node, |column| {
                let mut text = String::new();
                self.column_explain_info(column, false, &mut text);
                text
            }));
        });
    }

    /// Go `PhysicalTableScan.explainColumnarIndexes`.
    fn explain_columnar_indexes(&self, scan: &PhysicalTableScan, normalized: bool, out: &mut String) {
        let (mut ann_indexes, mut inverted_indexes, mut fts_indexes) = (Vec::new(), Vec::new(), Vec::new());
        for idx in &scan.used_columnar_indexes {
            match &idx.query_info.index {
                Some(ColumnarIndex::AnnQueryInfo(ann)) => ann_indexes.push(self.explain_ann_index(scan, ann, normalized)),
                Some(ColumnarIndex::FtsQueryInfo(fts)) => {
                    fts_indexes.push(self.explain_full_text_index(scan, fts, normalized));
                }
                _ => {}
            }
            if idx.query_info.index_type() == tipb::ColumnarIndexType::TypeInverted {
                inverted_indexes.push(idx.index_info.read().name.lowercase().to_owned());
            }
        }
        for (label, indexes) in
            [("annIndex", ann_indexes), ("invertedindex", inverted_indexes), ("ftsIndex", fts_indexes)]
        {
            if !indexes.is_empty() {
                let _ = write!(out, ", {label}:{}", indexes.join(", "));
            }
        }
    }

    /// Go `PhysicalTableScan.explainANNIndex`.
    fn explain_ann_index(&self, scan: &PhysicalTableScan, ann: &tipb::AnnQueryInfo, normalized: bool) -> String {
        let mut buffer = String::with_capacity(256);
        let _ = write!(buffer, "{}({}..", ann.distance_metric().as_str_name(), ann.column_name());
        match tidb_datatype::deserialize_vector_float32(ann.ref_vec_f32()) {
            Ok((vector, _)) if !normalized => buffer.push_str(&vector.truncated_string()),
            _ => buffer.push_str("[?]"),
        }
        buffer.push_str(", limit:");
        if normalized {
            buffer.push('?');
        } else {
            let _ = write!(buffer, "{}", ann.top_k());
        }
        buffer.push(')');
        if ann.enable_distance_proj() {
            buffer.push_str("->");
            if let Some(column) = scan.base.base.schema().and_then(|schema| schema.columns.last()) {
                self.column_explain_info(column, false, &mut buffer);
            }
        }
        buffer
    }

    /// Go `PhysicalTableScan.explainFullTextIndex`.
    fn explain_full_text_index(&self, scan: &PhysicalTableScan, fts: &tipb::FtsQueryInfo, normalized: bool) -> String {
        let mut buffer = String::with_capacity(128);
        if let Some(top_k) = fts.top_k.filter(|top_k| *top_k < u32::MAX) {
            if normalized {
                buffer.push_str("topK ");
            } else {
                let _ = write!(buffer, "top{top_k} ");
            }
        }
        if normalized {
            buffer.push('?');
        } else {
            tidb_redact::write_redact(&mut buffer, fts.query_text(), &self.eval_ctx.tidb_redact_log_ref());
        }
        if !fts.column_names.is_empty() {
            let _ = write!(buffer, " IN {}", fts.column_names.join(", "));
        }
        let score = scan.base.base.schema().and_then(|schema| schema.columns.last()).filter(|column| {
            fts.query_type() == tipb::FtsQueryType::WithScore
                && column.id == tidb_model::column::VIRTUAL_COL_FTS_SCORE_ID
        });
        if let Some(score) = score {
            buffer.push_str("->");
            self.column_explain_info(score, false, &mut buffer);
        }
        buffer
    }

    /// Whether a point read of `table_id` without an index reads by a common
    /// handle, which Go's plan names as an index.
    fn reads_common_handle(&self, table_id: i64) -> bool {
        self.catalog.physical_kv_table_by_id(table_id).is_some_and(|table| !table.common_handle_offsets().is_empty())
    }

    /// Go `PointGetPlan.OperatorInfo`.
    fn point_get_operator_info(&self, point: &PointGetPlan, normalized: bool, out: &mut String) {
        let handle =
            point.ranges.first().filter(|_| point.index_id.is_none() && !self.reads_common_handle(point.table_id));
        if let Some(handle) = handle {
            out.push_str("handle:");
            self.push_handle(handle, normalized, out);
        }
        if point.lock {
            out.push_str(if handle.is_some() { ", lock" } else { "lock" });
        }
    }

    /// Go `BatchPointGetPlan.OperatorInfo`.
    fn batch_point_get_operator_info(&self, batch: &BatchPointGetPlan, normalized: bool, out: &mut String) {
        if batch.index_id.is_none() && !self.reads_common_handle(batch.table_id) {
            if normalized {
                out.push_str("handle:?, ");
            } else {
                out.push_str("handle:[");
                push_separated(out, batch.ranges.iter(), " ", |handle, out| self.push_handle(handle, false, out));
                out.push_str("], ");
            }
        }
        let _ = write!(out, "keep order:{}, desc:{}", batch.keep_order, batch.desc);
        if batch.lock {
            out.push_str(", lock");
        }
    }

    /// The integer handle a point read's range holds.
    fn push_handle(&self, range: &tidb_ranger::types::Range, normalized: bool, out: &mut String) {
        if normalized {
            out.push('?');
            return;
        }
        let handle = range.low_val.first().and_then(|value| value.sql_string().ok()).unwrap_or_default();
        tidb_redact::write_redact(out, &handle, &self.eval_ctx.tidb_redact_log_ref());
    }
}

/// What a scan reads, as both scans' `OperatorInfo` ask for it.
struct ScanRanges<'a> {
    range_info: &'a str,
    access_condition: &'a [Expression],
    have_cor_col: bool,
    ranges: &'a Ranges,
    is_full_scan: bool,
}

fn push_separated<T>(
    out: &mut String,
    items: impl IntoIterator<Item = T>,
    separator: &str,
    mut push: impl FnMut(T, &mut String),
) {
    for (index, item) in items.into_iter().enumerate() {
        if index != 0 {
            out.push_str(separator);
        }
        push(item, out);
    }
}

/// `, stream_count: <n>` of an operator under a fine-grained shuffle.
fn push_stream_count(base: &BasePhysicalPlan, out: &mut String) {
    if base.tiflash_fine_grained_shuffle_stream_count > 0 {
        let _ = write!(out, ", stream_count: {}", base.tiflash_fine_grained_shuffle_stream_count);
    }
}

/// The order part of both scans' `OperatorInfo`.
fn push_keep_order(keep_order: bool, desc: bool, skip_scan_prefix_column_count: Option<usize>, out: &mut String) {
    out.push_str(if keep_order { "keep order:true" } else { "keep order:false" });
    if desc {
        out.push_str(", desc");
    }
    if let Some(count) = skip_scan_prefix_column_count {
        let _ = write!(out, ", skip scan:true, prefix column count:{count}");
    }
}

/// Go `UsedStatsInfoForTable.FormatForExplain`, whose `FindColumnNameByID`
/// and `FindIndexNameByID` read the lower-cased names off the table: nothing
/// when every statistic the statement used is fully loaded.
fn format_used_stats_for_explain(
    used_stats: &tidb_stmtctx::used_stats::SharedUsedStatsInfo,
    physical_table_id: i64,
    catalog: &SessionExtendedInfoSchema,
) -> String {
    let table = catalog.physical_kv_table_by_id(physical_table_id);
    let column_name = |id: i64| {
        table.as_ref()?.columns().iter().find_map(|column| {
            let column = column.read();
            (column.id == id).then(|| std::borrow::Cow::Owned(column.name.lowercase().to_owned()))
        })
    };
    let index_name = |id: i64| {
        table.as_ref()?.indexes().iter().find_map(|index| {
            let index = index.read();
            (index.id == id).then(|| std::borrow::Cow::Owned(index.name.lowercase().to_owned()))
        })
    };
    used_stats
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .format_for_explain_with(&column_name, &index_name)
}

/// The session facts a memory-table extractor's `ExplainInfo` reads.
struct MemTableExplainSession<'a> {
    eval_ctx: &'a dyn tidb_exprctx::Columns,
}

impl MemTableExplainSession<'_> {
    fn sysvar_int(&self, name: &str, default: i64) -> i64 {
        self.eval_ctx
            .sysvar(None, name)
            .and_then(|value| value.sql_string().ok())
            .and_then(|value| value.parse().ok())
            .unwrap_or(default)
    }
}

impl crate::memtable_predicate_extractor::MemTableExplainEnv for MemTableExplainSession<'_> {
    fn time_zone(&self) -> tidb_datatype::SessionTimeZone {
        self.eval_ctx.time_zone()
    }

    fn slow_query_file(&self) -> String {
        // Go's `SessionVars.SlowQueryFile` starts as the configured
        // `log.slow-query-file`, `tidb-slow.log` by default.
        self.eval_ctx
            .sysvar(None, tidb_vardef::tidb_vars::TIDB_SLOW_QUERY_FILE)
            .and_then(|value| value.sql_string().ok())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "tidb-slow.log".to_owned())
    }

    fn metric_schema_step(&self) -> i64 {
        self.sysvar_int(
            tidb_vardef::tidb_vars::TIDB_METRIC_SCHEMA_STEP,
            tidb_vardef::defaults::DEF_TIDB_METRIC_SCHEMA_STEP,
        )
    }

    fn metric_schema_range_duration(&self) -> i64 {
        self.sysvar_int(
            tidb_vardef::tidb_vars::TIDB_METRIC_SCHEMA_RANGE_DURATION,
            tidb_vardef::defaults::DEF_TIDB_METRIC_SCHEMA_RANGE_DURATION,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_datatype::{Datum, FieldType, FieldTypeCode};
    use tidb_expr::constant::Constant;
    use tidb_exprctx::NoColumns;

    fn explain_info(plan: &PhysicalPlan, ignore_explain_id_suffix: bool) -> String {
        OperatorExplainer {
            eval_ctx: &StmtContext::default(),
            statement_context: &StmtContext::default(),
            catalog: &tidb_infoschema_perfschema::mock_catalog(),
            ignore_explain_id_suffix,
        }
        .explain_info(plan)
    }

    fn column(id: i64) -> Column {
        Column::new(id, FieldType::new(FieldTypeCode::LongLong))
    }

    fn function(name: &str, left: i64, right: i64) -> Expression {
        tidb_expr::new_function_base(
            &NoColumns,
            name,
            FieldType::new(FieldTypeCode::LongLong),
            vec![Expression::Column(column(left)), Expression::Column(column(right))],
        )
        .unwrap()
    }

    fn equal(name: &str, left: i64, right: i64) -> SharedScalarFunction {
        let Expression::ScalarFunction(function) = function(name, left, right) else {
            panic!("{name} is a function");
        };
        function
    }

    /// Go `PhysicalTableScan.ExplainInfo`: the scan prints its own
    /// `UsedStatsInfo` -- the statement entry it was planned with, which a
    /// cached plan keeps by pointer -- and only without one falls back to
    /// its `StatsVersion`.
    #[test]
    fn a_scan_prints_the_used_statistics_it_was_planned_with() {
        let catalog = tidb_infoschema_perfschema::mock_catalog();
        let entry: tidb_stmtctx::used_stats::SharedUsedStatsInfo = std::sync::Arc::new(
            tidb_goruntime::sync::Mutex::new(tidb_stmtctx::used_stats::UsedStatsInfoForTable {
                name: "t".to_owned(),
                version: 1,
                ..Default::default()
            }),
        );
        let scan_statistics = |used_stats| {
            let explainer = OperatorExplainer {
                eval_ctx: &NoColumns,
                statement_context: &StmtContext::default(),
                catalog: &catalog,
                ignore_explain_id_suffix: true,
            };
            let mut text = String::new();
            explainer.push_scan_statistics(used_stats, 9, &BasePhysicalPlan::default(), &mut text);
            text
        };
        // Fully loaded statistics print nothing.
        assert_eq!(
            scan_statistics(Some(&entry)),
            ""
        );
        // A status recorded after the scan was planned is the scan's too.
        entry
            .lock()
            .unwrap()
            .column_stats_load_status
            .insert(2, "allEvicted");
        assert_eq!(
            scan_statistics(Some(&entry)),
            ", stats:partial[ID 2:allEvicted]"
        );
        // Without an entry, the scan's statistics version decides.
        assert_eq!(
            scan_statistics(None),
            ", stats:pseudo"
        );
    }

    /// `inner:` names its child as Go's `ExplainID` does: by its physical type.
    #[test]
    fn index_join_inner_field_names_its_child_like_go_regardless_of_the_childs_stored_base_type() {
        use tidb_planner_core_base::BasePlan;
        use tidb_planner_core_operator_physicalop::{BasePhysicalPlan, PhysicalIndexJoin};

        let mut inner_base = BasePhysicalPlan::default();
        inner_base.base = BasePlan::with_id(7, "Join", 0);
        let inner =
            PhysicalPlan::HashJoin(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalHashJoin {
                base: inner_base,
                store_tp: Default::default(),
                mpp_shuffle_join: false,
                ..Default::default()
            }));

        let mut index_base = BasePhysicalPlan::default();
        index_base.base = BasePlan::with_id(9, "IndexJoin", 0);
        index_base.set_children(vec![PhysicalPlan::TableReader(Default::default()), inner]);
        let index_join = PhysicalPlan::IndexJoin(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalIndexJoin {
            base: index_base,
            inner_child_idx: 1,
            join_type: tidb_planner_core_base::LogicalJoinType::Inner,
            ..Default::default()
        }));

        let info = explain_info(
            &index_join,
            false,
        );
        assert!(
            info.contains("inner:HashJoin_7"),
            "the inner: field must name the child by its real physical type, \
             matching Go's ExplainID (always its own plancodec constant), not \
             the shared generic base string this tier's Hash/Merge/Index \
             candidates share:\n{info}"
        );
        assert!(
            !info.contains("inner:Join_7"),
            "must not regress to the mislabelled 'Join' name:\n{info}"
        );
    }

    #[test]
    fn physical_index_join_explain_uses_null_safe_equal_condition() {
        let mut index = tidb_planner_core_operator_physicalop::PhysicalIndexJoin::default();
        index.outer_hash_keys = vec![column(1), column(2)];
        index.inner_hash_keys = vec![column(3), column(4)];
        index.is_null_eq = vec![true, false];
        let info = explain_info(
            &PhysicalPlan::IndexJoin(tidb_planner_core_operator_physicalop::PlanBox::new(index)),
            false,
        );
        assert!(info.contains("equal cond:eq(Column#2, Column#4), nulleq(Column#1, Column#3)"));
    }

    #[test]
    fn merge_join_lists_keys_and_unbracketed_conditions_like_go() {
        let mut merge = tidb_planner_core_operator_physicalop::PhysicalMergeJoin::default();
        merge.join_type = tidb_planner_core_base::LogicalJoinType::Inner;
        merge.left_join_keys = vec![column(1), column(2)];
        merge.right_join_keys = vec![column(3), column(4)];
        // Go sorts the rendered conditions; `eq` precedes `gt` here.
        merge.other_conditions = vec![function("gt", 1, 5), function("eq", 2, 6)];
        let info = explain_info(
            &PhysicalPlan::MergeJoin(tidb_planner_core_operator_physicalop::PlanBox::new(merge)),
            true,
        );
        assert!(
            info.starts_with(
                "inner join, left key:Column#1, Column#2, right key:Column#3, Column#4, other cond:eq(Column#2, Column#6), gt(Column#1, Column#5)"
            ),
            "{info}"
        );
    }

    #[test]
    fn a_non_inner_join_explains_its_left_side_like_go() {
        let child = || {
            PhysicalPlan::HashJoin(
                tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalHashJoin::default()),
            )
        };

        let mut outer = tidb_planner_core_operator_physicalop::PhysicalHashJoin::default();
        outer.join_type = tidb_planner_core_base::LogicalJoinType::LeftOuterSemi;
        outer.equal_conditions = vec![equal("eq", 1, 2)];
        outer.base.set_children(vec![child()]);
        let info = explain_info(
            &PhysicalPlan::HashJoin(tidb_planner_core_operator_physicalop::PlanBox::new(outer)),
            true,
        );
        assert!(
            info.starts_with(
                "left outer semi join, left side:HashJoin, equal:[eq(Column#1, Column#2)]"
            ),
            "{info}"
        );

        // Go's `explainJoinLeftSide` writes nothing for an INNER join.
        let mut inner = tidb_planner_core_operator_physicalop::PhysicalHashJoin::default();
        inner.join_type = tidb_planner_core_base::LogicalJoinType::Inner;
        inner.equal_conditions = vec![equal("eq", 1, 2)];
        inner.base.set_children(vec![child()]);
        let info = explain_info(
            &PhysicalPlan::HashJoin(tidb_planner_core_operator_physicalop::PlanBox::new(inner)),
            true,
        );
        assert!(
            info.starts_with("inner join, equal:[eq(Column#1, Column#2)]"),
            "{info}"
        );
    }

    #[test]
    fn hash_join_without_equality_explains_as_cartesian() {
        let mut join = tidb_planner_core_operator_physicalop::PhysicalHashJoin::default();
        join.join_type = tidb_planner_core_base::LogicalJoinType::Inner;
        assert_eq!(
            explain_info(
                &PhysicalPlan::HashJoin(tidb_planner_core_operator_physicalop::PlanBox::new(join)),
                true,
            ),
            "CARTESIAN inner join"
        );
    }

    #[test]
    fn a_null_safe_join_key_explains_as_nulleq() {
        let mut join = tidb_planner_core_operator_physicalop::PhysicalHashJoin::default();
        join.join_type = tidb_planner_core_base::LogicalJoinType::Semi;
        join.equal_conditions = vec![equal("nulleq", 1, 3), equal("eq", 2, 4)];
        join.base.set_children(vec![PhysicalPlan::HashJoin(
            tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalHashJoin::default()),
        )]);
        let info = explain_info(
            &PhysicalPlan::HashJoin(tidb_planner_core_operator_physicalop::PlanBox::new(join)),
            true,
        );
        assert!(
            info.starts_with("semi join, left side:HashJoin, equal:[nulleq(Column#1, Column#3) eq(Column#2, Column#4)]"),
            "{info}"
        );
    }

    #[test]
    fn explain_expression_lists_preserve_output_columns_and_undecodable_text() {
        let column = |name: &str| {
            let mut column = Column::default();
            column.orig_name = name.into();
            column
        };
        let value = Expression::Constant(Constant::new(
            Datum::new_bytes_datum([0xff]),
            FieldType::new(FieldTypeCode::VarString),
        ));
        let expressions = [
            Expression::Column(column("a")),
            value,
            Expression::Column(column("a")),
        ];
        let schema = Schema::new(vec![column("a"), column("b"), column("c")]);
        let explainer = OperatorExplainer {
            eval_ctx: &NoColumns,
            statement_context: &StmtContext::default(),
            catalog: &tidb_infoschema_perfschema::mock_catalog(),
            ignore_explain_id_suffix: true,
        };
        let mut text = String::new();
        explainer.explain_expression_list(&expressions, Some(&schema), &mut text);
        assert_eq!(text, "a, \u{fffd}->b, a->c");
        assert_eq!(explainer.sorted_explain_expression_list(&expressions, false), "\"\u{fffd}\", a, a");
    }
}
