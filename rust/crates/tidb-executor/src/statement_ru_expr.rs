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

//! Go `pkg/executor/statement_ru_expr.go`: the work of the expressions one
//! operator evaluates per row.

use tidb_datatype::FieldTypeFlags;
use tidb_expr::expression::Expression;
use tidb_expression_aggregation::{AggFuncDesc, ByItems};
use tidb_planner_core_operator_logicalop::window::FrameBound;
use tidb_planner_core_operator_physicalop::PhysicalWindow;
use tidb_proto::tipb::ScalarFuncSig;
use tidb_resourcegroup_ruv2::ExprUnits;

/// Go `statementRUExprWork`: work before multiplying by the owning
/// operator's rows. The walks answer `false` for an expression the model
/// does not know.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct StatementRuExprWork {
    pub(crate) base: f64,
    pub(crate) evaluate_deferred: bool,
    pub(crate) units: ExprUnits,
}

impl StatementRuExprWork {
    /// Go `addExprs`.
    pub(crate) fn add_exprs(&mut self, exprs: &[Expression], root_slot: bool) -> bool {
        exprs.iter().all(|expr| self.add_expr(expr, root_slot))
    }

    /// Go `addExpr`: charges leaves only when they occupy independent slots.
    /// Logical connectives preserve slot ownership, so splitting or combining
    /// top-level predicates does not change their cost.
    pub(crate) fn add_expr(&mut self, mut expr: &Expression, mut root_slot: bool) -> bool {
        loop {
            match expr {
                Expression::Column(_) | Expression::CorrelatedColumn(_) => {}
                Expression::Constant(constant) => {
                    // Root operators evaluate the deferred tree. Pushdown
                    // encodes the constant's value in the request before
                    // remote rows are processed.
                    if self.evaluate_deferred && constant.param_marker.is_none() {
                        if let Some(deferred) = &constant.deferred_expr {
                            expr = deferred;
                            continue;
                        }
                    }
                }
                Expression::ScalarFunction(function) => {
                    let name = function.func_name.lowercase();
                    let mut args = function.get_args();
                    if name == "in" && function.has_leaf_only_in_list() {
                        // Only the probe can contribute expression work.
                        args = &args[..1];
                    }
                    if !matches!(name, "and" | "or" | "xor" | "not") {
                        self.add_function(name);
                        // Count potential string parses, including binary
                        // input and bound parameters.
                        if function.is_cast()
                            && function.pb_code() == ScalarFuncSig::CastStringAsJson
                            && function.get_static_type().is_some_and(|tp| tp.has_flag(FieldTypeFlags::PARSE_TO_JSON))
                        {
                            self.units.json += 1.0;
                        }
                        root_slot = false;
                    }
                    let Some((first, rest)) = args.split_first() else {
                        return true;
                    };
                    if !self.add_exprs(rest, root_slot) {
                        return false;
                    }
                    // Iterate down the first argument to bound stack use on
                    // left-deep trees.
                    expr = first;
                    continue;
                }
                Expression::ScalarSubQuery(_) => return false,
            }
            if root_slot {
                self.base += 1.0;
            }
            return true;
        }
    }

    /// Go `addFunction`.
    pub(crate) fn add_function(&mut self, name: &str) {
        self.base += 1.0;
        match name {
            "like" | "ilike" => self.units.like += 1.0,
            "regexp" | "regexp_like" | "regexp_instr" | "regexp_substr" | "regexp_replace" => self.units.regexp += 1.0,
            "md5" | "sha" | "sha1" | "sha2" | "sm3" | "password" => self.units.hash += 1.0,
            "json_array" | "json_array_append" | "json_array_insert" | "json_contains" | "json_contains_path"
            | "json_depth" | "json_extract" | "json_insert" | "json_keys" | "json_length" | "json_memberof"
            | "json_merge" | "json_merge_patch" | "json_merge_preserve" | "json_object" | "json_overlaps"
            | "json_pretty" | "json_quote" | "json_remove" | "json_replace" | "json_schema_valid" | "json_search"
            | "json_set" | "json_storage_free" | "json_storage_size" | "json_sum_crc32" | "json_type"
            | "json_unquote" | "json_valid" | "json_arrayagg" | "json_objectagg" => self.units.json += 1.0,
            _ => {}
        }
    }

    /// Go `addOrderBy`: charges functions in ordering keys while skipping
    /// materialized columns.
    pub(crate) fn add_order_by(&mut self, items: &[ByItems]) -> bool {
        items.iter().all(|item| self.add_expr(&item.expr, false))
    }

    /// Go `addAgg`.
    pub(crate) fn add_agg(&mut self, agg_funcs: &[AggFuncDesc], group_by_items: &[Expression]) -> bool {
        for desc in agg_funcs {
            if !self.add_exprs(&desc.base.args, false) || !self.add_order_by(&desc.order_by_items) {
                return false;
            }
            self.add_function(&desc.base.name);
        }
        self.add_exprs(group_by_items, true)
    }

    /// Go `addWindow`.
    #[allow(clippy::cast_precision_loss, reason = "Go float64(len)")]
    pub(crate) fn add_window(&mut self, window: &PhysicalWindow) -> bool {
        for desc in window.window_func_descs.iter() {
            if !self.add_exprs(&desc.base.args, false) {
                return false;
            }
            self.add_function(&desc.base.name);
        }
        self.base += (window.partition_by.len() + window.order_by.len()) as f64;
        window
            .frame
            .as_ref()
            .is_none_or(|frame| self.add_frame_bound(frame.start.as_ref()) && self.add_frame_bound(frame.end.as_ref()))
    }

    /// Go `addFrameBound`: the ordering column is already counted, RANGE
    /// comparisons may cast it.
    fn add_frame_bound(&mut self, bound: Option<&FrameBound>) -> bool {
        bound.is_none_or(|bound| self.add_exprs(&bound.calc_funcs, true) && self.add_exprs(&bound.compare_cols, false))
    }
}

#[cfg(test)]
#[path = "statement_ru_expr_test.rs"]
mod tests;
