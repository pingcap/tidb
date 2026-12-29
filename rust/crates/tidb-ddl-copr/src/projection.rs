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

//! Go `pkg/ddl/copr/projection.go`: the projection a backfill's scan pushes
//! to TiKV.

use std::collections::BTreeMap;

use tidb_datatype::{parse_json_path_expr, FieldType};
use tidb_expr::column::Column;
use tidb_expr::expr_to_pb::{expressions_to_pb_list, PbConverter};
use tidb_expr::expr_util::projection_benefits_from_pushed_down;
use tidb_expr::expression::Expression;
use tidb_expr::infer_pushdown::{can_exprs_push_down, ExprPushDownBlacklist};
use tidb_expr::simple_expr::extract_columns;
use tidb_kv::store_type::StoreType;
use tidb_model::{ColumnInfo, GoShared, IndexColumn};
use tidb_proto::tipb;

use crate::CopContextBase;

impl CopContextBase {
    /// Go `initProjectionPlan`: pushes a backfill projection only when
    /// exactly one distinct beneficial TiKV expression replaces all its input
    /// columns in the scan output. Candidates that rely on short-circuit
    /// evaluation or may return overlapping JSON stay local.
    pub(crate) fn init_projection_plan(&mut self, index_columns: &[GoShared<IndexColumn>]) {
        let (pushed_exprs, virtual_to_pushed) = self.collect_pushdown_exprs();
        let [pushed] = pushed_exprs.as_slice() else {
            return;
        };
        let keep_scan_column = self.mark_kept_scan_cols(index_columns, &virtual_to_pushed);
        let inputs = extract_columns(pushed);
        if inputs.is_empty() || inputs.iter().any(|column| keep_scan_column[column.index as usize]) {
            return;
        }

        let mut builder = ProjectionBuilder::new(self, pushed_exprs.len());
        for (scan_offset, keep) in keep_scan_column.iter().enumerate() {
            if *keep {
                builder.add_pass_through(scan_offset);
            }
        }
        let pushed_base = builder.column_infos.len();
        for expr in &pushed_exprs {
            builder.add_computed(expr);
        }
        let eval_ctx = self.expr_context.eval_ctx();
        // TiKV must also support the pass-through columns in the projection.
        if !can_exprs_push_down(&builder.projection_exprs, StoreType::TiKv, eval_ctx.expr_pushdown_blacklist()) {
            return;
        }
        let zone = eval_ctx.time_zone();
        let converter = PbConverter::new(eval_ctx, false, &zone);
        let Ok(pb_exprs) = expressions_to_pb_list(&converter, &builder.projection_exprs) else {
            return;
        };
        builder.rewrite_virtual_cols(&pushed_exprs, &virtual_to_pushed, pushed_base);
        let output = builder.finish(pb_exprs);
        self.apply_projection(output);
    }

    /// Go `collectPushdownExprs`: the distinct expressions worth pushing, and
    /// which of them each virtual column of the scan takes.
    fn collect_pushdown_exprs(&self) -> (Vec<Expression>, BTreeMap<usize, usize>) {
        let blacklist = self.expr_context.eval_ctx().expr_pushdown_blacklist();
        let mut pushed_exprs: Vec<Expression> = Vec::new();
        let mut virtual_to_pushed = BTreeMap::new();
        for &scan_offset in &self.virtual_columns_output_offsets {
            let virtual_expr = virtual_expr_of(&self.scan_expr_column_infos[scan_offset]);
            let Some(sub) = extract_beneficial_pushdown_expr(blacklist, &self.scan_column_infos, virtual_expr) else {
                continue;
            };
            let position = pushed_exprs.iter().position(|existing| existing.equal(sub)).unwrap_or_else(|| {
                pushed_exprs.push(sub.clone());
                pushed_exprs.len() - 1
            });
            virtual_to_pushed.insert(scan_offset, position);
        }
        (pushed_exprs, virtual_to_pushed)
    }

    /// Go `markKeptScanCols`.
    fn mark_kept_scan_cols(
        &self,
        index_columns: &[GoShared<IndexColumn>],
        virtual_to_pushed: &BTreeMap<usize, usize>,
    ) -> Vec<bool> {
        let mut keep = vec![false; self.scan_column_infos.len()];
        for &scan_offset in &self.handle_output_offsets {
            keep[scan_offset] = true;
        }
        for &scan_offset in &self.virtual_columns_output_offsets {
            keep[scan_offset] = true;
            if !virtual_to_pushed.contains_key(&scan_offset) {
                for column in extract_columns(virtual_expr_of(&self.scan_expr_column_infos[scan_offset])) {
                    keep[column.index as usize] = true;
                }
            }
        }
        let table = self.table_info.read();
        for index_column in index_columns {
            let column = table
                .columns
                .get(index_column.read().offset as usize)
                .expect("index column offset outside table");
            let column = column.read();
            if column.is_virtual_generated() {
                continue;
            }
            if let Some(position) = self.scan_column_infos.iter().position(|info| info.read().id == column.id) {
                keep[position] = true;
            }
        }
        keep
    }

    /// Go `projectionBuilder.applyTo`.
    fn apply_projection(&mut self, output: ProjectionOutput) {
        self.projection_pb_exprs = output.pb_exprs;
        self.column_infos = output.column_infos;
        self.field_types = output.field_types;
        self.expr_column_infos = output.expr_columns;
        for offset in self.handle_output_offsets.iter_mut().chain(&mut self.virtual_columns_output_offsets) {
            *offset = output.scan_to_out[*offset].expect("handles and virtual columns are kept");
        }
    }
}

/// What a built projection gives [`CopContextBase`].
struct ProjectionOutput {
    pb_exprs: Vec<tipb::Expr>,
    scan_to_out: Vec<Option<usize>>,
    column_infos: Vec<Option<GoShared<ColumnInfo>>>,
    field_types: Vec<FieldType>,
    expr_columns: Vec<Column>,
}

/// Go `projectionBuilder`.
struct ProjectionBuilder<'a> {
    base: &'a CopContextBase,
    /// The output offset of each kept scan column.
    scan_to_out: Vec<Option<usize>>,
    projection_exprs: Vec<Expression>,
    column_infos: Vec<Option<GoShared<ColumnInfo>>>,
    field_types: Vec<FieldType>,
    expr_columns: Vec<Column>,
}

impl<'a> ProjectionBuilder<'a> {
    /// Go `newProjectionBuilder`.
    fn new(base: &'a CopContextBase, pushed_count: usize) -> Self {
        let out_capacity = base.scan_column_infos.len() + pushed_count;
        Self {
            base,
            scan_to_out: vec![None; base.scan_column_infos.len()],
            projection_exprs: Vec::with_capacity(out_capacity),
            column_infos: Vec::with_capacity(out_capacity),
            field_types: Vec::with_capacity(out_capacity),
            expr_columns: Vec::with_capacity(out_capacity),
        }
    }

    /// Go `addPassThrough`.
    fn add_pass_through(&mut self, scan_offset: usize) {
        self.scan_to_out[scan_offset] = Some(self.column_infos.len());
        let column = &self.base.scan_expr_column_infos[scan_offset];
        let mut projected = column.clone();
        projected.index = scan_offset as i64;
        self.projection_exprs.push(Expression::Column(projected));
        let info = &self.base.scan_column_infos[scan_offset];
        self.field_types.push(info.read().field_type.clone());
        self.column_infos.push(Some(info.clone()));
        self.expr_columns.push(column.clone());
    }

    /// Go `addComputed`.
    fn add_computed(&mut self, expr: &Expression) {
        let field_type = expr.static_type().expect("a built expression has a type").clone();
        self.projection_exprs.push(expr.clone());
        self.expr_columns.push(computed_column(self.column_infos.len(), field_type.clone()));
        self.column_infos.push(None);
        self.field_types.push(field_type);
    }

    /// Go `rewriteVirtualCols`: every virtual column computes from the
    /// projection's output.
    fn rewrite_virtual_cols(
        &mut self,
        pushed_exprs: &[Expression],
        virtual_to_pushed: &BTreeMap<usize, usize>,
        pushed_base: usize,
    ) {
        for &scan_offset in &self.base.virtual_columns_output_offsets {
            let mut virtual_column = self.base.scan_expr_column_infos[scan_offset].clone();
            let virtual_expr = virtual_column.virtual_expr.as_mut().expect("a virtual column has its expression");
            match virtual_to_pushed.get(&scan_offset) {
                Some(&pushed) => {
                    let out_offset = pushed_base + pushed;
                    let replacement = computed_column(out_offset, self.field_types[out_offset].clone());
                    replace_through_cast(virtual_expr, &pushed_exprs[pushed], replacement);
                }
                None => remap_column_offsets(virtual_expr, &self.scan_to_out),
            }
            let out_offset = self.scan_to_out[scan_offset].expect("virtual columns are kept");
            self.expr_columns[out_offset] = virtual_column;
        }
    }

    fn finish(self, pb_exprs: Vec<tipb::Expr>) -> ProjectionOutput {
        ProjectionOutput {
            pb_exprs,
            scan_to_out: self.scan_to_out,
            column_infos: self.column_infos,
            field_types: self.field_types,
            expr_columns: self.expr_columns,
        }
    }
}

/// The projection output's column at `offset`, which no table column names.
fn computed_column(offset: usize, field_type: FieldType) -> Column {
    let mut column = Column::new(0, field_type);
    column.index = offset as i64;
    column
}

fn virtual_expr_of(column: &Column) -> &Expression {
    column.virtual_expr.as_deref().expect("a virtual column has its expression")
}

/// Go `extractBeneficialPushdownExpr`: peels only unconditional CAST wrappers
/// to find the outermost sub-expression that benefits from TiKV projection
/// pushdown and references only non-virtual scanned columns.
fn extract_beneficial_pushdown_expr<'e>(
    blacklist: &ExprPushDownBlacklist,
    scan_columns: &[GoShared<ColumnInfo>],
    expr: &'e Expression,
) -> Option<&'e Expression> {
    let mut current = expr;
    loop {
        let Expression::ScalarFunction(function) = current else {
            return None;
        };
        let candidate = std::slice::from_ref(current);
        if projection_benefits_from_pushed_down(candidate, scan_columns.len()) && !may_return_overlapping_json(current)
        {
            let stays_local = contains_conditional_branch(current)
                || extract_columns(current)
                    .iter()
                    .any(|column| scan_columns[column.index as usize].read().is_virtual_generated())
                || !can_exprs_push_down(candidate, StoreType::TiKv, blacklist);
            return (!stays_local).then_some(current);
        }
        if function.func_name.lowercase() != "cast" {
            return None;
        }
        current = &function.get_args()[0];
    }
}

/// Go `containsConditionalBranch`: these functions stay on TiDB until TiKV
/// skips evaluation of unused arguments.
fn contains_conditional_branch(expr: &Expression) -> bool {
    let Expression::ScalarFunction(function) = expr else {
        return false;
    };
    matches!(function.func_name.lowercase(), "if" | "case" | "ifnull" | "coalesce")
        || function.get_args().iter().any(contains_conditional_branch)
}

/// Go `mayReturnOverlappingJSON`: multiple paths or recursive descent can
/// return both a document and one of its descendants, duplicating the
/// descendant in the transferred value even after a cast or unquote.
fn may_return_overlapping_json(expr: &Expression) -> bool {
    let Expression::ScalarFunction(function) = expr else {
        return false;
    };
    let args = function.get_args();
    match function.func_name.lowercase() {
        "cast" | "json_unquote" => may_return_overlapping_json(&args[0]),
        "json_extract" => {
            if args.len() > 2 || may_return_overlapping_json(&args[0]) {
                return true;
            }
            let Expression::Constant(path) = &args[1] else {
                return true;
            };
            path.value
                .as_raw_bytes()
                .and_then(|path| std::str::from_utf8(path).ok())
                .and_then(|path| parse_json_path_expr(path).ok())
                .is_none_or(|parsed| parsed.contains_recursive_descent())
        }
        _ => false,
    }
}

/// Go `replaceThroughCast`: `target` under `expr`'s CAST wrappers becomes
/// `replacement`.
fn replace_through_cast(expr: &mut Expression, target: &Expression, replacement: Column) {
    if expr.equal(target) {
        *expr = Expression::Column(replacement);
        return;
    }
    let Expression::ScalarFunction(function) = expr else {
        unreachable!("the pushed expression is under CASTs only");
    };
    replace_through_cast(&mut function.args[0], target, replacement);
    function.clean_hash_code();
}

/// Go `remapColumnOffsets`.
fn remap_column_offsets(expr: &mut Expression, scan_to_out: &[Option<usize>]) {
    match expr {
        Expression::Column(column) => {
            column.index = scan_to_out[column.index as usize].expect("a local column's inputs are kept") as i64;
        }
        Expression::ScalarFunction(function) => {
            for arg in &mut function.args {
                remap_column_offsets(arg, scan_to_out);
            }
        }
        _ => {}
    }
}
