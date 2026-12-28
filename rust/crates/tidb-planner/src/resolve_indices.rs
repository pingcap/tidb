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

//! Bind execution indexes without changing planner column identities.
//! Go: `core/resolve_indices.go` and `operator/physicalop/*::ResolveIndices`.

use std::collections::BTreeMap;

use tidb_expression_aggregation::{AggFuncDesc, ByItems};
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_expr::schema::{merge_schema, Schema};
use tidb_expr::simple_expr::resolve_indices_in_place;
use tidb_disjointset::SimpleIntSet;

use tidb_planner_core_operator_physicalop::expand::PhysicalExpand;
use tidb_planner_core_operator_physicalop::{
    BasePhysicalPlan, NominalSort, PhysicalApply, PhysicalDmlRoot, PhysicalExchangeSender,
    PhysicalHashAgg, PhysicalHashJoin, PhysicalIndexJoin, PhysicalIndexLookUpReader,
    PhysicalIndexMergeReader, PhysicalIndexReader, PhysicalLimit, PhysicalLock, PhysicalMergeJoin,
    PhysicalPlan, PhysicalProjection, PhysicalSelection, PhysicalSort, PhysicalStreamAgg,
    PhysicalTableReader, PhysicalTableScan, PhysicalTopN, PhysicalUnionScan, PhysicalWindow,
};
use tidb_planner_core_base::LogicalJoinType;
use tidb_planner_core_base::PlanError;

/// Go `ResolveIndices()` (`base.PhysicalPlan`): bind every operator's
/// expressions to their children's final schemas, children first. Go's
/// bodies are core's (`resolve_indices.go`), reached from the operators
/// through `utilfuncp.ResolveIndices4X`.
pub trait ResolveIndices {
    /// Resolves the whole tree.
    ///
    /// # Errors
    ///
    /// A column that no child schema carries.
    fn resolve_indices(&mut self) -> Result<(), PlanError>;
}

/// Go `ResolveIndicesItself`: one operator's own expressions.
trait ResolveIndicesItself {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError>;
}

fn bind(expr: &mut Expression, schema: &Schema) -> Result<(), PlanError> {
    resolve_indices_in_place(expr, schema).map_err(|error| PlanError::internal(error.to_string()))
}

fn bind_exprs(exprs: &mut [Expression], schema: &Schema) -> Result<(), PlanError> {
    for expr in exprs {
        bind(expr, schema)?;
    }
    Ok(())
}

fn bind_column(column: &mut Column, schema: &Schema) -> Result<(), PlanError> {
    let index = schema.column_index(column);
    if index < 0 {
        return Err(PlanError::internal(format!(
            "Can't find column {} in schema",
            column.unique_id
        )));
    }
    column.index = index as i64;
    Ok(())
}

fn child_schema(base: &BasePhysicalPlan, index: usize) -> Result<&Schema, PlanError> {
    base.children()
        .get(index)
        .and_then(PhysicalPlan::schema)
        .ok_or_else(|| {
            PlanError::internal(format!(
                "{} has no child schema at {index}",
                base.base.explain_id(false)
            ))
        })
}

fn bind_by_items(items: &mut [ByItems], schema: &Schema) -> Result<(), PlanError> {
    for item in items {
        bind(&mut item.expr, schema)?;
    }
    Ok(())
}

fn bind_aggregation(
    functions: &mut [AggFuncDesc],
    group_by: &mut [Expression],
    schema: &Schema,
) -> Result<(), PlanError> {
    for function in functions {
        bind_exprs(&mut function.base.args, schema)?;
        bind_by_items(&mut function.order_by_items, schema)?;
    }
    bind_exprs(group_by, schema)
}

// Selection and TableScan late-materialization filters permit Go's duplicate
// virtual-expression fallback.
fn bind_virtual(expr: &mut Expression, schema: &Schema) -> bool {
    match expr {
        Expression::Column(column) => {
            if let Some(resolved) = column.resolve_indices_by_virtual_expr(schema) {
                *column = resolved;
                true
            } else {
                false
            }
        }
        Expression::ScalarFunction(function) => function
            .args
            .iter_mut()
            .all(|arg| bind_virtual(arg, schema)),
        Expression::Constant(_) | Expression::CorrelatedColumn(_) => true,
        // Go `ScalarSubQueryExpr.ResolveIndicesByVirtualExpr` answers false.
        Expression::ScalarSubQuery(_) => false,
    }
}

/// Binds filters over `schema`; one that names no column of it may still name
/// the expression of a generated column there.
fn bind_filters(filters: &mut [Expression], schema: &Schema) -> Result<(), PlanError> {
    for expr in filters {
        if let Err(error) = bind(expr, schema) {
            if !bind_virtual(expr, schema) {
                return Err(error);
            }
        }
    }
    Ok(())
}

/// Go `ResolveIndicesForVirtualColumn`.
fn resolve_indices_for_virtual_column(columns: &mut [Column], schema: &Schema) -> Result<(), PlanError> {
    for column in columns {
        if let Some(expr) = &mut column.virtual_expr {
            bind(expr, schema)?;
        }
    }
    Ok(())
}

/// Whether a schema has generated columns for [`resolve_indices_for_virtual_column`]; one
/// without them stays shared.
fn has_virtual_columns(schema: &Schema) -> bool {
    schema.columns.iter().any(|column| column.virtual_expr.is_some())
}

/// Binds `columns` to the columns of `input` they name, both in one order, and
/// answers whether all were found. It is not `ResolveIndices`, which binds
/// every use of a column that `input` has twice to the first.
fn resolve_ordered_columns(columns: &mut [Column], input: &Schema) -> bool {
    let mut next = 0;
    columns.iter_mut().all(|column| {
        let found = input.columns[next..]
            .iter()
            .position(|candidate| candidate.unique_id == column.unique_id);
        if let Some(offset) = found {
            next += offset + 1;
            column.index = next as i64 - 1;
        }
        found.is_some()
    })
}

fn unresolved_columns(base: &BasePhysicalPlan) -> PlanError {
    PlanError::internal(format!(
        "Some columns of {} cannot find the reference from its child(ren)",
        base.base.explain_id(false)
    ))
}

/// Go `resolveIndexForInlineProjection`.
fn resolve_index_for_inline_projection(base: &mut BasePhysicalPlan) -> Result<(), PlanError> {
    let input = child_schema(base, 0)?;
    let mut output = base.base.schema().cloned().unwrap_or_else(|| input.clone());
    if !resolve_ordered_columns(&mut output.columns, input) {
        return Err(unresolved_columns(base));
    }
    base.base.set_schema(Some(Schema::new(output.columns)));
    Ok(())
}

fn bind_equalities(
    conditions: &mut [tidb_expr::expression::SharedScalarFunction],
    left_keys: &mut Vec<Column>,
    right_keys: &mut Vec<Column>,
    left: &Schema,
    right: &Schema,
) -> Result<(), PlanError> {
    left_keys.clear();
    right_keys.clear();
    for condition in conditions {
        let [Expression::Column(left_key), Expression::Column(right_key)] =
            condition.args.as_mut_slice()
        else {
            return Err(PlanError::internal(
                "physical join equality requires two column arguments",
            ));
        };
        bind_column(left_key, left)?;
        bind_column(right_key, right)?;
        left_keys.push(left_key.clone());
        right_keys.push(right_key.clone());
    }
    Ok(())
}

/// Binds a join's one-side and other conditions and, through `resolve`, its
/// output columns to the merged schema of its children.
fn resolve_join_conditions_and_output(
    base: &mut BasePhysicalPlan,
    join_type: LogicalJoinType,
    left_conditions: &mut [Expression],
    right_conditions: &mut [Expression],
    other_conditions: &mut [Expression],
    resolve: fn(&mut [Column], &Schema) -> bool,
) -> Result<(), PlanError> {
    let left = child_schema(base, 0)?;
    let right = child_schema(base, 1)?;
    bind_exprs(left_conditions, left)?;
    bind_exprs(right_conditions, right)?;
    let merged = merge_schema(Some(left), Some(right)).expect("both input schemas exist");
    bind_exprs(other_conditions, &merged)?;
    let mut output = base
        .base
        .schema()
        .cloned()
        .ok_or_else(|| PlanError::internal("join has no output schema"))?;
    // The last output column of these two joins says whether the row matched.
    let indicator = matches!(
        join_type,
        LogicalJoinType::LeftOuterSemi | LogicalJoinType::AntiLeftOuterSemi
    );
    let cols_need_resolving = output
        .len()
        .checked_sub(usize::from(indicator))
        .ok_or_else(|| PlanError::internal("outer semi join has no match column"))?;
    if !resolve(&mut output.columns[..cols_need_resolving], &merged) {
        return Err(unresolved_columns(base));
    }
    base.base.set_schema(Some(Schema::new(output.columns)));
    Ok(())
}

/// Binds a hash join's output columns, which are not always in the merged
/// schema's order
/// (<https://github.com/pingcap/tidb/pull/45831#discussion_r1481031471>), each
/// to a column that no earlier one took.
fn resolve_marked_columns(columns: &mut [Column], merged: &Schema) -> bool {
    let mut marked = vec![false; merged.len()];
    columns.iter_mut().all(|column| {
        let found = (0..merged.len())
            .find(|&at| !marked[at] && merged.columns[at].unique_id == column.unique_id);
        if let Some(at) = found {
            column.index = at as i64;
            marked[at] = true;
        }
        found.is_some()
    })
}

impl ResolveIndicesItself for PhysicalHashJoin {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        let left = child_schema(&self.base, 0)?;
        let right = child_schema(&self.base, 1)?;
        if self.equal_conditions.is_empty() {
            for column in &mut self.left_join_keys {
                bind_column(column, left)?;
            }
            for column in &mut self.right_join_keys {
                bind_column(column, right)?;
            }
        } else {
            bind_equalities(
                &mut self.equal_conditions,
                &mut self.left_join_keys,
                &mut self.right_join_keys,
                left,
                right,
            )?;
        }
        for condition in &mut self.na_equal_conditions {
            let [left_arg, right_arg] = condition.args.as_mut_slice() else {
                return Err(PlanError::internal(
                    "physical join equality requires two arguments",
                ));
            };
            bind(left_arg, left)?;
            bind(right_arg, right)?;
        }
        resolve_join_conditions_and_output(
            &mut self.base,
            self.join_type,
            &mut self.left_conditions,
            &mut self.right_conditions,
            &mut self.other_conditions,
            resolve_marked_columns,
        )
    }
}

impl ResolveIndicesItself for PhysicalIndexJoin {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        if self.inner_child_idx > 1 {
            return Err(PlanError::internal("invalid IndexJoin inner child index"));
        }
        let outer = child_schema(&self.base, 1 - self.inner_child_idx)?;
        let inner = child_schema(&self.base, self.inner_child_idx)?;
        for col in self
            .outer_join_keys
            .iter_mut()
            .chain(&mut self.outer_hash_keys)
        {
            bind_column(col, outer)?;
        }
        for col in self
            .inner_join_keys
            .iter_mut()
            .chain(&mut self.inner_hash_keys)
        {
            bind_column(col, inner)?;
        }
        if let Some(filters) = &mut self.compare_filters {
            bind_exprs(&mut filters.args, outer)?;
        }
        resolve_join_conditions_and_output(
            &mut self.base,
            self.join_type,
            &mut self.left_conditions,
            &mut self.right_conditions,
            &mut self.other_conditions,
            resolve_ordered_columns,
        )
    }
}

impl ResolveIndicesItself for PhysicalMergeJoin {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        let left = child_schema(&self.base, 0)?;
        let right = child_schema(&self.base, 1)?;
        for key in &mut self.left_join_keys {
            bind_column(key, left)?;
        }
        for key in &mut self.right_join_keys {
            bind_column(key, right)?;
        }
        resolve_join_conditions_and_output(
            &mut self.base,
            self.join_type,
            &mut self.left_conditions,
            &mut self.right_conditions,
            &mut self.other_conditions,
            resolve_ordered_columns,
        )
    }
}

/// Go `PhysicalExchangeSender.ResolveIndicesItself`.
impl ResolveIndicesItself for PhysicalExchangeSender {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        let input = child_schema(&self.base, 0)?;
        for partition in &mut self.hash_cols {
            *partition = partition
                .resolve_indices(input)
                .map_err(PlanError::internal)?;
        }
        Ok(())
    }
}

/// Go `PhysicalExpand.ResolveIndicesItself`; its `GroupingSets` half is for
/// the first version of the operator, which is not built.
impl ResolveIndicesItself for PhysicalExpand {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        let input = child_schema(&self.base, 0)?;
        for level in &mut self.level_exprs {
            bind_exprs(level, input)?;
        }
        Ok(())
    }
}

/// Go `resolveIndices4PhysicalUnionScan`.
impl ResolveIndicesItself for PhysicalUnionScan {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        let input = child_schema(&self.base, 0)?;
        bind_exprs(&mut self.conditions, input)?;
        for handle in &mut self.handle_cols {
            bind_column(handle, input)?;
        }
        Ok(())
    }
}

/// Go `resolveIndicesItself4PhysicalProjection`.
impl ResolveIndicesItself for PhysicalProjection {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        bind_exprs(&mut self.exprs, child_schema(&self.base, 0)?)?;
        if let Some(PhysicalPlan::Projection(child_proj)) = self.base.children().first() {
            refine_4_neighbour_proj(&mut self.exprs, &child_proj.exprs);
        }
        Ok(())
    }
}

/// Go `refine4NeighbourProj`: columns of the child projection that read one
/// input column are one column to `exprs`, the projection above it.
pub(crate) fn refine_4_neighbour_proj(exprs: &mut [Expression], child_proj_exprs: &[Expression]) {
    let mut first_output = BTreeMap::new();
    let mut child_schema_union_set = SimpleIntSet::new(child_proj_exprs.len() as isize);
    for (index, expr) in child_proj_exprs.iter().enumerate() {
        if let Expression::Column(column) = expr {
            let first = *first_output.entry(column.index).or_insert(index);
            child_schema_union_set.union(first as isize, index as isize);
        }
    }
    for expr in exprs {
        if let Expression::Column(column) = expr {
            column.index = child_schema_union_set.find_root(column.index as isize) as i64;
        }
    }
}

/// Go `resolveIndices4PhysicalSelection`.
impl ResolveIndicesItself for PhysicalSelection {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        if self.conditions.is_empty() {
            return Ok(());
        }
        bind_filters(&mut self.conditions, child_schema(&self.base, 0)?)
    }
}

/// Go `PhysicalSort.ResolveIndices` (`resolveIndicesForSort`).
impl ResolveIndicesItself for PhysicalSort {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        bind_by_items(&mut self.by_items, child_schema(&self.base, 0)?)
    }
}

/// Go `NominalSort.ResolveIndices` (`resolveIndicesForSort`).
impl ResolveIndicesItself for NominalSort {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        bind_by_items(&mut self.by_items, child_schema(&self.base, 0)?)
    }
}

/// Go `BasePhysicalAgg.ResolveIndices`.
impl ResolveIndicesItself for PhysicalHashAgg {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        let input = child_schema(&self.base, 0)?;
        bind_aggregation(&mut self.agg_funcs, &mut self.group_by_items, input)
    }
}

/// Go `BasePhysicalAgg.ResolveIndices`.
impl ResolveIndicesItself for PhysicalStreamAgg {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        let input = child_schema(&self.base, 0)?;
        bind_aggregation(&mut self.agg_funcs, &mut self.group_by_items, input)
    }
}

/// Go `resolveIndices4PhysicalLimit`. The prefix column is kept by its unique
/// ID, which its readers look up in the child's schema.
impl ResolveIndicesItself for PhysicalLimit {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        let input = child_schema(&self.base, 0)?;
        for item in &mut self.partition_by {
            bind_column(&mut item.col, input)?;
        }
        resolve_index_for_inline_projection(&mut self.base)
    }
}

/// Go `resolveIndices4PhysicalTopN`; the prefix column as in the Limit's.
impl ResolveIndicesItself for PhysicalTopN {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        let input = child_schema(&self.base, 0)?;
        bind_by_items(&mut self.by_items, input)?;
        for item in &mut self.partition_by {
            bind_column(&mut item.col, input)?;
        }
        resolve_index_for_inline_projection(&mut self.base)
    }
}

/// Go `PhysicalApply.ResolveIndices`.
impl ResolveIndicesItself for PhysicalApply {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        self.hash_join.resolve_indices_itself()?;
        let left = child_schema(&self.hash_join.base, 0)?;
        let right = child_schema(&self.hash_join.base, 1)?;
        let mut dedup = BTreeMap::new();
        for mut column in std::mem::take(&mut self.outer_schema) {
            bind_column(&mut column.column, left)?;
            dedup.insert(column.column.unique_id, column);
        }
        self.outer_schema = dedup.into_values().collect();
        let merged =
            merge_schema(Some(left), Some(right)).expect("both input schemas exist");
        for condition in self
            .hash_join
            .equal_conditions
            .iter_mut()
            .chain(&mut self.hash_join.na_equal_conditions)
        {
            bind_exprs(&mut condition.args, &merged)?;
        }
        Ok(())
    }
}

/// Go `PhysicalLock.ResolveIndices` binds the handles only. `buildSelectLock`
/// gives EVERY partitioned DataSource below the lock a physical-table-ID
/// column, a subquery's included, and a semi join drops that one;
/// `SelectLockExec.Open` finds the ones its schema still carries by unique ID.
impl ResolveIndicesItself for PhysicalLock {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        let input = child_schema(&self.base, 0)?;
        for handle_cols in self.tbl_id2_handle.values_mut() {
            for cols in handle_cols {
                *cols = cols.resolve_indices(input).map_err(PlanError::internal)?;
            }
        }
        Ok(())
    }
}

/// Go `PhysicalTableReader.ResolveIndices`.
impl ResolveIndicesItself for PhysicalTableReader {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        let output = self
            .base
            .base
            .schema()
            .ok_or_else(|| PlanError::internal("TableReader has no output schema"))?;
        if has_virtual_columns(output) {
            let mut schema = output.clone();
            resolve_indices_for_virtual_column(&mut schema.columns, output)?;
            self.base.base.set_schema(Some(schema));
        }
        if let Some(plan) = &mut self.table_plan {
            plan.resolve_indices()?;
        }
        Ok(())
    }
}

/// Go `PhysicalIndexReader.ResolveIndices`.
impl ResolveIndicesItself for PhysicalIndexReader {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        let plan = self
            .index_plan
            .as_mut()
            .ok_or_else(|| PlanError::internal("IndexReader has no index plan"))?;
        plan.resolve_indices()?;
        let input = plan
            .schema()
            .ok_or_else(|| PlanError::internal("IndexReader index plan has no schema"))?;
        for column in &mut self.output_columns {
            if let Err(error) = bind_column(column, input) {
                *column = column.resolve_indices_by_virtual_expr(input).ok_or(error)?;
            }
        }
        Ok(())
    }
}

/// Go `resolveIndices4PhysicalIndexLookUpReader`.
impl ResolveIndicesItself for PhysicalIndexLookUpReader {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        if let Some(plan) = &mut self.table_plan {
            let input = self.base.base.schema().ok_or_else(|| {
                PlanError::internal("IndexLookUpReader has no output schema")
            })?;
            let mut schema = plan.schema_shared().cloned().ok_or_else(|| {
                PlanError::internal("IndexLookUpReader table plan has no schema")
            })?;
            if has_virtual_columns(&schema) {
                resolve_indices_for_virtual_column(&mut std::sync::Arc::make_mut(&mut schema).columns, input)?;
                plan.base_mut().base.set_schema_shared(Some(schema.clone()));
            }
            // Go's reader schema is its table plan's schema object,
            // so the binding holds for both.
            self.base.base.set_schema_shared(Some(schema));
            plan.resolve_indices()?;
        }
        if let Some(plan) = &mut self.index_plan {
            plan.resolve_indices()?;
        }
        if let Some(column) = &mut self.extra_handle_col {
            let schema = self.table_plan.as_ref().and_then(PhysicalPlan::schema).ok_or_else(|| {
                PlanError::internal("IndexLookUpReader table plan has no schema")
            })?;
            bind_column(column, schema)?;
        }
        let scan_schema = self.table_plans().first().and_then(|plan| plan.schema_shared()).cloned();
        for column in &mut self.common_handle_cols {
            let schema = scan_schema.as_ref().ok_or_else(|| {
                PlanError::internal("IndexLookUpReader table scan has no schema")
            })?;
            bind_column(column, schema)?;
        }
        Ok(())
    }
}

/// Go `PhysicalTableScan.ResolveIndicesItself`.
impl ResolveIndicesItself for PhysicalTableScan {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        let unresolved = self
            .base
            .base
            .schema()
            .ok_or_else(|| PlanError::internal("TableScan has no schema"))?
            .columns
            .iter()
            .enumerate()
            .any(|(index, column)| column.index != index as i64);
        if unresolved {
            let schema = self.base.base.schema_mut().expect("checked above");
            for (index, column) in schema.columns.iter_mut().enumerate() {
                column.index = index as i64;
            }
        }
        let schema = self.base.base.schema().expect("checked above");
        bind_filters(&mut self.late_materialization_filter_condition, schema)
    }
}

/// Go `PhysicalWindow.ResolveIndices`.
impl ResolveIndicesItself for PhysicalWindow {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        let input = child_schema(&self.base, 0)?.clone();
        let mut schema = self
            .base
            .base
            .schema()
            .cloned()
            .ok_or_else(|| PlanError::internal("Window has no output schema"))?;
        let pass_through = schema
            .len()
            .checked_sub(self.window_func_descs.len())
            .ok_or_else(|| {
                PlanError::internal("Window schema is missing function columns")
            })?;
        for column in &mut schema.columns[..pass_through] {
            bind_column(column, &input)?;
        }
        self.base.base.set_schema(Some(schema));
        for item in self.partition_by.iter_mut().chain(&mut self.order_by) {
            bind_column(&mut item.col, &input)?;
        }
        for function in &mut self.window_func_descs {
            bind_exprs(&mut function.base.args, &input)?;
        }
        if let Some(frame) = &mut self.frame {
            for bound in frame.start.iter_mut().chain(frame.end.iter_mut()) {
                bind_exprs(&mut bound.calc_funcs, &input)?;
                bind_exprs(&mut bound.compare_cols, &input)?;
            }
        }
        Ok(())
    }
}

/// Go `PhysicalIndexMergeReader.ResolveIndices`.
impl ResolveIndicesItself for PhysicalIndexMergeReader {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        let input =
            self.base.base.schema().ok_or_else(|| {
                PlanError::internal("IndexMergeReader has no output schema")
            })?;
        // Go's reader and table plan share one schema object, so the
        // expressions are bound in both.
        let bound = has_virtual_columns(input)
            .then(|| {
                let mut schema = input.clone();
                resolve_indices_for_virtual_column(&mut schema.columns, input).map(|()| schema)
            })
            .transpose()?;
        if let Some(plan) = &mut self.table_plan {
            let schema = plan.schema().ok_or_else(|| {
                PlanError::internal("IndexMergeReader table plan has no schema")
            })?;
            if has_virtual_columns(schema) {
                let mut schema = schema.clone();
                resolve_indices_for_virtual_column(&mut schema.columns, input)?;
                plan.base_mut().base.set_schema(Some(schema));
            }
            plan.resolve_indices()?;
        }
        if bound.is_some() {
            self.base.base.set_schema(bound);
        }
        for plan in &mut self.partial_plans_raw {
            plan.resolve_indices()?;
        }
        if let (Some(handle_cols), true) = (&self.handle_cols, self.keep_order) {
            let schema = self.base.base.schema().ok_or_else(|| {
                PlanError::internal("IndexMergeReader has no output schema")
            })?;
            self.handle_cols = Some(handle_cols.resolve_indices(schema).map_err(PlanError::internal)?);
        }
        Ok(())
    }
}

/// Go `Update.ResolveIndices`: the source plan, then the assignments over it.
impl ResolveIndicesItself for PhysicalDmlRoot {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        if let Some(plan) = &mut self.select_plan {
            plan.resolve_indices()?;
            let schema = plan
                .schema()
                .ok_or_else(|| PlanError::internal("DML source has no schema"))?;
            for expression in self.update_expressions.iter_mut().flatten() {
                bind(expression, schema)?;
            }
        }
        Ok(())
    }
}

impl ResolveIndices for PhysicalPlan {
    /// Go resolves children first, then binds expressions against their final schemas.
    fn resolve_indices(&mut self) -> Result<(), PlanError> {
        enum Step {
            Enter(PhysicalPlan),
            // The node, its child count, and its emptied child list kept to
            // hold the resolved children again.
            Exit(PhysicalPlan, usize, Vec<PhysicalPlan>),
        }
        let root = std::mem::replace(self, PhysicalPlan::TableDual(Default::default()));
        let mut work = vec![Step::Enter(root)];
        let mut resolved = Vec::new();
        let mut result = Ok(());
        while let Some(step) = work.pop() {
            match step {
                Step::Enter(mut node) => {
                    let mut children = node.base_mut().take_children();
                    let child_count = children.len();
                    let exit = work.len();
                    work.push(Step::Exit(node, child_count, Vec::new()));
                    work.extend(children.drain(..).rev().map(Step::Enter));
                    if let Step::Exit(_, _, buffer) = &mut work[exit] {
                        *buffer = children;
                    }
                }
                Step::Exit(mut node, child_count, mut children) => {
                    children.extend(resolved.drain(resolved.len() - child_count..));
                    node.set_children(children);
                    // Reassemble every node after an error without binding later siblings.
                    if result.is_ok() {
                        result = node.resolve_indices_itself();
                    }
                    resolved.push(node);
                }
            }
        }
        *self = resolved.pop().expect("resolved root");
        result
    }
}

impl ResolveIndicesItself for PhysicalPlan {
    fn resolve_indices_itself(&mut self) -> Result<(), PlanError> {
        match self {
            Self::ExchangeSender(op) => op.resolve_indices_itself(),
            Self::Expand(op) => op.resolve_indices_itself(),
            Self::UnionScan(op) => op.resolve_indices_itself(),
            Self::Projection(op) => op.resolve_indices_itself(),
            Self::Selection(op) => op.resolve_indices_itself(),
            Self::Sort(op) => op.resolve_indices_itself(),
            Self::NominalSort(op) => op.resolve_indices_itself(),
            Self::HashAgg(op) => op.resolve_indices_itself(),
            Self::StreamAgg(op) => op.resolve_indices_itself(),
            Self::Limit(op) => op.resolve_indices_itself(),
            Self::TopN(op) => op.resolve_indices_itself(),
            Self::HashJoin(op) => op.resolve_indices_itself(),
            Self::MergeJoin(op) => op.resolve_indices_itself(),
            Self::IndexJoin(op) => op.resolve_indices_itself(),
            Self::Apply(op) => op.resolve_indices_itself(),
            Self::Lock(op) => op.resolve_indices_itself(),
            Self::TableReader(op) => op.resolve_indices_itself(),
            Self::IndexReader(op) => op.resolve_indices_itself(),
            Self::IndexLookUpReader(op) => op.resolve_indices_itself(),
            Self::TableScan(op) => op.resolve_indices_itself(),
            Self::Window(op) => op.resolve_indices_itself(),
            Self::IndexMergeReader(op) => op.resolve_indices_itself(),
            Self::Dml(op) => op.resolve_indices_itself(),
            Self::IndexHashJoin(op) => op.physical_index_join.resolve_indices_itself(),
            Self::Shuffle(op) => op.resolve_by_items(),
            Self::IndexScan(_)
            | Self::TableSample(_)
            | Self::MemTable(_)
            | Self::PointGet(_)
            | Self::BatchPointGet(_)
            | Self::LocalIndexLookUp(_)
            | Self::TableDual(_)
            | Self::MaxOneRow(_)
            | Self::CTETable(_)
            | Self::CTEStorage(_)
            | Self::CTESink(_)
            | Self::CTESource(_)
            | Self::Show(_)
            | Self::ShowDDLJobs(_)
            | Self::UnionAll(_)
            | Self::Sequence(_)
            | Self::CalcFoundRows(_)
            | Self::ShuffleReceiver(_)
            | Self::ExchangeReceiver(_)
            // Go's `PhysicalCTE` has no `ResolveIndices`: its parts were bound
            // when the CTE class was optimized, before their projections were
            // eliminated, and are not bound a second time.
            | Self::CTE(_) => Ok(()),
        }
    }
}
