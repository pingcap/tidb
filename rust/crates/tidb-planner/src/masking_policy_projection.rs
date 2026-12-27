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

//! Go `pkg/planner/core/masking_policy_projection.go`: masking policies are
//! applied AT RESULT. Every relational operator keeps comparing raw values;
//! only the final projection evaluates the policies, over raw dependencies
//! the tracer exposes on the intermediate operators.
//!
//! Go's tracer walks shared `base.LogicalPlan` pointers and mutates them in
//! place (it appends raw inputs to child schemas, inserts a match-marker
//! projection under an outer join). Rust plans are an owned tree, so the
//! tracer addresses a plan by its tree ROOT and the child-index PATH from it
//! ([`PlanRef`]): the statement's plan is one root, and each CTE part it reads
//! (`CTEClass.SeedPartLogicalPlan` / `RecursivePartLogicalPlan`) is another.
//! The caches are keyed by plan ID and column unique ID, as Go keys them.

use tidb_planner_core_base::PlanTree;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tidb_goruntime::sync::RwLock;

use tidb_datatype::{Datum, FieldName, FieldType, FieldTypeCode, FieldTypeFlags};
use tidb_expr::collation_derive::{coercibility_of, repertoire_of};
use tidb_expr::column::Column;
use tidb_expr::constant::Constant;
use tidb_expr::expr_util::predicates::is_mutable_effects_expr;
use tidb_expr::expr_util::substitute::{column_substitute_all_from_source, SubstituteOptions};
use tidb_expr::expr_util::{FunctionBuilder, RealFunctionBuilder};
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_expr::simple_expr::{extract_columns, extract_cor_columns};
use tidb_exprctx::Columns;
use tidb_expression_aggregation::AggFuncDesc;
use tidb_infoschema::table_source::TableSource;
use tidb_planner_core_base::{LogicalJoinType, PlanError};
use tidb_planner_core_operator_logicalop::cte::CteClass;
use tidb_planner_core_operator_logicalop::expand::GroupingMode;
use tidb_planner_core_operator_logicalop::join::LogicalJoin;
use tidb_planner_core_operator_logicalop::projection::LogicalProjection;
use tidb_planner_core_operator_logicalop::LogicalPlan;

use crate::plan_builder::from::find_join_full_schema;
use crate::plan_builder::PlanBuilder;

/// Go `maskingResult`: how to display one raw output column. `policy_id` is
/// set only for a policy applied to an otherwise unchanged source column.
#[derive(Clone, Debug)]
pub(crate) struct MaskingResult {
    pub(crate) expr: Expression,
    pub(crate) masked: bool,
    pub(crate) policy_id: i64,
}

impl MaskingResult {
    fn plain(col: &Column) -> Self {
        Self {
            expr: Expression::Column(col.clone()),
            masked: false,
            policy_id: 0,
        }
    }
}

/// Go's two error kinds: `maskingNotPreservedError`, which a predicate
/// projection tolerates, and every other error.
#[derive(Clone, Debug)]
pub(crate) enum MaskingError {
    /// Go `maskingNotPreservedError{shape}`.
    NotPreserved(&'static str),
    Plan(PlanError),
}

impl MaskingError {
    /// Go `maskingNotPreservedError.Error()`.
    pub(crate) fn into_plan_error(self) -> PlanError {
        match self {
            // A plain Go error (not `ErrInternal`), which a view's build
            // turns into `ErrViewInvalid`.
            Self::NotPreserved(shape) => PlanError::from(tidb_terror::MysqlError::unknown(format!(
                "masking policy cannot be preserved through {shape}"
            ))),
            Self::Plan(error) => error,
        }
    }
}

impl From<PlanError> for MaskingError {
    fn from(error: PlanError) -> Self {
        Self::Plan(error)
    }
}

type MaskingOutcome = Result<MaskingResult, (MaskingResult, MaskingError)>;

/// The tree a [`PlanRef`] starts from.
#[derive(Clone)]
enum PlanRoot {
    /// The plan the projection is built over.
    Main,
    /// `CTEClass.SeedPartLogicalPlan`.
    Seed(Arc<RwLock<CteClass>>),
    /// `CTEClass.RecursivePartLogicalPlan`.
    Recursive(Arc<RwLock<CteClass>>),
    /// A copy of an outer plan (Go `m.outerPlan`, `b.maskingOuterPlans`),
    /// the source of correlated columns. A tracer only changes it on a path
    /// that fails, so the copy's changes are never needed.
    Outer(usize),
}

/// A plan, as Go's `base.LogicalPlan` pointer: a root and the child indexes
/// from it.
#[derive(Clone, Debug)]
struct PlanRef {
    root: usize,
    path: Vec<usize>,
}

impl PlanRef {
    fn child(&self, idx: usize) -> Self {
        let mut path = self.path.clone();
        path.push(idx);
        Self {
            root: self.root,
            path,
        }
    }
}

fn node_at<'p>(mut plan: &'p LogicalPlan, path: &[usize]) -> &'p LogicalPlan {
    for &idx in path {
        plan = &plan.children()[idx];
    }
    plan
}

fn node_at_mut<'p>(mut plan: &'p mut LogicalPlan, path: &[usize]) -> &'p mut LogicalPlan {
    for &idx in path {
        plan = &mut plan.base_mut().children_mut()[idx];
    }
    plan
}

fn plan_id(plan: &LogicalPlan) -> i32 {
    plan.base().base.id()
}

fn schema_of(plan: &LogicalPlan) -> Schema {
    plan.schema_or_empty().clone()
}

/// Go `p.Schema()` as a mutable schema: an operator without its own schema
/// shares its child's (`LogicalSequence` its last child's), so Go's
/// `p.Schema().Columns = ...` changes that child's.
fn schema_mut(plan: &mut LogicalPlan) -> &mut Schema {
    if matches!(plan, LogicalPlan::Sequence(_)) {
        let last = plan.children().len() - 1;
        return schema_mut(&mut plan.base_mut().children_mut()[last]);
    }
    if plan.base().base.schema().is_none() && !plan.children().is_empty() {
        return schema_mut(&mut plan.base_mut().children_mut()[0]);
    }
    let base = &mut plan.base_mut().base;
    if base.schema().is_none() {
        base.set_schema(Some(Schema::new(Vec::new())));
    }
    base.schema_mut().expect("set above")
}

/// Go `findJoinFullSchema(p).Contains(col)`.
fn full_schema_contains(plan: &LogicalPlan, col: &Column) -> bool {
    find_join_full_schema(plan).is_some_and(|(schema, _)| schema.contains(col))
}

/// Go `maskingScalarJoin` (`masking_policy_restrict.go`).
pub(crate) fn masking_scalar_join(plan: &LogicalPlan) -> Option<&LogicalJoin> {
    let join = match plan {
        LogicalPlan::Join(join) => join,
        LogicalPlan::Apply(apply) => &apply.join,
        _ => return None,
    };
    matches!(
        join.join_type,
        LogicalJoinType::LeftOuterSemi | LogicalJoinType::AntiLeftOuterSemi
    )
    .then_some(join)
}

/// Go `maskingScalarJoinInputs` (`masking_policy_restrict.go`): the synthetic
/// boolean a scalar IN/ANY subquery produces has no column in either child;
/// its sources are the join's conditions.
pub(crate) fn masking_scalar_join_inputs(plan: &LogicalPlan, idx: usize) -> Option<Vec<Expression>> {
    let join = masking_scalar_join(plan)?;
    if idx + 1 != schema_of(plan).len() {
        return None;
    }
    let mut inputs: Vec<Expression> = join
        .equal_conditions
        .iter()
        .chain(&join.na_eq_conditions)
        .cloned()
        .map(Expression::from)
        .collect();
    inputs.extend(join.left_conditions.iter().cloned());
    inputs.extend(join.right_conditions.iter().cloned());
    inputs.extend(join.other_conditions.iter().cloned());
    Some(inputs)
}

/// Go `maskingNullableChild`.
fn masking_nullable_child(plan: &LogicalPlan, child_idx: usize) -> bool {
    let tp = match plan {
        LogicalPlan::Join(join) => join.join_type,
        LogicalPlan::Apply(apply) => apply.join.join_type,
        _ => return false,
    };
    (tp == LogicalJoinType::LeftOuter && child_idx == 1)
        || (tp == LogicalJoinType::RightOuter && child_idx == 0)
}

/// Go `maskingCTEKey`: a CTE definition, by its shared class, and an output
/// column of it.
type MaskingCteKey = (usize, usize);

fn cte_key(cte: &Arc<RwLock<CteClass>>) -> usize {
    Arc::as_ptr(cte) as usize
}

/// Go `maskingCTEResult`.
#[derive(Clone)]
struct MaskingCteResult {
    err: Option<MaskingError>,
    result: Option<MaskingResult>,
}

/// Go `maskingPolicySource`.
#[derive(Clone)]
struct MaskingPolicySource {
    policy: Option<tidb_model::MaskingPolicyInfo>,
    tbl_info: Option<tidb_model::GoShared<tidb_model::TableInfo>>,
    col_info: Option<tidb_model::GoShared<tidb_model::ColumnInfo>>,
}

/// Go `maskingResultBuilder`.
struct MaskingResultBuilder<'m, 'b, 'a, S: TableSource, C: Columns> {
    b: &'b mut PlanBuilder<'a, S, C>,
    main: &'m mut LogicalPlan,
    /// Go `outerPlan`: the plan a subquery is built for.
    outer: Option<&'m LogicalPlan>,
    /// The copies [`PlanRoot::Outer`] indexes, made the first time a
    /// correlated column is not read from the main plan.
    outers: Option<Vec<LogicalPlan>>,
    roots: Vec<PlanRoot>,
    cache: HashMap<(i32, i64), MaskingResult>,
    join_matches: HashMap<i32, Column>,
    cte_results: HashMap<MaskingCteKey, MaskingCteResult>,
    cte_policies: HashMap<MaskingCteKey, MaskingPolicySource>,
    /// Go `predicate`: the result is only compared by an outer predicate.
    predicate: bool,
}

/// The `TableSource` and session context a tracer reads.
impl<S: TableSource, C: Columns> MaskingResultBuilder<'_, '_, '_, S, C> {
    fn with_plan<R>(&self, r: &PlanRef, f: impl FnOnce(&LogicalPlan) -> R) -> R {
        match &self.roots[r.root] {
            PlanRoot::Main => f(node_at(self.main, &r.path)),
            PlanRoot::Seed(cte) => {
                let guard = cte.read().unwrap_or_else(std::sync::PoisonError::into_inner);
                let root = guard
                    .seed_part_logical_plan
                    .as_deref()
                    .expect("a traced seed part exists");
                f(node_at(root, &r.path))
            }
            PlanRoot::Recursive(cte) => {
                let guard = cte.read().unwrap_or_else(std::sync::PoisonError::into_inner);
                let root = guard
                    .recursive_part_logical_plan
                    .as_deref()
                    .expect("a traced recursive part exists");
                f(node_at(root, &r.path))
            }
            PlanRoot::Outer(idx) => f(node_at(&self.outers.as_ref().expect("outer copies exist")[*idx], &r.path)),
        }
    }

    fn with_plan_mut<R>(&mut self, r: &PlanRef, f: impl FnOnce(&mut LogicalPlan) -> R) -> R {
        match &self.roots[r.root] {
            PlanRoot::Main => f(node_at_mut(self.main, &r.path)),
            PlanRoot::Seed(cte) => {
                let mut guard = cte.write().unwrap_or_else(std::sync::PoisonError::into_inner);
                let root = guard
                    .seed_part_logical_plan
                    .as_deref_mut()
                    .expect("a traced seed part exists");
                f(node_at_mut(root, &r.path))
            }
            PlanRoot::Recursive(cte) => {
                let mut guard = cte.write().unwrap_or_else(std::sync::PoisonError::into_inner);
                let root = guard
                    .recursive_part_logical_plan
                    .as_deref_mut()
                    .expect("a traced recursive part exists");
                f(node_at_mut(root, &r.path))
            }
            PlanRoot::Outer(idx) => {
                let idx = *idx;
                f(node_at_mut(&mut self.outers.as_mut().expect("outer copies exist")[idx], &r.path))
            }
        }
    }

    /// The root of a CTE part, `None` when the CTE has no such part.
    fn cte_root(&mut self, cte: &Arc<RwLock<CteClass>>, recursive: bool) -> Option<PlanRef> {
        {
            let guard = cte.read().unwrap_or_else(std::sync::PoisonError::into_inner);
            let present = if recursive {
                guard.recursive_part_logical_plan.is_some()
            } else {
                guard.seed_part_logical_plan.is_some()
            };
            if !present {
                return None;
            }
        }
        let found = self.roots.iter().position(|root| match (root, recursive) {
            (PlanRoot::Seed(c), false) | (PlanRoot::Recursive(c), true) => Arc::ptr_eq(c, cte),
            _ => false,
        });
        let root = found.unwrap_or_else(|| {
            self.roots.push(if recursive {
                PlanRoot::Recursive(Arc::clone(cte))
            } else {
                PlanRoot::Seed(Arc::clone(cte))
            });
            self.roots.len() - 1
        });
        Some(PlanRef {
            root,
            path: Vec::new(),
        })
    }

    fn function_builder(&self) -> RealFunctionBuilder<'_, C> {
        RealFunctionBuilder::new(self.b.ctx)
    }

    fn new_function(
        &self,
        name: &str,
        ret_type: FieldType,
        args: Vec<Expression>,
    ) -> Result<Expression, MaskingError> {
        self.function_builder()
            .new_function(name, Some(ret_type), args)
            .map_err(|error| MaskingError::Plan(PlanError::internal(error.reason)))
    }

    /// Go `maskingResultBuilder.column`.
    fn column(&mut self, p: &PlanRef, col: &Column) -> MaskingOutcome {
        let key = (self.with_plan(p, plan_id), col.unique_id);
        if let Some(result) = self.cache.get(&key) {
            return Ok(result.clone());
        }
        let result = self.build_column(p, col)?;
        self.cache.insert(key, result.clone());
        Ok(result)
    }

    /// Go `maskingResultBuilder.buildColumn`.
    fn build_column(&mut self, p: &PlanRef, col: &Column) -> MaskingOutcome {
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/planner/core/maskingTraceColumn", &mut ());
        let plain = MaskingResult::plain(col);
        let (idx, in_full_schema) = self.with_plan(p, |plan| {
            (schema_of(plan).column_index(col), full_schema_contains(plan, col))
        });
        if idx < 0 {
            // USING/NATURAL joins retain table-qualified common columns only in
            // FullSchema. Their source is still available in the join's children.
            if in_full_schema {
                return self.pass_through(p, col);
            }
            return Ok(plain);
        }
        let idx = idx as usize;
        if let Some(inputs) = self.with_plan(p, |plan| masking_scalar_join_inputs(plan, idx)) {
            for input in &inputs {
                let result = self.expr(p, input).map_err(|(_, err)| (plain.clone(), err))?;
                if result.masked {
                    return Err((plain, MaskingError::NotPreserved("scalar subquery comparison")));
                }
            }
            return Ok(plain);
        }
        enum Kind {
            Projection(Expression),
            Aggregation,
            UnionAll,
            Cte(Arc<RwLock<CteClass>>),
            DataSource,
            Window,
            Expand,
            Other,
        }
        let kind = self.with_plan(p, |plan| match plan {
            LogicalPlan::Projection(proj) => Kind::Projection(proj.exprs[idx].clone()),
            LogicalPlan::Aggregation(_) => Kind::Aggregation,
            LogicalPlan::UnionAll(_) => Kind::UnionAll,
            LogicalPlan::CTE(cte) => match &cte.cte {
                Some(class) => Kind::Cte(Arc::clone(class)),
                None => Kind::Other,
            },
            LogicalPlan::DataSource(_) => Kind::DataSource,
            LogicalPlan::Window(_) => Kind::Window,
            LogicalPlan::Expand(_) => Kind::Expand,
            _ => Kind::Other,
        });
        match kind {
            Kind::Projection(expr) => {
                let mut result = self
                    .expr(&p.child(0), &expr)
                    .map_err(|(_, err)| (plain.clone(), err))?;
                if !result.masked {
                    return Ok(plain);
                }
                result.expr = self
                    .project_inputs(p, &result.expr)
                    .map_err(|err| (plain.clone(), err))?;
                Ok(result)
            }
            Kind::Aggregation => self.aggregate(p, idx),
            Kind::UnionAll => self.union(p, idx),
            Kind::Cte(cte) => self.cte(p, &cte, idx),
            Kind::DataSource => {
                let source = self.find_masking_policy(p, col).map_err(|err| (plain.clone(), err))?;
                let (Some(policy), Some(tbl_info), Some(col_info)) =
                    (source.policy, source.tbl_info, source.col_info)
                else {
                    return Ok(plain);
                };
                if policy.status != tidb_model::MaskingPolicyStatus::ENABLE {
                    return Ok(plain);
                }
                let (expr, placeholder) = self
                    .b
                    .get_masking_policy_expr(&policy, &tbl_info, &col_info)
                    .map_err(|err| (plain.clone(), MaskingError::Plan(err)))?;
                let expr = self
                    .substitute(
                        &expr,
                        &Schema::new(vec![placeholder]),
                        &[Expression::Column(col.clone())],
                    )
                    .map_err(|err| (plain.clone(), err))?;
                Ok(MaskingResult {
                    expr,
                    masked: true,
                    policy_id: policy.id,
                })
            }
            Kind::Window => self.window(p, col, idx),
            Kind::Expand => self.expand(p, col),
            Kind::Other => self.pass_through(p, col),
        }
    }

    /// Go `maskingResultBuilder.passThrough`: the result of a column that a
    /// row-preserving operator inherits from one of its children.
    fn pass_through(&mut self, p: &PlanRef, col: &Column) -> MaskingOutcome {
        let plain = MaskingResult::plain(col);
        let child_count = self.with_plan(p, |plan| plan.children().len());
        for child_idx in 0..child_count {
            let child = p.child(child_idx);
            let provides = self.with_plan(&child, |plan| {
                schema_of(plan).contains(col) || full_schema_contains(plan, col)
            });
            if !provides {
                continue;
            }
            let mut result = self.column(&child, col).map_err(|(_, err)| (plain.clone(), err))?;
            if !result.masked {
                return Ok(plain);
            }
            // Row-preserving operators inherit their child's schema. For joins,
            // dependencies of a derived output may need explicit propagation.
            let inputs = extract_columns(&result.expr);
            let mut replacements = Vec::with_capacity(inputs.len());
            for input in &inputs {
                let input_idx = self.with_plan(p, |plan| schema_of(plan).column_index(input));
                let column = if input_idx < 0 {
                    let mut output = input.clone();
                    if let Some(tp) = &mut output.ret_type {
                        tp.del_flag(FieldTypeFlags::NOT_NULL);
                    }
                    let at = self.with_plan_mut(p, |plan| append_masking_input(plan, output));
                    self.with_plan(p, |plan| schema_of(plan).columns[at].clone())
                } else {
                    self.with_plan(p, |plan| schema_of(plan).columns[input_idx as usize].clone())
                };
                replacements.push(Expression::Column(column));
            }
            result.expr = self
                .substitute(&result.expr, &Schema::new(inputs), &replacements)
                .map_err(|err| (plain.clone(), err))?;
            // A derived value was evaluated below the join and must retain its
            // NULL extension. A direct source column still applies its policy to
            // the value exposed by the join, as for other AT RESULT expressions.
            if result.policy_id == 0 && self.with_plan(p, |plan| masking_nullable_child(plan, child_idx)) {
                result.expr = self
                    .preserve_outer_join_null(p, child_idx, result.expr)
                    .map_err(|err| (plain.clone(), err))?;
            }
            return Ok(result);
        }
        Ok(plain)
    }

    /// Go `maskingResultBuilder.preserveOuterJoinNull`.
    fn preserve_outer_join_null(
        &mut self,
        p: &PlanRef,
        child_idx: usize,
        expr: Expression,
    ) -> Result<Expression, MaskingError> {
        let id = self.with_plan(p, plan_id);
        let marker = if let Some(marker) = self.join_matches.get(&id) {
            marker.clone()
        } else {
            let one = Constant::new_one();
            let one_type = one.ret_type.clone().expect("NewOne has a type");
            let col = Column::new(self.b.column_ids.alloc(), one_type.into_inner());
            let query_block_offset = self.with_plan(p, |plan| plan.base().base.query_block_offset());
            let base = tidb_planner_core_operator_logicalop::BaseLogicalPlan::new(
                self.b.plan_ids,
                LogicalProjection::TYPE,
                query_block_offset,
            );
            let col_for_proj = col.clone();
            self.with_plan_mut(p, move |plan| {
                let mut children = plan.base_mut().take_children();
                let child = children.remove(child_idx);
                let child_schema = schema_of(&child);
                let mut exprs: Vec<Expression> =
                    child_schema.columns.iter().cloned().map(Expression::Column).collect();
                exprs.push(Expression::Constant(one));
                let mut proj = LogicalProjection::new(base, exprs);
                let mut schema = child_schema;
                schema.append([col_for_proj]);
                let mut names = child.output_names().to_vec();
                names.push(FieldName::default());
                proj.base.base.set_schema(Some(schema));
                proj.base.base.set_output_names(names);
                proj.base.set_children(vec![child]);
                children.insert(child_idx, LogicalPlan::Projection(Box::new(proj)));
                plan.base_mut().set_children(children);
            });
            let mut marker = col;
            if let Some(tp) = &mut marker.ret_type {
                tp.del_flag(FieldTypeFlags::NOT_NULL);
            }
            let marker_for_join = marker.clone();
            self.with_plan_mut(p, move |plan| append_masking_input(plan, marker_for_join));
            self.join_matches.insert(id, marker.clone());
            marker
        };
        let missing = self.new_function(
            "isnull",
            FieldType::new(FieldTypeCode::Tiny),
            vec![Expression::Column(marker)],
        )?;
        let mut tp = expr.static_type().cloned().unwrap_or_else(|| FieldType::new(FieldTypeCode::Null));
        tp.del_flag(FieldTypeFlags::NOT_NULL);
        self.new_function(
            "if",
            tp,
            vec![missing, Expression::Constant(Constant::new_null()), expr],
        )
    }

    /// Go `maskingResultBuilder.expr`.
    fn expr(&mut self, p: &PlanRef, expr: &Expression) -> MaskingOutcome {
        let failed = |err| {
            (
                MaskingResult {
                    expr: expr.clone(),
                    masked: false,
                    policy_id: 0,
                },
                err,
            )
        };
        for cor in extract_cor_columns(expr) {
            let Some(outer) = self.correlated_source(&cor.column) else {
                return Err(failed(MaskingError::NotPreserved("scalar subquery")));
            };
            let result = self.column(&outer, &cor.column)?;
            if result.masked {
                return Err((result, MaskingError::NotPreserved("scalar subquery")));
            }
        }
        if let Expression::Column(col) = expr {
            return self.column(p, col);
        }
        let cols = extract_columns(expr);
        let mut replacements = Vec::with_capacity(cols.len());
        let mut result = MaskingResult {
            expr: expr.clone(),
            masked: false,
            policy_id: 0,
        };
        for col in &cols {
            let input = self.column(p, col).map_err(|(_, err)| (result.clone(), err))?;
            replacements.push(input.expr);
            result.masked |= input.masked;
        }
        if result.masked {
            // Rebuilding a result must not evaluate RAND, variable assignments or
            // other mutable expressions a second time after sorting/filtering.
            if is_mutable_effects_expr(expr) {
                return Err((result, MaskingError::NotPreserved("mutable expression")));
            }
            result.expr = self
                .substitute(expr, &Schema::new(cols), &replacements)
                .map_err(|err| (result.clone(), err))?;
        }
        Ok(result)
    }

    /// Go `maskingResultBuilder.projectInputs`: raw inputs, never masked
    /// values, reach the final projection.
    fn project_inputs(&mut self, p: &PlanRef, expr: &Expression) -> Result<Expression, MaskingError> {
        let cols = extract_columns(expr);
        let replacements = self.with_plan_mut(p, |plan| {
            let LogicalPlan::Projection(proj) = plan else {
                unreachable!("projectInputs is called on a projection");
            };
            let mut replacements = Vec::with_capacity(cols.len());
            for col in &cols {
                let schema = schema_of(&LogicalPlan::Projection(proj.clone()));
                let found = proj.exprs.iter().enumerate().find_map(|(j, projected)| match projected {
                    Expression::Column(source) if source.unique_id == col.unique_id => {
                        Some(schema.columns[j].clone())
                    }
                    _ => None,
                });
                let replacement = found.unwrap_or_else(|| {
                    proj.exprs.push(Expression::Column(col.clone()));
                    let mut names = proj.base.base.output_names().to_vec();
                    names.push(FieldName::default());
                    let mut schema = proj.base.base.schema().cloned().unwrap_or_default();
                    schema.append([col.clone()]);
                    proj.base.base.set_schema(Some(schema));
                    proj.base.base.set_output_names(names);
                    col.clone()
                });
                replacements.push(Expression::Column(replacement));
            }
            replacements
        });
        self.substitute(expr, &Schema::new(cols), &replacements)
    }

    /// Go `maskingResultBuilder.substitute`: a policy may return another type
    /// than its column.
    fn substitute(
        &self,
        expr: &Expression,
        schema: &Schema,
        replacements: &[Expression],
    ) -> Result<Expression, MaskingError> {
        let builder = self.function_builder();
        let opts = SubstituteOptions::new(&builder);
        let (failed, result) = column_substitute_all_from_source(expr, schema, replacements, &opts)
            .map_err(|error| MaskingError::Plan(PlanError::eval(error)))?;
        if failed {
            return Err(MaskingError::NotPreserved("expression substitution"));
        }
        Ok(result)
    }

    /// Go `maskingResultBuilder.correlatedSource`: the plan whose output a
    /// correlated column reads, among the plans being built.
    ///
    /// Go searches `outerPlan`, the root plan, then `b.maskingOuterPlans`; a
    /// column has one source, so the root plan is searched first here.
    fn correlated_source(&mut self, col: &Column) -> Option<PlanRef> {
        let root = PlanRef {
            root: 0,
            path: Vec::new(),
        };
        if let Some(source) = self.find_correlated(&root, col) {
            return Some(source);
        }
        if self.outers.is_none() {
            let copies: Vec<LogicalPlan> = self
                .outer
                .into_iter()
                .cloned()
                .chain(self.b.masking_outer_plans.iter().flatten().cloned())
                .collect();
            for idx in 0..copies.len() {
                self.roots.push(PlanRoot::Outer(idx));
            }
            self.outers = Some(copies);
        }
        let roots: Vec<usize> = (0..self.roots.len())
            .filter(|idx| matches!(self.roots[*idx], PlanRoot::Outer(_)))
            .collect();
        roots.into_iter().find_map(|root| {
            self.find_correlated(
                &PlanRef {
                    root,
                    path: Vec::new(),
                },
                col,
            )
        })
    }

    fn find_correlated(&mut self, p: &PlanRef, col: &Column) -> Option<PlanRef> {
        let (contains, children, cte) = self.with_plan(p, |plan| {
            let cte = match plan {
                LogicalPlan::CTE(cte) => cte.cte.clone(),
                _ => None,
            };
            (schema_of(plan).contains(col), plan.children().len(), cte)
        });
        if contains {
            return Some(p.clone());
        }
        for idx in 0..children {
            if let Some(source) = self.find_correlated(&p.child(idx), col) {
                return Some(source);
            }
        }
        if let Some(cte) = cte {
            let seed = self.cte_root(&cte, false)?;
            return self.find_correlated(&seed, col);
        }
        None
    }

    /// Go `maskingResultBuilder.aggregate`.
    fn aggregate(&mut self, p: &PlanRef, idx: usize) -> MaskingOutcome {
        let (col, agg) = self.with_plan(p, |plan| {
            let LogicalPlan::Aggregation(aggregation) = plan else {
                unreachable!("aggregate is called on an aggregation");
            };
            (schema_of(plan).columns[idx].clone(), aggregation.agg_funcs[idx].clone())
        });
        let plain = MaskingResult::plain(&col);
        let name = agg.base.name.as_str();
        for arg in &agg.base.args {
            let mut result = self
                .expr(&p.child(0), arg)
                .map_err(|(_, err)| (plain.clone(), err))?;
            if !result.masked {
                continue;
            }
            if name == "firstrow" {
                result.expr = self
                    .aggregate_inputs(p, &result.expr)
                    .map_err(|err| (plain.clone(), err))?;
                return Ok(result);
            }
            let min_max = name == "max" || name == "min";
            if min_max && self.predicate {
                // Predicates compare the MIN/MAX of a subquery with its original value.
                return Ok(plain);
            }
            if min_max && result.policy_id != 0 {
                // MIN/MAX select an original value. Apply its policy after the raw
                // aggregate rather than changing comparisons inside the aggregate.
                let Expression::Column(arg_col) = arg else {
                    return Err((plain, MaskingError::NotPreserved("aggregate")));
                };
                result.expr = self
                    .substitute(
                        &result.expr,
                        &Schema::new(vec![arg_col.clone()]),
                        &[Expression::Column(col.clone())],
                    )
                    .map_err(|err| (plain.clone(), err))?;
                return Ok(result);
            }
            return Err((plain, MaskingError::NotPreserved("aggregate")));
        }
        Ok(plain)
    }

    /// Go `maskingResultBuilder.aggregateInputs`.
    fn aggregate_inputs(&mut self, p: &PlanRef, expr: &Expression) -> Result<Expression, MaskingError> {
        let cols = extract_columns(expr);
        let mut replacements = Vec::with_capacity(cols.len());
        for col in &cols {
            let found = self.with_plan(p, |plan| {
                let LogicalPlan::Aggregation(aggregation) = plan else {
                    unreachable!("aggregateInputs is called on an aggregation");
                };
                let schema = schema_of(plan);
                aggregation.agg_funcs.iter().enumerate().find_map(|(j, agg)| {
                    match (agg.base.name.as_str(), agg.base.args.as_slice()) {
                        ("firstrow", [Expression::Column(source)]) if source.unique_id == col.unique_id => {
                            Some(schema.columns[j].clone())
                        }
                        _ => None,
                    }
                })
            });
            if let Some(found) = found {
                replacements.push(Expression::Column(found));
                continue;
            }
            // Keep DISTINCT/grouping keys unchanged. Auxiliary first_row inputs
            // preserve raw expression dependencies without splitting any group.
            let mut agg = AggFuncDesc::new(self.b.ctx, "firstrow", vec![Expression::Column(col.clone())], false)
                .map_err(|error| MaskingError::Plan(PlanError::internal(format!("{error:?}"))))?;
            let has_group_by = self.with_plan(p, |plan| match plan {
                LogicalPlan::Aggregation(aggregation) => !aggregation.group_by_items.is_empty(),
                _ => false,
            });
            agg.update_not_null_flag_4_ret_type(has_group_by, false)
                .map_err(|error| MaskingError::Plan(PlanError::internal(format!("{error:?}"))))?;
            let mut output = col.clone();
            output.unique_id = self.b.column_ids.alloc();
            output.clean_hash_code();
            output.ret_type = Some(tidb_datatype::SharedFieldType::new(agg.base.ret_type.clone()));
            let appended = output.clone();
            self.with_plan_mut(p, move |plan| {
                let LogicalPlan::Aggregation(aggregation) = plan else {
                    unreachable!("aggregateInputs is called on an aggregation");
                };
                aggregation.agg_funcs.push(agg);
                let mut names = aggregation.base.base.output_names().to_vec();
                names.push(FieldName::default());
                let mut schema = aggregation.base.base.schema().cloned().unwrap_or_default();
                schema.append([appended]);
                aggregation.base.base.set_schema(Some(schema));
                aggregation.base.base.set_output_names(names);
            });
            replacements.push(Expression::Column(output));
        }
        self.substitute(expr, &Schema::new(cols), &replacements)
    }

    /// Go `maskingResultBuilder.union`.
    fn union(&mut self, p: &PlanRef, idx: usize) -> MaskingOutcome {
        let col = self.with_plan(p, |plan| schema_of(plan).columns[idx].clone());
        if self.predicate {
            return self.predicate_union(p, idx);
        }
        let mut result = MaskingResult::plain(&col);
        let children = self.with_plan(p, |plan| plan.children().len());
        for i in 0..children {
            let child = p.child(i);
            let input = self.with_plan(&child, |plan| schema_of(plan).columns[idx].clone());
            let mut branch = self.column(&child, &input).map_err(|(_, err)| (result.clone(), err))?;
            // Until operand provenance can be represented through de-duplication,
            // only an unchanged column with the same policy in every branch is safe.
            if (i > 0 && (result.masked != branch.masked || result.policy_id != branch.policy_id))
                || (branch.masked && branch.policy_id == 0)
            {
                return Err((result, MaskingError::NotPreserved("UNION")));
            }
            if branch.masked {
                branch.expr = self
                    .substitute(
                        &branch.expr,
                        &Schema::new(vec![input]),
                        &[Expression::Column(col.clone())],
                    )
                    .map_err(|err| (result.clone(), err))?;
                if i > 0 && !result.expr.equal(&branch.expr) {
                    return Err((result, MaskingError::NotPreserved("UNION")));
                }
                result = branch;
            }
        }
        Ok(result)
    }

    /// Go `maskingResultBuilder.predicateUnion`: the policy of the first branch
    /// whose output is computed from a protected column applies to the whole
    /// UNION column, so a predicate compares every value of it with the
    /// masked form.
    fn predicate_union(&mut self, p: &PlanRef, idx: usize) -> MaskingOutcome {
        let col = self.with_plan(p, |plan| schema_of(plan).columns[idx].clone());
        let plain = MaskingResult::plain(&col);
        let source = self
            .predicate_policy_source(p, &col)
            .map_err(|err| (plain.clone(), err))?;
        let (Some(policy), Some(tbl_info), Some(col_info)) = (source.policy, source.tbl_info, source.col_info)
        else {
            return Ok(plain);
        };
        let (expr, placeholder) = self
            .b
            .get_masking_policy_expr(&policy, &tbl_info, &col_info)
            .map_err(|err| (plain.clone(), MaskingError::Plan(err)))?;
        let expr = self
            .substitute(&expr, &Schema::new(vec![placeholder]), &[Expression::Column(col)])
            .map_err(|err| (plain.clone(), err))?;
        Ok(MaskingResult {
            expr,
            masked: true,
            policy_id: policy.id,
        })
    }

    /// Go `maskingResultBuilder.predicatePolicySource`: the first enabled
    /// policy of a table column that `col` is computed from by row-level
    /// expressions.
    fn predicate_policy_source(
        &mut self,
        p: &PlanRef,
        col: &Column,
    ) -> Result<MaskingPolicySource, MaskingError> {
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/planner/core/maskingTraceColumn", &mut ());
        let none = MaskingPolicySource {
            policy: None,
            tbl_info: None,
            col_info: None,
        };
        let (idx, in_full_schema) = self.with_plan(p, |plan| {
            (schema_of(plan).column_index(col), full_schema_contains(plan, col))
        });
        if idx < 0 {
            // USING/NATURAL joins retain table-qualified common columns only in
            // FullSchema. Their source is still available in the join's children.
            if !in_full_schema {
                return Ok(none);
            }
            return self.predicate_policy_source_from_children(p, &[col.clone()]);
        }
        let idx = idx as usize;
        enum Next {
            DataSource,
            Inputs(Vec<Column>),
            Window(Option<Column>),
            Union(usize),
            Cte(Arc<RwLock<CteClass>>),
            None,
        }
        let next = self.with_plan(p, |plan| match plan {
            LogicalPlan::DataSource(_) => Next::DataSource,
            LogicalPlan::Projection(proj) => match proj.exprs.get(idx) {
                Some(expr) => Next::Inputs(extract_columns(expr)),
                None => Next::None,
            },
            // Grouping columns pass through FIRST_ROW; other aggregates do not
            // carry a policy.
            LogicalPlan::Aggregation(aggregation) => match aggregation.agg_funcs.get(idx) {
                Some(agg) if agg.base.name == "firstrow" => {
                    Next::Inputs(agg.base.args.iter().flat_map(extract_columns).collect())
                }
                _ => Next::None,
            },
            LogicalPlan::Window(_) => {
                let child = &plan.children()[0];
                let child_schema = schema_of(child);
                Next::Window(child_schema.columns.get(idx).cloned())
            }
            LogicalPlan::UnionAll(_) => Next::Union(plan.children().len()),
            LogicalPlan::CTE(cte) => match &cte.cte {
                Some(class) => Next::Cte(Arc::clone(class)),
                None => Next::None,
            },
            _ => Next::Inputs(vec![col.clone()]),
        });
        match next {
            Next::DataSource => {
                let source = self.find_masking_policy(p, col)?;
                match &source.policy {
                    Some(policy) if policy.status == tidb_model::MaskingPolicyStatus::ENABLE => Ok(source),
                    _ => Ok(none),
                }
            }
            Next::Inputs(inputs) => self.predicate_policy_source_from_children(p, &inputs),
            Next::Window(Some(child_col)) => self.predicate_policy_source(&p.child(0), &child_col),
            Next::Window(None) | Next::None => Ok(none),
            Next::Union(children) => {
                for i in 0..children {
                    let child = p.child(i);
                    let input = self.with_plan(&child, |plan| schema_of(plan).columns[idx].clone());
                    let source = self.predicate_policy_source(&child, &input)?;
                    if source.policy.is_some() {
                        return Ok(source);
                    }
                }
                Ok(none)
            }
            Next::Cte(cte) => {
                // A materialized CTE outputs its seed columns by position. A recursive
                // CTE cannot carry a policy; see cte.
                let recursive = cte
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .recursive_part_logical_plan
                    .is_some();
                if recursive {
                    return Ok(none);
                }
                let Some(seed) = self.cte_root(&cte, false) else {
                    return Ok(none);
                };
                let Some(seed_col) = self.with_plan(&seed, |plan| schema_of(plan).columns.get(idx).cloned()) else {
                    return Ok(none);
                };
                let key = (cte_key(&cte), idx);
                if let Some(source) = self.cte_policies.get(&key) {
                    return Ok(source.clone());
                }
                let source = self.predicate_policy_source(&seed, &seed_col)?;
                self.cte_policies.insert(key, source.clone());
                Ok(source)
            }
        }
    }

    /// Go `maskingResultBuilder.predicatePolicySourceFromChildren`.
    fn predicate_policy_source_from_children(
        &mut self,
        p: &PlanRef,
        inputs: &[Column],
    ) -> Result<MaskingPolicySource, MaskingError> {
        let children = self.with_plan(p, |plan| plan.children().len());
        for input in inputs {
            for i in 0..children {
                let child = p.child(i);
                let provides = self.with_plan(&child, |plan| {
                    schema_of(plan).contains(input) || full_schema_contains(plan, input)
                });
                if !provides {
                    continue;
                }
                let source = self.predicate_policy_source(&child, input)?;
                if source.policy.is_some() {
                    return Ok(source);
                }
            }
        }
        Ok(MaskingPolicySource {
            policy: None,
            tbl_info: None,
            col_info: None,
        })
    }

    /// Go `maskingResultBuilder.cte`.
    fn cte(&mut self, p: &PlanRef, cte: &Arc<RwLock<CteClass>>, idx: usize) -> MaskingOutcome {
        let key = (cte_key(cte), idx);
        let traced = if let Some(traced) = self.cte_results.get(&key) {
            traced.clone()
        } else {
            let traced = self.trace_cte(cte, idx);
            if let Some(err @ MaskingError::Plan(_)) = &traced.err {
                let col = self.with_plan(p, |plan| schema_of(plan).columns[idx].clone());
                return Err((MaskingResult::plain(&col), err.clone()));
            }
            self.cte_results.insert(key, traced.clone());
            traced
        };
        // Bind the definition's result to the output column of this consumer.
        let col = self.with_plan(p, |plan| schema_of(plan).columns[idx].clone());
        let plain = MaskingResult::plain(&col);
        if let Some(err) = traced.err {
            return Err((plain, err));
        }
        let mut result = traced.result.expect("a traced CTE without error has a result");
        if !result.masked {
            return Ok(plain);
        }
        let seed = self.cte_root(cte, false).expect("a traced CTE has a seed part");
        let input = self.with_plan(&seed, |plan| schema_of(plan).columns[idx].clone());
        result.expr = self
            .substitute(&result.expr, &Schema::new(vec![input]), &[Expression::Column(col.clone())])
            .map_err(|err| (result.clone(), err))?;
        if extract_columns(&result.expr)
            .iter()
            .any(|dep| dep.unique_id != col.unique_id)
        {
            return Err((result, MaskingError::NotPreserved("materialized CTE")));
        }
        Ok(result)
    }

    /// Go `maskingResultBuilder.traceCTE`: the result of an output column of a
    /// CTE definition in terms of its seed column.
    fn trace_cte(&mut self, cte: &Arc<RwLock<CteClass>>, idx: usize) -> MaskingCteResult {
        // The seed and recursive parts are shared by every consumer of the CTE and
        // must keep its columns. Tracing them may expose raw inputs on their plans,
        // so they are restored whatever the outcome; a result that is preserved
        // depends only on the seed column.
        let snapshot = {
            let guard = cte.read().unwrap_or_else(std::sync::PoisonError::into_inner);
            (
                guard.seed_part_logical_plan.clone(),
                guard.recursive_part_logical_plan.clone(),
            )
        };
        let traced = self.trace_cte_parts(cte, idx);
        self.restore_cte(cte, snapshot);
        traced
    }

    fn trace_cte_parts(&mut self, cte: &Arc<RwLock<CteClass>>, idx: usize) -> MaskingCteResult {
        let failed = |err| MaskingCteResult {
            err: Some(err),
            result: None,
        };
        let Some(seed) = self.cte_root(cte, false) else {
            return MaskingCteResult {
                err: None,
                result: None,
            };
        };
        let seed_col = self.with_plan(&seed, |plan| schema_of(plan).columns[idx].clone());
        let result = match self.column(&seed, &seed_col) {
            Ok(result) => result,
            Err((_, err)) => return failed(err),
        };
        if let Some(recursive) = self.cte_root(cte, true) {
            let rec_col = self.with_plan(&recursive, |plan| schema_of(plan).columns[idx].clone());
            let branch = match self.column(&recursive, &rec_col) {
                Ok(branch) => branch,
                Err((_, err)) => return failed(err),
            };
            if result.masked || branch.masked {
                return failed(MaskingError::NotPreserved("recursive CTE"));
            }
        }
        if result.masked && result.policy_id == 0 {
            return failed(MaskingError::NotPreserved("materialized CTE"));
        }
        MaskingCteResult {
            err: None,
            result: Some(result),
        }
    }

    /// Go `maskingPlanSnapshot.restore`: undoes the changes of tracing. A
    /// result refers only to the output columns of its plan, so it remains
    /// valid unless it refers to a raw input tracing exposed on that plan.
    fn restore_cte(
        &mut self,
        cte: &Arc<RwLock<CteClass>>,
        (seed, recursive): (Option<Box<LogicalPlan>>, Option<Box<LogicalPlan>>),
    ) {
        let mut schemas: HashMap<i32, Schema> = HashMap::new();
        for part in [&seed, &recursive].into_iter().flatten() {
            part.walk_preorder(&mut |plan| {
                schemas.insert(plan_id(plan), schema_of(plan));
            });
        }
        {
            let mut guard = cte.write().unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.seed_part_logical_plan = seed;
            guard.recursive_part_logical_plan = recursive;
        }
        for id in schemas.keys() {
            self.join_matches.remove(id);
        }
        self.cache.retain(|(plan, _), result| {
            schemas
                .get(plan)
                .is_none_or(|schema| extract_columns(&result.expr).iter().all(|dep| schema.contains(dep)))
        });
    }

    /// Go `maskingResultBuilder.window` (the `*logicalop.LogicalWindow` arm).
    fn window(&mut self, p: &PlanRef, col: &Column, idx: usize) -> MaskingOutcome {
        let plain = MaskingResult::plain(col);
        let child = p.child(0);
        let child_len = self.with_plan(&child, |plan| schema_of(plan).len());
        if idx < child_len {
            let (window_columns, window_names) = self.with_plan(p, |plan| {
                let LogicalPlan::Window(window) = plan else {
                    unreachable!("window is called on a window");
                };
                let schema = schema_of(plan);
                (
                    window.get_window_result_columns(&schema).to_vec(),
                    plan.output_names().get(child_len..).unwrap_or_default().to_vec(),
                )
            });
            let result = self.column(&child, col).map_err(|(_, err)| (plain.clone(), err))?;
            if !result.masked {
                return Ok(plain);
            }
            // Raw dependencies added to the child must precede window outputs;
            // window column pruning identifies its results at the schema's end.
            let (child_schema, child_names) =
                self.with_plan(&child, |plan| (schema_of(plan), plan.output_names().to_vec()));
            self.with_plan_mut(p, move |plan| {
                let mut schema = child_schema;
                schema.append(window_columns);
                let mut names = child_names;
                names.extend(window_names);
                plan.base_mut().base.set_schema(Some(schema));
                plan.set_output_names(names);
            });
            return Ok(result);
        }
        // Window outputs have no source-column identity. Keep their arguments
        // raw for relational processing, but reject protected result values.
        let args = self.with_plan(p, |plan| {
            let LogicalPlan::Window(window) = plan else {
                unreachable!("window is called on a window");
            };
            window.window_func_descs[idx - child_len].base.args.clone()
        });
        for arg in &args {
            let result = self.expr(&child, arg).map_err(|(_, err)| (plain.clone(), err))?;
            if result.masked {
                return Err((plain, MaskingError::NotPreserved("window function")));
            }
        }
        Ok(plain)
    }

    /// Go `maskingResultBuilder.buildColumn`'s `*logicalop.LogicalExpand` arm.
    fn expand(&mut self, p: &PlanRef, col: &Column) -> MaskingOutcome {
        let mut result = self.pass_through(p, col)?;
        let plain = MaskingResult::plain(col);
        let (is_grouping_col, gid, null_gid_values) = self.with_plan(p, |plan| {
            let LogicalPlan::Expand(expand) = plan else {
                unreachable!("expand is called on an expand");
            };
            let is_grouping_col = expand
                .distinct_group_by_col
                .iter()
                .any(|c| c.unique_id == col.unique_id);
            // Grouping-set levels that do not group on this column set it to NULL.
            let mut seen = HashSet::new();
            let mut values = Vec::new();
            for (offset, grouping_set) in expand.rollup_grouping_sets.0.iter().enumerate() {
                if grouping_set.all_col_ids().has(col.unique_id) {
                    continue;
                }
                let mut gid = expand.generate_grouping_id_mode_bit_and(grouping_set);
                if expand.grouping_mode == Some(GroupingMode::NumericSet) {
                    gid = expand
                        .generate_grouping_id_increment_mode_numeric_set(offset)
                        .unwrap_or(gid);
                }
                if seen.insert(gid) {
                    values.push(gid);
                }
            }
            (is_grouping_col, expand.gid.as_deref().cloned(), values)
        });
        if !result.masked || !is_grouping_col {
            return Ok(result);
        }
        // The masked value is rebuilt from raw inputs that Expand keeps, so it
        // must follow those levels back to NULL. The levels are identified by
        // the grouping ID, so a NULL already present in the data still goes
        // through the policy.
        let Some(gid) = gid else {
            return Ok(result);
        };
        if null_gid_values.is_empty() {
            return Ok(result);
        }
        let gid_type = gid.ret_type.clone().unwrap_or_else(|| tidb_datatype::SharedFieldType::new(FieldType::new(FieldTypeCode::LongLong)));
        let mut null_gids = vec![Expression::Column(gid)];
        for value in null_gid_values {
            null_gids.push(Expression::Constant(Constant::new(Datum::new_uint(value), gid_type.clone().into_inner())));
        }
        let is_rollup_null = self
            .new_function("in", FieldType::new(FieldTypeCode::LongLong), null_gids)
            .map_err(|err| (plain.clone(), err))?;
        let mut ret_type = result
            .expr
            .static_type()
            .cloned()
            .unwrap_or_else(|| FieldType::new(FieldTypeCode::Null));
        ret_type.del_flag(FieldTypeFlags::NOT_NULL);
        result.expr = self
            .new_function(
                "if",
                ret_type,
                vec![is_rollup_null, Expression::Constant(Constant::new_null()), result.expr.clone()],
            )
            .map_err(|err| (plain, err))?;
        Ok(result)
    }

    /// Go `PlanBuilder.findMaskingPolicy` (`logical_plan_builder.go`).
    fn find_masking_policy(&self, p: &PlanRef, col: &Column) -> Result<MaskingPolicySource, MaskingError> {
        let none = MaskingPolicySource {
            policy: None,
            tbl_info: None,
            col_info: None,
        };
        let Some(tbl_info) = self.with_plan(p, |plan| match plan {
            LogicalPlan::DataSource(ds) => ds.table_info.clone(),
            _ => None,
        }) else {
            return Ok(none);
        };
        let (table_id, col_info) = {
            let info = tbl_info.read();
            if info.temp_table_type != tidb_model::TempTableType::NONE {
                return Ok(none);
            }
            (info.id, tidb_model::column::find_column_info_by_id(&info.columns, col.id))
        };
        let Some(col_info) = col_info else {
            return Ok(none);
        };
        let column_id = {
            let info = col_info.read();
            if info.state != tidb_model::SchemaState::PUBLIC {
                return Ok(none);
            }
            info.id
        };
        let policy = self
            .b
            .source
            .masking_policy_by_table_column(table_id, column_id)
            .map_err(|error| MaskingError::Plan(PlanError::from(error)))?;
        let Some(policy) = policy else {
            return Ok(none);
        };
        Ok(MaskingPolicySource {
            policy: Some(policy),
            tbl_info: Some(tbl_info),
            col_info: Some(col_info),
        })
    }
}

/// Go `appendMaskingInput`: Expand and scalar semi joins keep their generated
/// columns at the schema's end.
fn append_masking_input(plan: &mut LogicalPlan, col: Column) -> usize {
    let schema = schema_of(plan);
    let mut idx = schema.len();
    if let LogicalPlan::Expand(expand) = plan {
        if let Some(gid) = &expand.gid {
            let at = schema.column_index(gid);
            if at >= 0 {
                idx = at as usize;
            }
        }
    } else if masking_scalar_join(plan).is_some() {
        idx -= 1;
    }
    let mut names = plan.output_names().to_vec();
    if names.len() >= idx {
        names.insert(idx, FieldName::default());
    }
    schema_mut(plan).columns.insert(idx, col);
    plan.set_output_names(names);
    idx
}

impl<S: TableSource, C: Columns> PlanBuilder<'_, S, C> {
    /// Go `PlanBuilder.maskingEnabled`: only a plan reading a table with a
    /// policy can produce masked values. Other plans keep all the
    /// simplifications of ordinary statements, even when policies exist on
    /// other tables.
    pub(crate) fn masking_enabled(&mut self, plans: &[&LogicalPlan]) -> Result<bool, PlanError> {
        if self.ctx.in_restricted_sql() || self.source.known_without_masking_policies() {
            return Ok(false);
        }
        // References to one CTE share its seed plan: visit each plan only once.
        let mut visited = HashSet::new();
        for plan in plans {
            if self.plan_has_masking_source(plan, &mut visited)? {
                return Ok(true);
            }
        }
        // Go: `|| slices.ContainsFunc(b.maskingOuterPlans, hasSource)`; only
        // a plan with a source is kept.
        Ok(self.masking_outer_plans.iter().any(Option::is_some))
    }

    /// Go `b.maskingOuterPlans = append(b.maskingOuterPlans, plan)`, which
    /// the caller pops.
    pub(crate) fn push_masking_outer_plan(&mut self, plan: &LogicalPlan) -> Result<(), PlanError> {
        let with_source = !self.ctx.in_restricted_sql()
            && !self.source.known_without_masking_policies()
            && self.plan_has_masking_source(plan, &mut HashSet::new())?;
        self.masking_outer_plans.push(with_source.then(|| plan.clone()));
        Ok(())
    }

    /// Go `PlanBuilder.planHasMaskingSource`: local temporary tables cannot
    /// have policies and must remain usable without TiKV.
    fn plan_has_masking_source(
        &mut self,
        plan: &LogicalPlan,
        visited: &mut HashSet<i32>,
    ) -> Result<bool, PlanError> {
        if !visited.insert(plan_id(plan)) {
            return Ok(false);
        }
        if let LogicalPlan::DataSource(ds) = plan {
            let Some(info) = &ds.table_info else {
                return Ok(false);
            };
            if info.read().temp_table_type != tidb_model::TempTableType::NONE {
                return Ok(false);
            }
            return self.table_has_masking_policy(info);
        }
        if let LogicalPlan::CTE(cte) = plan {
            let Some(class) = &cte.cte else {
                return Ok(false);
            };
            let (seed, recursive) = {
                let guard = class.read().unwrap_or_else(std::sync::PoisonError::into_inner);
                (
                    guard.seed_part_logical_plan.clone(),
                    guard.recursive_part_logical_plan.clone(),
                )
            };
            for part in [seed, recursive].into_iter().flatten() {
                if self.plan_has_masking_source(&part, visited)? {
                    return Ok(true);
                }
            }
            return Ok(false);
        }
        for child in plan.children() {
            if self.plan_has_masking_source(child, visited)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Go `PlanBuilder.tableHasMaskingPolicy`.
    fn table_has_masking_policy(
        &mut self,
        tbl_info: &tidb_model::GoShared<tidb_model::TableInfo>,
    ) -> Result<bool, PlanError> {
        let table_id = tbl_info.read().id;
        if let Some(found) = self.masking_policy_tables.get(&table_id) {
            return Ok(*found);
        }
        let column_ids: Vec<i64> = tbl_info.read().columns.iter_deref().map(|col| col.read().id).collect();
        let mut found = false;
        for column_id in column_ids {
            if self
                .source
                .masking_policy_by_table_column(table_id, column_id)
                .map_err(PlanError::from)?
                .is_some()
            {
                found = true;
                break;
            }
        }
        self.masking_policy_tables.insert(table_id, found);
        Ok(found)
    }

    /// Go `PlanBuilder.buildFinalProjectionWithMasking`: all relational
    /// expressions keep raw values. Only the final projection evaluates
    /// masking, over raw dependencies carried through intermediate
    /// projections and DISTINCT as auxiliary columns.
    pub(crate) fn build_final_projection_with_masking(
        &mut self,
        plan: LogicalPlan,
        old_len: usize,
        outer: Option<&LogicalPlan>,
    ) -> Result<LogicalPlan, PlanError> {
        if self.in_insert_stmt {
            // Go: "Check original output lineage before rejecting an
            // unsupported masked result, so INSERT ... SELECT reports its
            // policy's access restriction."
            self.check_masking_policy_restrict_on_select_plan(
                &plan,
                tidb_ast::MaskingPolicyRestrictOps::OP_INSERT_INTO_SELECT,
            )?;
        }
        self.build_masking_projection(plan, old_len, false, outer)
    }

    /// Go `PlanBuilder.buildPredicateProjectionWithMasking`: masks each result
    /// column a predicate uses. A column whose policy cannot be preserved
    /// keeps its original value, while the other columns of the same row are
    /// still masked.
    pub(crate) fn build_predicate_projection_with_masking(
        &mut self,
        plan: LogicalPlan,
        outer: Option<&LogicalPlan>,
    ) -> Result<LogicalPlan, PlanError> {
        let len = schema_of(&plan).len();
        self.build_masking_projection(plan, len, true, outer)
    }

    /// Go `expressionRewriter.maskSubqueryResult`: a compared (IN, ANY, ALL)
    /// subquery compares against the masked values of its result.
    pub(crate) fn mask_subquery_result(
        &mut self,
        np: LogicalPlan,
        outer: &LogicalPlan,
    ) -> Result<LogicalPlan, PlanError> {
        if !self.masking_enabled(&[&np, outer])? {
            return Ok(np);
        }
        self.build_predicate_projection_with_masking(np, Some(outer))
    }

    /// Go `expressionRewriter.handleScalarSubquery`'s masking of the
    /// subquery's own result, decided by where the subquery is used:
    /// - in the displayed fields, the outer final projection masks the
    ///   result, but scalar preprocessing may turn it into a constant that
    ///   loses its policy identity, so a masked result is refused;
    /// - a stored value (SET, DO, UPDATE assignments, INSERT values) is
    ///   masked by a final projection of its own;
    /// - a predicate compares against the masked value;
    /// - a grouping, ordering or window key keeps the original value.
    pub(crate) fn mask_scalar_subquery(
        &mut self,
        mut np: LogicalPlan,
        outer: &LogicalPlan,
    ) -> Result<LogicalPlan, PlanError> {
        use crate::expression_rewriter::ClauseCode;
        // Go: "Aggregate and window function arguments are rewritten while
        // curClause still holds an earlier clause, such as WHERE."
        let clause = self.scalar_subquery_clause.unwrap_or(self.cur_clause);
        let result_field = clause == ClauseCode::FieldList && !self.compared_subquery;
        let stored_value = self.mask_scalar_subquery_value > 0;
        // Go `rewritingWindowKey` is set while a window's PARTITION BY and
        // ORDER BY items are rewritten, which have clauses of their own here.
        let relational_key = matches!(
            clause,
            ClauseCode::GroupBy
                | ClauseCode::OrderBy
                | ClauseCode::GlobalOrderBy
                | ClauseCode::PartitionBy
                | ClauseCode::WindowOrderBy
        ) && !stored_value;
        let predicate_value = !stored_value && !result_field && !relational_key;
        if !self.masking_enabled(&[&np, outer])? {
            return Ok(np);
        }
        if predicate_value {
            return self.build_predicate_projection_with_masking(np, Some(outer));
        }
        if stored_value {
            let len = schema_of(&np).len();
            return self.build_final_projection_with_masking(np, len, Some(outer));
        }
        if relational_key {
            return Ok(np);
        }
        let cols = schema_of(&np).columns;
        let mut m = MaskingResultBuilder {
            b: self,
            main: &mut np,
            outer: Some(outer),
            outers: None,
            roots: vec![PlanRoot::Main],
            cache: HashMap::new(),
            join_matches: HashMap::new(),
            cte_results: HashMap::new(),
            cte_policies: HashMap::new(),
            predicate: false,
        };
        let root = PlanRef {
            root: 0,
            path: Vec::new(),
        };
        for col in &cols {
            match m.column(&root, col) {
                Ok(result) if result.masked => {
                    return Err(MaskingError::NotPreserved("scalar subquery").into_plan_error());
                }
                Ok(_) => {}
                Err((_, err)) => return Err(err.into_plan_error()),
            }
        }
        Ok(np)
    }

    /// Go `PlanBuilder.buildMaskingProjection`.
    fn build_masking_projection(
        &mut self,
        mut plan: LogicalPlan,
        old_len: usize,
        raw_on_unsupported: bool,
        outer: Option<&LogicalPlan>,
    ) -> Result<LogicalPlan, PlanError> {
        let enabled = match outer {
            Some(outer) => self.masking_enabled(&[outer, &plan])?,
            None => self.masking_enabled(&[&plan])?,
        };
        if !enabled {
            return Ok(plan);
        }
        let schema = schema_of(&plan);
        let cols: Vec<Column> = schema.columns[..old_len].to_vec();
        let names: Vec<FieldName> = plan.output_names().get(..old_len).unwrap_or_default().to_vec();
        let mut exprs = Vec::with_capacity(old_len);
        let mut has_mask = false;
        {
            let mut m = MaskingResultBuilder {
                b: self,
                main: &mut plan,
                outer,
                outers: None,
                roots: vec![PlanRoot::Main],
                cache: HashMap::new(),
                join_matches: HashMap::new(),
                cte_results: HashMap::new(),
                cte_policies: HashMap::new(),
                predicate: raw_on_unsupported,
            };
            let root = PlanRef {
                root: 0,
                path: Vec::new(),
            };
            for col in &cols {
                let result = match m.column(&root, col) {
                    Ok(result) => result,
                    Err((_, MaskingError::NotPreserved(_))) if raw_on_unsupported => MaskingResult::plain(col),
                    Err((_, err)) => return Err(err.into_plan_error()),
                };
                has_mask |= result.masked;
                exprs.push(result.expr);
            }
        }
        // A failed attempt may leave auxiliary raw inputs on the root schema.
        if !has_mask && schema_of(&plan).len() == old_len {
            return Ok(plan);
        }
        let mut columns = Vec::with_capacity(old_len);
        for (col, expr) in cols.iter().zip(&exprs) {
            let ret_type = expr
                .static_type()
                .cloned()
                .or_else(|| col.ret_type.clone().map(tidb_datatype::SharedFieldType::into_inner))
                .unwrap_or_else(|| FieldType::new(FieldTypeCode::Null));
            let mut new_col = Column::new(self.column_ids.alloc(), ret_type);
            new_col.id = col.id;
            let source = Expression::Column(col.clone());
            new_col.collation.set_coercibility(coercibility_of(&source));
            new_col.collation.set_repertoire(repertoire_of(&source));
            columns.push(new_col);
        }
        let base = tidb_planner_core_operator_logicalop::BaseLogicalPlan::new(
            self.plan_ids,
            LogicalProjection::TYPE,
            plan.base().base.query_block_offset(),
        );
        let mut proj = LogicalProjection::new(base, exprs);
        proj.base.base.set_schema(Some(Schema::new(columns)));
        proj.base.base.set_output_names(names);
        proj.base.set_children(vec![plan]);
        self.masking_source_plans.insert(proj.base.base.id());
        Ok(LogicalPlan::Projection(Box::new(proj)))
    }
}
