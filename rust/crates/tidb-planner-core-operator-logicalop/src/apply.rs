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

//! Go `pkg/planner/core/operator/logicalop/logical_apply.go`: `LogicalApply`,
//! the correlated join that "gets one row from outer executor and gets one row
//! from inner executor according to outer row".
//!
//! SEED of `pkg/planner/core`. `LogicalApply` was a
//! `LogicalPlan` placeholder arm before this batch.
//!
//! # Built ON [`LogicalJoin`], not beside it
//!
//! Go writes `LogicalApply { LogicalJoin; CorCols; NoDecorrelate; IsLateral }`
//! and INHERITS the whole join surface: `ExplainInfo` is
//! `la.LogicalJoin.ExplainInfo()`, `ExtractCorrelatedCols` starts from
//! `la.LogicalJoin.ExtractCorrelatedCols()`, `PruneColumns` calls the join's
//! `ExtractUsedCols` and `MergeSchema`, and `CanPullUpAgg` reads the join's
//! four condition buckets. That embedding is reproduced by
//! [`LogicalApply::join`]; nothing from `logical_join.go` is restated here.
//!
//! # Narrowings, by name
//!
//! * `PruneColumns`' apply-elimination is gated on
//!   `fixcontrol.GetBoolWithDefault(..., fixcontrol.Fix45822, true)`, which
//!   needs the session's fix-control map. The gate is a PARAMETER of
//!   [`LogicalApply::can_eliminate_apply`]; this crate's
//!   [`tidb_fixcontrol`] carries the fix id but not the session map.
//! * `DeriveStats`' keyed LATERAL estimate is
//!   `cardinality.EstimateFullJoinRowCount`, which needs the session and both
//!   histogram collections. The caller resolves it; see
//!   [`LogicalApply::needs_lateral_row_count_estimate`], which reports when a
//!   caller MUST supply one rather than letting the Cartesian fallback answer.
//! * `ExtractColGroups` is dispatched through [`LogicalPlan`] because it needs
//!   the outer child's schema; its join-type gate lives in
//!   [`LogicalApply::col_groups_outer_side`].
//! * `ReplaceExprColumns` needs `ruleutil.ResolveExprAndReplace`.

use tidb_datatype::{FieldType, FieldTypeCode};
use tidb_expr::column::{Column, CorrelatedColumn};
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;

use tidb_planner_core_base::LogicalJoinType;
use tidb_funcdep::FdSet;
use tidb_intset::FastIntSet;
use crate::correlated_misc::extract_correlated_cols_4_logical_plan;
use crate::functional_dependencies::FdExtractionContext;
use crate::join::LogicalJoin;
use crate::selection::SELECTION_FACTOR;
use crate::{BaseLogicalPlan, LogicalPlan};
use tidb_planner_property::stats_info::StatsInfo;

/// Go `logicalop.LogicalApply` (`logical_apply.go:37`).
#[derive(Clone, Debug, Default)]
pub struct LogicalApply {
    /// Go's embedded `LogicalJoin`; see this module's header.
    pub join: LogicalJoin,
    /// Go `CorCols`: the outer columns the inner subtree reads, recomputed by
    /// `PruneColumns` from the inner plan against the outer schema.
    pub cor_cols: Vec<CorrelatedColumn>,
    /// Go `NoDecorrelate`, from the `/*+ no_decorrelate() */` hint.
    pub no_decorrelate: bool,
    /// Go `IsLateral`: this apply came from a `LATERAL` join rather than from a
    /// scalar correlated subquery.
    ///
    /// The distinction is load-bearing twice over, both times because a
    /// `LATERAL` inner may return MANY rows per outer row while a scalar
    /// subquery returns at most one: it forbids apply elimination
    /// ([`Self::can_eliminate_apply`]) and it changes the row-count estimate
    /// ([`Self::derive_stats`]).
    pub is_lateral: bool,
}

impl LogicalApply {
    /// Go `plancodec.TypeApply`.
    pub const TYPE: &'static str = "Apply";

    /// Go `LogicalApply.Init(ctx, offset)` (`logical_apply.go:50`).
    #[must_use]
    pub fn new(base: BaseLogicalPlan, join_type: LogicalJoinType) -> Self {
        Self {
            join: LogicalJoin::new(base, join_type),
            cor_cols: Vec::new(),
            no_decorrelate: false,
            is_lateral: false,
        }
    }

    /// The shared logical base, reached through the embedded join.
    #[must_use]
    pub const fn base(&self) -> &BaseLogicalPlan {
        &self.join.base
    }

    /// The shared logical base, mutably.
    pub const fn base_mut(&mut self) -> &mut BaseLogicalPlan {
        &mut self.join.base
    }

    /// Go `LogicalApply.ExplainInfo()` (`logical_apply.go:57`): the join's,
    /// verbatim.
    #[must_use]
    pub fn explain_info(&self) -> String {
        self.join.explain_info()
    }

    /// Go `LogicalApply.ExtractCorrelatedCols()` (`logical_apply.go:250`): the
    /// join's correlated columns MINUS the ones the outer child already
    /// produces.
    ///
    /// A correlated column that the outer side supplies is resolved BY this
    /// apply, so it is not correlated as far as this apply's own parent is
    /// concerned; only the ones that reach further out survive.
    #[must_use]
    pub fn extract_correlated_cols(&self, outer_schema: &Schema) -> Vec<CorrelatedColumn> {
        let mut cor_cols = self.join.extract_correlated_cols();
        cor_cols.retain(|col| !outer_schema.contains(&col.column));
        cor_cols
    }

    /// Go's apply-elimination test inside `PruneColumns`
    /// (`logical_apply.go:110`): a `LEFT OUTER` apply whose INNER side
    /// contributes no column at all is just its outer child.
    ///
    /// Go's own emphasis, kept because getting it wrong is a wrong answer and
    /// not a slow one: this holds only for a scalar correlated subquery, which
    /// carries a max-one-row guarantee. A `LATERAL` inner may return many rows
    /// per outer row, so eliminating the apply would change the MULTIPLICITY
    /// of the result — a wrong `COUNT(*)`, a wrong aggregate.
    ///
    /// `allow_eliminate_apply` is `fixcontrol.Fix45822`, default true; see this
    /// module's header.
    #[must_use]
    pub fn can_eliminate_apply(&self, allow_eliminate_apply: bool, right_cols_empty: bool) -> bool {
        allow_eliminate_apply
            && !self.is_lateral
            && right_cols_empty
            && matches!(self.join.join_type, LogicalJoinType::LeftOuter)
    }

    /// The part of Go `LogicalApply.PruneColumns` between its two children
    /// (`logical_apply.go:122`): with the inner side pruned, the outer
    /// columns it still reads, which the outer side must then produce.
    ///
    /// Go reads the outer side's `FullSchema` when it has one: a
    /// USING/NATURAL join hides the columns it merged away, and an inner side
    /// may read one.
    pub fn refresh_cor_cols(
        &mut self,
        outer: &LogicalPlan,
        inner: &mut LogicalPlan,
        left_cols: &mut Vec<Column>,
    ) {
        let outer_schema = find_child_full_schema(outer).or_else(|| outer.schema());
        self.cor_cols = outer_schema.map_or_else(Vec::new, |schema| {
            crate::correlated_misc::extract_cor_columns_by_schema_4_logical_plan(inner, schema)
        });
        self.widen_outer_used_cols(left_cols);
    }

    /// Go's `for _, col := range la.CorCols { leftCols = append(...) }`
    /// (`logical_apply.go:130`): every correlated column is also a column the
    /// OUTER child must still produce.
    pub fn widen_outer_used_cols(&self, left_cols: &mut Vec<Column>) {
        left_cols.extend(self.cor_cols.iter().map(|cor| cor.column.clone()));
    }

    /// Go `LogicalApply.DeriveStats(childStats, selfSchema, childSchema,
    /// reloads)` (`logical_apply.go:157`).
    ///
    /// The row count is the OUTER child's, because a scalar correlated
    /// subquery yields at most one inner row per outer row. Two things move
    /// off that baseline:
    /// * a semi or anti-semi apply — an `EXISTS`/`NOT EXISTS` that could not be
    ///   decorrelated — is scaled by [`SELECTION_FACTOR`], matching
    ///   `LogicalJoin::derive_stats`;
    /// * a `LATERAL` inner or outer apply takes `lateral_row_count`, floored at
    ///   the outer count for a left outer join. For an explicit keyed `ON`
    ///   clause this is Go's `EstimateFullJoinRowCount`; without join keys it
    ///   is the product of the two sides, correlated or not: "the inner plan
    ///   runs once per outer row and rightProfile already describes one such
    ///   execution".
    ///
    /// The NDVs are the outer child's, plus one entry per column the INNER side
    /// contributes: `2.0` for the marker of a left-outer-semi apply, and the
    /// row count for every other inner column.
    ///
    /// # Narrowing
    ///
    /// `lateral_row_count` stands for Go's keyed `IsLateral` branch; see this
    /// module's header and [`Self::needs_lateral_row_count_estimate`].
    /// `None` selects Go's keyless product branch, `leftProfile.RowCount *
    /// rightProfile.RowCount`. The keyed estimate is computed by the caller,
    /// which owns the session's NDV skew ratio.
    pub fn derive_stats(
        &mut self,
        child_stats: &[StatsInfo],
        self_schema: &Schema,
        outer_schema_len: usize,
        lateral_row_count: Option<f64>,
        reloads: &[bool],
    ) -> Option<(StatsInfo, bool)> {
        let reload = reloads.iter().any(|one| *one);
        if !reload && self.join.base.base.stats_info().is_some() {
            // Reload GroupNDVs since colGroups may have changed.
            let group_ndvs = self.get_group_ndvs(child_stats).to_vec();
            return crate::reload_group_ndvs(&mut self.join.base.base, group_ndvs).map(|stats| (stats, false));
        }
        let left = &child_stats[0];
        let right = &child_stats[1];
        let mut row_count = left.row_count();
        if self.needs_lateral_row_count_estimate() {
            if let Some(count) = lateral_row_count {
                // Go stores this estimator result in the embedded join before
                // publishing the Apply profile.
                self.join.equal_cond_out_cnt = count;
            }
        }
        if self.is_lateral
            && matches!(
                self.join.join_type,
                LogicalJoinType::Inner | LogicalJoinType::LeftOuter
            )
        {
            row_count = lateral_row_count.unwrap_or_else(|| left.row_count() * right.row_count());
            if matches!(self.join.join_type, LogicalJoinType::LeftOuter) {
                row_count = row_count.max(left.row_count());
            }
        } else if matches!(
            self.join.join_type,
            LogicalJoinType::Semi | LogicalJoinType::AntiSemi
        ) {
            row_count *= SELECTION_FACTOR;
        }
        let mut ndvs: Vec<(i64, f64)> = left
            .col_ndvs()
            .iter()
            .map(|(id, ndv)| (*id, *ndv))
            .collect();
        if matches!(
            self.join.join_type,
            LogicalJoinType::LeftOuterSemi | LogicalJoinType::AntiLeftOuterSemi
        ) {
            if let Some(marker) = self_schema.columns.last() {
                ndvs.retain(|(id, _)| *id != marker.unique_id);
                ndvs.push((marker.unique_id, 2.0));
            }
        } else {
            for column in self_schema.columns.iter().skip(outer_schema_len) {
                ndvs.retain(|(id, _)| *id != column.unique_id);
                ndvs.push((column.unique_id, row_count));
            }
        }
        let mut stats = StatsInfo::new(row_count, ndvs);
        stats.set_group_ndvs(self.get_group_ndvs(child_stats).to_vec());
        self.join.base.base.set_stats(Some(stats.clone()));
        Some((stats, true))
    }

    /// Go `LogicalApply.getGroupNDVs`.
    fn get_group_ndvs<'s>(&self, child_stats: &'s [StatsInfo]) -> &'s [tidb_planner_property::stats_info::GroupNdv] {
        match self.join.join_type {
            LogicalJoinType::LeftOuterSemi | LogicalJoinType::AntiLeftOuterSemi | LogicalJoinType::LeftOuter => {
                child_stats[0].group_ndvs()
            }
            _ => &[],
        }
    }

    /// Whether [`Self::derive_stats`] MUST be given a `lateral_row_count`.
    ///
    /// True exactly when Go takes its keyed estimator branch — explicit `ON`
    /// clause join keys — rather than the keyless branches (which the
    /// caller also resolves, but which `derive_stats` can fall back from).
    #[must_use]
    pub fn needs_lateral_row_count_estimate(&self) -> bool {
        if !self.is_lateral
            || !matches!(
                self.join.join_type,
                LogicalJoinType::Inner | LogicalJoinType::LeftOuter
            )
        {
            return false;
        }
        let (left_keys, _, _, _) = self.join.get_join_keys();
        !left_keys.is_empty()
    }

    /// Go's join-type gate inside `ExtractColGroups`
    /// (`logical_apply.go:228`): only an apply that PRESERVES its outer side
    /// can pass a column group down, and the group is always resolved against
    /// the OUTER child.
    ///
    /// Go's comment: "Apply doesn't have RightOuterJoin." Returning `false`
    /// here is Go returning `nil`.
    #[must_use]
    pub const fn col_groups_outer_side(&self) -> bool {
        matches!(
            self.join.join_type,
            LogicalJoinType::LeftOuter
                | LogicalJoinType::LeftOuterSemi
                | LogicalJoinType::AntiLeftOuterSemi
        )
    }

    /// Go `LogicalApply.CanPullUpAgg()` (`logical_apply.go:305`): an
    /// aggregation may be pulled above this apply only when the apply is a
    /// plain inner or left-outer join with NO conditions at all and the outer
    /// side has a key.
    ///
    /// The key is what makes the pull-up sound: without it, the outer rows the
    /// aggregation would group by are not distinguishable.
    #[must_use]
    pub fn can_pull_up_agg(&self, outer_schema: &Schema) -> bool {
        if !matches!(
            self.join.join_type,
            LogicalJoinType::Inner | LogicalJoinType::LeftOuter
        ) {
            return false;
        }
        let conditions = self.join.equal_conditions.len()
            + self.join.left_conditions.len()
            + self.join.right_conditions.len()
            + self.join.other_conditions.len();
        if conditions > 0 {
            return false;
        }
        !outer_schema.pk_or_uk.is_empty()
    }

    /// Go `LogicalApply.DeCorColFromEqExpr(expr)` (`logical_apply.go:316`):
    /// rewrite `col = correlated col` (in either argument order) into a plain
    /// `correlated = col` equality once the correlated side resolves against
    /// this apply's own schema.
    ///
    /// The result is normalised so the LEFT argument is the join's LEFT key,
    /// which is what makes it usable as an equal condition. `None` means the
    /// expression is not of that form, or the correlated column did NOT
    /// resolve — Go's `if _, ok := ret.(*expression.CorrelatedColumn); ok`
    /// escape, which fires when `Decorrelate` handed the column straight back.
    ///
    #[must_use]
    pub fn de_cor_col_from_eq_expr(
        &self,
        expr: &Expression,
        schema: &Schema,
    ) -> Option<Expression> {
        let Expression::ScalarFunction(function) = expr else {
            return None;
        };
        if function.func_name.lowercase() != "eq" {
            return None;
        }
        let args = function.get_args();
        let (column, cor_col) = match (&args[0], &args[1]) {
            (Expression::Column(column), Expression::CorrelatedColumn(cor)) => (column, cor),
            (Expression::CorrelatedColumn(cor), Expression::Column(column)) => (column, cor),
            _ => return None,
        };
        let decorrelated = cor_col.decorrelate(schema);
        if matches!(decorrelated, Expression::CorrelatedColumn(_)) {
            return None;
        }
        tidb_expr::new_function_internal(
            &tidb_exprctx::NoColumns,
            "eq",
            FieldType::new(FieldTypeCode::Tiny),
            vec![decorrelated, Expression::Column(column.clone())],
        )
    }

    /// Go `LogicalApply.ExtractFD` (`logical_apply.go`).
    pub(crate) fn extract_fd(&self, ctx: &mut FdExtractionContext<'_>) -> FdSet {
        let join = &self.join;
        let inner_plan = &join.base.children()[1];
        // "for case like select (select t1.a from t2) from t1. <t1.a> will be
        // assigned with new UniqueID after sub query projection is built.
        // [...] for every correlated column, find the connection with the
        // inner newly built column."
        let inner_columns = inner_plan.schema().map_or(&[][..], |schema| &schema.columns[..]);
        let equivs = inner_columns
            .iter()
            .filter(|column| column.correlated_col_unique_id != 0)
            .map(|column| {
                [FastIntSet::new([column.correlated_col_unique_id]), FastIntSet::new([column.unique_id])]
            })
            .collect();
        match join.join_type {
            LogicalJoinType::Inner => join.extract_fd_for_inner_join(equivs, ctx),
            LogicalJoinType::LeftOuter | LogicalJoinType::RightOuter => join.extract_fd_for_outer_join(equivs, ctx),
            LogicalJoinType::Semi => join.extract_fd_for_semi_join(equivs, ctx),
            // "Only an uncorrelated, condition-free outer semi apply (i.e. an
            // uncorrelated EXISTS/NOT EXISTS) appends a boolean column whose
            // value is constant for the whole statement. Conditional outer
            // semi applies (for example scalarized IN/NOT IN) depend on the
            // current outer row."
            LogicalJoinType::LeftOuterSemi | LogicalJoinType::AntiLeftOuterSemi
                if self.cor_cols.is_empty()
                    && extract_correlated_cols_4_logical_plan(inner_plan).is_empty()
                    && join.equal_conditions.is_empty()
                    && join.na_eq_conditions.is_empty()
                    && join.left_conditions.is_empty()
                    && join.right_conditions.is_empty()
                    && join.other_conditions.is_empty() =>
            {
                let mut fds = join.base.children()[0].extract_fd_with_context(ctx);
                if let Some(result) = join.base.base.schema().and_then(|schema| schema.columns.last()) {
                    fds.add_constants(FastIntSet::new([result.unique_id]));
                }
                fds
            }
            _ => FdSet::new(),
        }
    }

    /// This operator's own fields with NO children; see
    /// [`crate::LogicalPlan::clone_shallow`].
    #[must_use]
    pub fn clone_shallow(&self) -> Self {
        Self {
            join: self.join.clone_shallow(),
            cor_cols: self.cor_cols.clone(),
            no_decorrelate: self.no_decorrelate,
            is_lateral: self.is_lateral,
        }
    }
}

/// Go `findChildFullSchema(p)` (`logical_apply.go:84`): the `FullSchema` of the
/// nearest `LogicalJoin` or `LogicalApply` below `plan`, seeing through the
/// `LogicalSelection`s an `ON` clause leaves behind.
///
/// `PruneColumns` needs this because a `USING`/`NATURAL` join HIDES its
/// redundant columns from `Schema()`; without the full schema, a `LATERAL` over
/// such a join would fail to see that the inner references one of them and
/// would lose the correlation.
///
/// Written as a loop, not a recursion — see the [`crate`] header.
#[must_use]
pub fn find_child_full_schema(plan: &LogicalPlan) -> Option<&Schema> {
    let mut current = plan;
    loop {
        match current {
            LogicalPlan::Join(join) => return join.full_schema.as_ref(),
            LogicalPlan::Apply(apply) => return apply.join.full_schema.as_ref(),
            LogicalPlan::Selection(_) => {
                let children = current.children();
                if children.len() != 1 {
                    return None;
                }
                current = &children[0];
            }
            // Go's `default:` arm. Spelled out rather than as `_`, because the
            // keystone's rule is that a NEW operator must be a compile error
            // here and not a silent `nil`.
            LogicalPlan::Projection(_)
            | LogicalPlan::Aggregation(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::Limit(_)
            | LogicalPlan::TopN(_)
            | LogicalPlan::UnionAll(_)
            | LogicalPlan::PartitionUnionAll(_)
            | LogicalPlan::Window(_)
            | LogicalPlan::CTE(_)
            | LogicalPlan::CTETable(_)
            | LogicalPlan::MaxOneRow(_)
            | LogicalPlan::Lock(_)
            | LogicalPlan::Sequence(_)
            | LogicalPlan::UnionScan(_)
            | LogicalPlan::TiKVSingleGather(_)
            | LogicalPlan::TableScan(_)
            | LogicalPlan::IndexScan(_)
            | LogicalPlan::DataSource(_)
            | LogicalPlan::TableDual(_)
            | LogicalPlan::Expand(_)
            | LogicalPlan::MemTable(_)
            | LogicalPlan::Show(_)
            | LogicalPlan::ShowDDLJobs(_) => return None,
        }
    }
}
