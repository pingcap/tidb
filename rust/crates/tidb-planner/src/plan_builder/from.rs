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

//! `FROM` and `JOIN`: the half of the SELECT spine batch 6a completed as typed
//! logical operators.
//!
//! Go sources, by symbol:
//!
//! | Rust | Go `logical_plan_builder.go` |
//! | --- | --- |
//! | [`PlanBuilder::build_table_refs`] | `buildTableRefs` (:420) |
//! | [`PlanBuilder::build_derived_source`] | `buildResultSetNode`'s `*ast.TableSource` arm (:441-576) |
//! | [`PlanBuilder::build_join`] | `buildJoin` (:736) |
//! | [`PlanBuilder::build_lateral_join`] | `buildLateralJoin` (:956) |
//! | [`PlanBuilder::build_using_clause`] | `buildUsingClause` (:1104) |
//! | [`PlanBuilder::build_natural_join`] | `buildNaturalJoin` (:1128) |
//! | [`PlanBuilder::coalesce_common_columns`] | `coalesceCommonColumns` (:1142) |
//! | [`PlanBuilder::build_mem_table`] | `buildMemTable` (:5372) |
//! | [`PlanBuilder::check_recursive_view`] | `checkRecursiveView` (:5487) |
//! | [`PlanBuilder::build_data_source_from_view`] | `BuildDataSourceFromView` (:5509) |
//! | [`PlanBuilder::build_proj_upon_view`] | `buildProjUponView` (:5646) |
//! | [`find_join_full_schema`] | `findJoinFullSchema` (:645) |
//! | [`contains_lateral_table_source`] | `containsLateralTableSource` (:676) |
//! | [`is_immediate_lateral_table_source`] | `isImmediateLateralTableSource` (:721) |
//! | [`set_preferred_store_type`] | `setPreferredStoreType` (:586) |
//!
//! plus `buildSelectLock` (`planbuilder.go:1610`) as
//! [`PlanBuilder::build_select_lock`], and `checkNonUniqTableAlias`
//! (`preprocess.go:1139`) / `isTableAliasDuplicate` (`preprocess.go:1158`) as
//! [`check_non_uniq_table_alias_in_join`] / [`is_table_alias_duplicate`], which a
//! survey confirmed were not ported anywhere in the workspace.
//!
//! Join method selection belongs to physical planning. This builder owns
//! source schemas, names, conditions, view expansion and derived aliases.
//! [`ViewBuildGuard`] follows Go's name-based recursion check; the retired
//! executor materializer's thread-local depth limit is no longer used.
//!
//! # Section 3 of [`super`], everywhere
//!
//! `buildJoin` is where the read-after-move rule bites hardest: Go reads
//! `leftPlan.Schema()` in eleven places AFTER `joinPlan.SetChildren(leftPlan,
//! rightPlan)`. Every one of those reads is served here from a
//! [`snapshot_schema_and_names`] taken before the move, and the snapshots are
//! what [`PlanBuilder::coalesce_common_columns`] takes as parameters rather
//! than the two child plans Go passes.
//!
//! # Boundaries, by exact Go symbol
//!
//! * `hint.PlanHints` / `hint.tidb_planner_util::misc::HintedTable`'s query-block matching is retained
//!   for the SELECT builder's preorder offsets and `sel_N` names. View-path
//!   hint resolution remains owned by `BuildDataSourceFromView`, as in Go.
//! * `coreusage.ExtractCorColumnsBySchema4LogicalPlan`. Present, as
//!   [`crate::expression_rewriter::extract_cor_columns_by_schema_4_logical_plan`];
//!   used unchanged.
//! * CORRELATED resolution inside a `LATERAL` body. Go's `b.rewrite` consults
//!   `b.outerSchemas` and produces an `*expression.CorrelatedColumn`;
//!   [`PlanBuilder::rewrite_scalar`] is 6a's SUBQUERY-FREE rewrite and resolves
//!   against ONE plan's schema, so a `LATERAL (SELECT t1.a)` body reports an
//!   unresolved column. The apply is still built — Go's condition (a), an
//!   immediately-`LATERAL` right operand, does not depend on any correlation
//!   being found — and [`extract_cor_columns_by_schema_4_logical_plan`] is
//!   called exactly where Go calls it, so closing 6a's rewrite seam closes
//!   this with no change here.
//! * `setIsInApplyForCTE` (`:5763`). `LogicalCTE`'s `IsInApply` is a batch-6d
//!   field on the CTE producer; the walk is a one-liner there and would have
//!   no reader before that batch lands, so [`PlanBuilder::build_lateral_join`]
//!   names it rather than walking a tree whose CTE nodes cannot yet exist.
//! * `b.Build(ctx, nodeW)` inside `BuildDataSourceFromView`. The view body is
//!   built with [`PlanBuilder::build_select`], which is the SELECT statement
//!   Go's `Build` dispatches to; a view whose body is a `UNION` reaches
//!   `buildSetOpr`, batch 6d, and is refused by name.
//! * `aliasChecker` (`preprocess.go:2357`). Its whole body is the DELETE
//!   statement's `IsAlias` tagging — `getTableRefsAlias` writes
//!   `table.IsAlias = true` back into the AST for `DELETE t FROM t AS ...`.
//!   There is no DELETE builder and `tidb_ast`'s table reference carries no
//!   `is_alias` bit to write, so [`table_refs_alias`] ports the READ half
//!   (`getTableRefsAlias`, `:2389`) and the tagging arm is named here.
//!
//! # Narrowings, by name
//!
//! * `cteInfo.recursiveRef` — `buildTableRefs`' deferred reset walks
//!   `b.outerCTEs` clearing it. 6a's [`OuterCte`](super::OuterCte) narrowed
//!   the field away (it gates `buildCte`'s recursive-reference detection,
//!   batch 6d), so the reset has nothing to clear and is a no-op named in
//!   [`PlanBuilder::build_table_refs`].
//! * `b.inUpdateStmt` / `b.inDeleteStmt` — DROPPED by 6a. Both guard the same
//!   arm of `buildUsingClause`/`buildNaturalJoin`/`coalesceCommonColumns`:
//!   UPDATE and DELETE restore the merged child schema instead of the
//!   coalesced one. With no DML builder the guard is constant-false, so the
//!   coalesced schema always stands — which is the SELECT behaviour Go has.
//! * `b.ctx.GetSessionVars().StmtCtx.ViewDepth` is the builder's
//!   [`PlanBuilder::view_depth`]; recursion is refused by the name-keyed
//!   stack, and the counter's only reader is the `ErrViewNoExplain` arm.

use tidb_model::TableInfoHolder;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use tidb_ast::{Join, JoinNode, JoinType, QueryStmt};
use tidb_datatype::{
    FieldName, FieldNameMetadata, FieldType, FieldTypeCode, FieldTypeFlags, IdentifierMetadata,
};
use tidb_expr::column::Column;
use tidb_expr::expr_util::normal_form::into_cnf_items;
use tidb_expr::expr_util::{FunctionBuilder, RealFunctionBuilder, SubstituteOptions};
use tidb_expr::expression::Expression;
use tidb_expr::schema::{merge_schema, Schema};
use tidb_exprctx::Columns;

use crate::expression_rewriter::{extract_cor_columns_by_schema_4_logical_plan, ClauseCode};
use tidb_planner_core_base::LogicalJoinType;
use tidb_planner_core_operator_logicalop::apply::LogicalApply;
use tidb_planner_core_operator_logicalop::join::LogicalJoin;
use tidb_planner_core_operator_logicalop::lock::LogicalLock;
use tidb_planner_core_operator_logicalop::mem_table::{LogicalMemTable, MemTableColumn};
use tidb_planner_core_operator_logicalop::projection::LogicalProjection;
use tidb_planner_core_rule::flags;
use tidb_planner_core_operator_logicalop::selection::LogicalSelection;
use tidb_planner_core_operator_logicalop::LogicalPlan;
use tidb_planner_core_base::PlanError;

use tidb_infoschema::table_source::TableSource;
use tidb_infoschema::table_source::SourceView;
use tidb_infoschema::table_source::SourceTable;
use super::handle_col_helper::HandleCols;
use super::marker::MarkerKind;
use super::{
    table_field_name,
    lower_name_matches, snapshot_schema_and_names, PlanBuilder, EXTRA_COMMIT_TS_NAME,
    EXTRA_HANDLE_NAME,
};

/// Go `model.ExtraPhysTblIDName` (`meta/model/table.go:95`), which
/// [`PlanBuilder::coalesce_common_columns`] excludes from `NATURAL`/`USING`
/// matching beside the other two extra columns.
pub const EXTRA_PHYS_TBL_ID_NAME: &str = "_tidb_tid";

/// Go `LogicalJoin.SetPreferredJoinTypeAndOrder(hintInfo)`
/// (`logical_join.go:1596`), over the two children's already-snapshotted
/// output names.
///
/// Go reads the aliases off `p.Children()`; per [`super`]'s section 3 the
/// children have moved by then, so the names arrive as parameters.
pub fn set_preferred_join_type_and_order(
    join: &mut LogicalJoin,
    hints: &Arc<tidb_planner_util::misc::JoinHints>,
    (left_names, left_offset): (&[FieldName], i32),
    (right_names, right_offset): (&[FieldName], i32),
    ctx: &dyn tidb_exprctx::Columns,
) {
    use tidb_hint::join_hint_flags as f;

    let lhs = tidb_planner_util::misc::extract_table_alias(left_names).map(|alias| tidb_planner_util::misc::HintedTable {
        select_offset: hints.alias_select_offset(left_offset),
        ..alias
    });
    let rhs = tidb_planner_util::misc::extract_table_alias(right_names).map(|alias| tidb_planner_util::misc::HintedTable {
        select_offset: hints.alias_select_offset(right_offset),
        ..alias
    });
    // Every arm is Go's: the symmetric hints set the same bit on the join and
    // on the side that named it; the index-join hints set the bit naming the
    // OTHER side as inner.
    let symmetric = [
        f::MERGE_JOIN,
        f::NO_MERGE_JOIN,
        f::BC_JOIN,
        f::SHUFFLE_JOIN,
        f::HASH_JOIN,
        f::NO_HASH_JOIN,
        f::NO_INDEX_JOIN,
        f::NO_INDEX_HASH_JOIN,
        f::NO_INDEX_MERGE_JOIN,
    ];
    for flag in symmetric {
        if hints.prefers(lhs.as_ref(), flag) {
            join.prefer_join_type |= flag;
            join.left_prefer_join_type |= flag;
        }
        if hints.prefers(rhs.as_ref(), flag) {
            join.prefer_join_type |= flag;
            join.right_prefer_join_type |= flag;
        }
    }
    let inner_side = [
        (f::INLJ, f::LEFT_AS_INLJ_INNER, f::RIGHT_AS_INLJ_INNER),
        (f::INLHJ, f::LEFT_AS_INLHJ_INNER, f::RIGHT_AS_INLHJ_INNER),
        (f::INLMJ, f::LEFT_AS_INLMJ_INNER, f::RIGHT_AS_INLMJ_INNER),
        (f::HJ_BUILD, f::LEFT_AS_HJ_BUILD, f::RIGHT_AS_HJ_BUILD),
        (f::HJ_PROBE, f::LEFT_AS_HJ_PROBE, f::RIGHT_AS_HJ_PROBE),
    ];
    for (hinted, left_bit, right_bit) in inner_side {
        if hints.prefers(lhs.as_ref(), hinted) {
            join.prefer_join_type |= left_bit;
            join.left_prefer_join_type |= hinted;
        }
        if hints.prefers(rhs.as_ref(), hinted) {
            join.prefer_join_type |= right_bit;
            join.right_prefer_join_type |= hinted;
        }
    }
    let straight_join_order = hints
        .canonical
        .as_ref()
        .is_some_and(|canonical| canonical.read().unwrap().straight_join_order);
    let has_conflict = if !hints.advanced_join_hint || straight_join_order {
        contain_different_join_types(join.prefer_join_type)
    } else {
        contain_different_join_types(join.left_prefer_join_type)
            || contain_different_join_types(join.right_prefer_join_type)
    };
    if has_conflict {
        ctx.append_go_warning(
            &tidb_plannererrors::ERR_INTERNAL,
            "Join hints are conflict, you can only specify one type of join",
        );
        join.prefer_join_type = 0;
    }
    // Go `if hintInfo.LeadingJoinOrder != nil { p.PreferJoinOrder =
    // hintInfo.MatchTableName(...) }`: ANY of the join's aliases in the
    // LEADING tables (by database, name and query block) marks it; the
    // unlisted aliases float freely. ParsePlanHints empties the tables when
    // several LEADING hints or STRAIGHT_JOIN void them, so no join is marked
    // although the first hint's LeadingList stays.
    if let Some(canonical) = &hints.canonical {
        let aliases = [lhs.as_ref(), rhs.as_ref()]
            .into_iter()
            .flatten()
            .map(|alias| tidb_hint::HintedTable {
                database_name: hints.alias_database(alias).to_owned(),
                table_name: alias.table_name.clone(),
                select_offset: alias.select_offset,
                ..tidb_hint::HintedTable::default()
            })
            .collect::<Vec<_>>();
        let candidates = aliases.iter().map(Some).collect::<Vec<_>>();
        let mut canonical = canonical.write().unwrap();
        join.prefer_join_order = tidb_hint::PlanHints::match_table_name(
            &candidates,
            &mut canonical.leading_join_order,
        );
    }
    if join.prefer_join_type != 0 || join.prefer_join_order {
        join.hint_info = Some(Arc::clone(hints));
    }
}

/// Go `containDifferentJoinTypes` (`logical_join.go:2087`).
fn contain_different_join_types(prefer_join_type: u32) -> bool {
    use tidb_hint::join_hint_flags as f;
    let prefer_join_type = prefer_join_type
        & !f::NO_HASH_JOIN
        & !f::NO_MERGE_JOIN
        & !f::NO_INDEX_JOIN
        & !f::NO_INDEX_HASH_JOIN
        & !f::NO_INDEX_MERGE_JOIN;
    let inl_mask = f::RIGHT_AS_INLJ_INNER ^ f::LEFT_AS_INLJ_INNER;
    let inlhj_mask = f::RIGHT_AS_INLHJ_INNER ^ f::LEFT_AS_INLHJ_INNER;
    let inlmj_mask = f::RIGHT_AS_INLMJ_INNER ^ f::LEFT_AS_INLMJ_INNER;
    let hj_right_build_mask = f::RIGHT_AS_HJ_BUILD ^ f::LEFT_AS_HJ_PROBE;
    let hj_left_build_mask = f::LEFT_AS_HJ_BUILD ^ f::RIGHT_AS_HJ_PROBE;
    let mpp_mask = f::SHUFFLE_JOIN ^ f::BC_JOIN;
    let mask = inl_mask ^ inlhj_mask ^ inlmj_mask ^ hj_right_build_mask ^ hj_left_build_mask;
    let ones_count = (prefer_join_type & !mask & !mpp_mask).count_ones();
    if ones_count > 1 || (ones_count == 1 && prefer_join_type & mask > 0) {
        return true;
    }
    [inl_mask, inlhj_mask, inlmj_mask, hj_left_build_mask, hj_right_build_mask]
        .into_iter()
        .filter(|side_mask| prefer_join_type & side_mask > 0)
        .count()
        > 1
}

/// Go `findJoinFullSchema(p)` (`:645`): the `FullSchema`/`FullNames` of the
/// join under any chain of single-child `LogicalSelection` wrappers.
///
/// Go's own comment states the rule this reproduces: a `LogicalSelection` from
/// an `ON` clause is transparent, but a `LogicalProjection` is a DERIVED TABLE
/// BOUNDARY and walking through it would leak the inner tables' aliases.
#[must_use]
pub fn find_join_full_schema(plan: &LogicalPlan) -> Option<(&Schema, &[FieldName])> {
    let mut plan = plan;
    while let LogicalPlan::Selection(selection) = plan {
        let [child] = selection.base.children() else {
            return None;
        };
        plan = child;
    }
    join_full_schema(plan)
}

/// The `FullSchema`/`FullNames` pair Go `findFieldNameFromNaturalUsingJoin(p,
/// v)` searches: the USING/NATURAL join's under the operators that keep their
/// child's columns. An apply without a `FullSchema` is one of them: its outer
/// child may be that join.
#[must_use]
pub fn natural_using_join_full_schema(plan: &LogicalPlan) -> Option<(&Schema, &[FieldName])> {
    let mut plan = plan;
    loop {
        match plan {
            LogicalPlan::Limit(_)
            | LogicalPlan::Selection(_)
            | LogicalPlan::TopN(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::MaxOneRow(_) => {}
            LogicalPlan::Apply(apply) if apply.join.full_schema.is_none() => {}
            _ => return join_full_schema(plan),
        }
        plan = plan.children().first()?;
    }
}

/// Go `findColFromNaturalUsingJoin(p, col)`: the name of a column that only a
/// USING/NATURAL join's `FullSchema` holds.
pub(super) fn find_col_from_natural_using_join<'p>(plan: &'p LogicalPlan, column: &Column) -> Option<&'p FieldName> {
    match plan {
        LogicalPlan::Limit(_)
        | LogicalPlan::Selection(_)
        | LogicalPlan::TopN(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::MaxOneRow(_)
        | LogicalPlan::Apply(_) => find_col_from_natural_using_join(plan.children().first()?, column),
        LogicalPlan::Join(_) => join_full_schema(plan)
            .and_then(|(schema, names)| names.get(usize::try_from(schema.column_index(column)).ok()?))
            .or_else(|| {
                plan.children().iter().find_map(|child| find_col_from_natural_using_join(child, column))
            }),
        _ => None,
    }
}

/// The `FullSchema`/`FullNames` pair of a plan that is itself a join.
#[must_use]
pub fn join_full_schema(plan: &LogicalPlan) -> Option<(&Schema, &[FieldName])> {
    let join = match plan {
        LogicalPlan::Join(join) => join,
        LogicalPlan::Apply(apply) => &apply.join,
        _ => return None,
    };
    join.full_schema
        .as_ref()
        .map(|schema| (schema, join.full_names.as_slice()))
}

/// Go `containsLateralTableSource(node)` (`:676`): is there a `LATERAL` table
/// source ANYWHERE in this subtree?
///
/// Go descends into `*ast.SelectStmt`'s `From` and every `*ast.SetOprStmt`
/// operand; the Rust AST reaches both through [`QueryStmt`].
#[must_use]
pub fn contains_lateral_table_source(node: &JoinNode) -> bool {
    match node {
        JoinNode::Derived {
            lateral, subquery, ..
        } => *lateral || query_contains_lateral(subquery),
        JoinNode::Join(join) => contains_lateral_in_join(join),
        JoinNode::Table(_) => false,
    }
}

/// The `*ast.Join` arm of the above, split out because `SelectStmt::from` is a
/// [`Join`] (Go's `TableRefsClause.TableRefs`) rather than a [`JoinNode`].
#[must_use]
pub fn contains_lateral_in_join(join: &Join) -> bool {
    match &join.right {
        // The parenthesized single-table form.
        None => contains_lateral_table_source(&join.left),
        Some(right) => {
            contains_lateral_table_source(&join.left) || contains_lateral_table_source(right)
        }
    }
}

/// The `*ast.SelectStmt` / `*ast.SetOprStmt` arms of the above.
fn query_contains_lateral(query: &QueryStmt) -> bool {
    match query {
        QueryStmt::Select(select) => select.from.as_ref().is_some_and(contains_lateral_in_join),
        QueryStmt::SetOpr(set_opr) => set_opr.terms.iter().any(|term| match &term.body {
            tidb_ast::SetOprTermBody::Select(select) => {
                select.from.as_ref().is_some_and(contains_lateral_in_join)
            }
            tidb_ast::SetOprTermBody::Nested(nested) => {
                query_contains_lateral(&QueryStmt::SetOpr(nested.clone()))
            }
        }),
    }
}

/// Go `isImmediateLateralTableSource(node)` (`:721`): is the TOP-LEVEL node
/// itself a `LATERAL` source? A multi-table join on the right is not.
#[must_use]
pub fn is_immediate_lateral_table_source(node: &JoinNode) -> bool {
    match node {
        JoinNode::Derived { lateral, .. } => *lateral,
        JoinNode::Join(join) if join.right.is_none() => {
            is_immediate_lateral_table_source(&join.left)
        }
        _ => false,
    }
}

/// Go `getTableRefsAlias(tableRefs)` (`preprocess.go:2389`), the READ half of
/// `aliasChecker`; the DELETE-tagging half is a boundary above.
#[must_use]
pub fn table_refs_alias(node: &JoinNode) -> Option<&str> {
    match node {
        JoinNode::Join(join) => table_refs_alias(&join.left),
        JoinNode::Table(table_ref) => table_ref.alias.as_deref(),
        JoinNode::Derived { alias, .. } => alias.as_deref(),
    }
}

/// Go `tableAliasKey` (`preprocess.go`): a bare alias, or the qualified name a
/// schema-carrying `TableName` with no alias falls back to.
type TableAliasKey = (String, String);

/// Go `isTableAliasDuplicate(node, tableAliases)` (`preprocess.go:1158`).
///
/// # Errors
///
/// `ErrNonUniqTable` when the alias is already in `table_aliases`.
pub fn is_table_alias_duplicate(
    node: &JoinNode,
    table_aliases: &mut BTreeMap<TableAliasKey, String>,
) -> Result<(), PlanError> {
    // Go's `if ts, ok := node.(*ast.TableSource)`: only a table SOURCE has an
    // alias to collide. A nested `*ast.Join` is walked by the caller.
    let (key, display) = match node {
        JoinNode::Table(table_ref) => match table_ref.alias.as_deref() {
            Some(alias) if !alias.is_empty() => {
                ((String::new(), tidb_mysql::to_lowercase(alias)), alias)
            }
            _ => match table_ref.name.as_slice() {
                // `newQualifiedTableAliasKey(Schema, Name)` when the reference
                // is schema-qualified, `newTableAliasKey(Name)` otherwise.
                [db, table] => (
                    (
                        tidb_mysql::to_lowercase(db),
                        tidb_mysql::to_lowercase(table),
                    ),
                    table.as_str(),
                ),
                [table] => (
                    (String::new(), tidb_mysql::to_lowercase(table)),
                    table.as_str(),
                ),
                _ => return Ok(()),
            },
        },
        JoinNode::Derived { alias, .. } => match alias.as_deref() {
            Some(alias) if !alias.is_empty() => {
                ((String::new(), tidb_mysql::to_lowercase(alias)), alias)
            }
            // Go's `tabName.L == ""` with a non-`TableName` source leaves the
            // key empty and `len(tabName.L) != 0` false, so nothing is
            // recorded and nothing can collide.
            _ => return Ok(()),
        },
        JoinNode::Join(_) => return Ok(()),
    };
    if let Some(existing) = table_aliases.get(&key) {
        let existing = if existing.is_empty() {
            display
        } else {
            existing
        };
        return Err(PlanError::from(
            tidb_plannererrors::ERR_NON_UNIQ_TABLE
                .gen_with_stack_by_args(&[existing.into()]),
        ));
    }
    table_aliases.insert(key, display.to_owned());
    Ok(())
}

/// Go `preprocessor.checkNonUniqTableAlias(stmt)` (`preprocess.go:1589`)
/// over a query block's whole `FROM` join.
///
/// Go threads `p.flag&parentIsJoin` and a stack of alias maps through its
/// walk. A join entered as another's left side shares that one's map; the
/// tables visited there clear the flag, so a join on the right side, `t join
/// (u join t)`, starts a map of its own, as a nested query block does.
///
/// Go skips the whole check under `SQLMode` `ORACLE`; that session mode has no
/// carrier on this seam, so `oracle_mode` is a parameter.
///
/// # Errors
///
/// `ErrNonUniqTable` for the first duplicate alias found.
pub fn check_non_uniq_table_alias_in_join(join: &Join, oracle_mode: bool) -> Result<(), PlanError> {
    if oracle_mode {
        return Ok(());
    }
    // One table cannot repeat another's name.
    if join.right.is_none() && !matches!(join.left, JoinNode::Join(_)) {
        return Ok(());
    }
    check_join_aliases(join, &mut BTreeMap::new())
}

fn check_join_aliases(
    join: &Join,
    aliases: &mut BTreeMap<TableAliasKey, String>,
) -> Result<(), PlanError> {
    is_table_alias_duplicate(&join.left, aliases)?;
    if let Some(right) = &join.right {
        is_table_alias_duplicate(right, aliases)?;
    }
    if let JoinNode::Join(left) = &join.left {
        check_join_aliases(left, aliases)?;
    }
    if let Some(JoinNode::Join(right)) = &join.right {
        check_join_aliases(right, &mut BTreeMap::new())?;
    }
    Ok(())
}

/// The RAII form of Go `checkRecursiveView`'s returned `func()`.
///
/// Go returns a closure the caller `defer`s; a `Drop` impl is the same thing
/// and cannot be forgotten. The stack it pops lives on the builder, so the
/// guard carries the key and the caller re-enters the builder to release it.
#[derive(Clone, Debug)]
#[must_use = "the guard must outlive the view body, or the stack pops too early"]
pub struct ViewBuildGuard {
    key: super::SchemaTableKey,
}

impl ViewBuildGuard {
    /// Releases the guard against the builder that issued it, which is Go's
    /// `delete(b.buildingViewStack, viewFullName)`.
    pub fn release<S: TableSource, C: Columns>(self, builder: &mut PlanBuilder<'_, S, C>) {
        builder.building_view_stack.remove(&self.key);
    }
}

impl<S: TableSource, C: Columns> PlanBuilder<'_, S, C> {
    /// Go `buildTableRefs(ctx, from)` (`:420`).
    ///
    /// # Errors
    ///
    /// Whatever the `FROM` clause's own build returns.
    pub fn build_table_refs(&mut self, from: Option<&Join>) -> Result<LogicalPlan, PlanError> {
        let Some(join) = from else {
            return Ok(self.build_table_dual());
        };
        // Go's preprocessor runs `checkNonUniqTableAlias` over each query
        // block's join tree before the block is built.
        check_non_uniq_table_alias_in_join(join, self.oracle_mode)?;
        // Go `buildTableRefs` enters `buildResultSetNode(ctx, from, false)`.
        self.is_cte = false;
        let saved_building_result_set_node = std::mem::replace(&mut self.building_result_set_node, true);
        let result = self.build_join(join);
        self.building_result_set_node = saved_building_result_set_node;
        // Go resets this per query block. Multiple recursive SELECT blocks
        // may each reference the CTE once; a second reference in one block
        // is still rejected before this deferred reset runs.
        for cte in &mut self.outer_ctes {
            cte.recursive_ref = false;
        }
        result
    }

    /// Go `buildResultSetNode`'s `*ast.TableSource` arm over a derived table
    /// (`:441-576`): the `LATERAL` scoping, the alias rename, the
    /// `AS dt(c1, c2)` column list and the duplicate-name check.
    ///
    /// # Errors
    ///
    /// `ErrViewWrongList` when the column-alias list does not match the
    /// subquery's visible column count, `ErrDupFieldName` for a repeated
    /// output name, or the subquery's own error.
    pub fn build_derived_source(
        &mut self,
        subquery: &QueryStmt,
        alias: Option<&str>,
        lateral: bool,
        column_names: &[String],
    ) -> Result<LogicalPlan, PlanError> {
        // `:441` The LATERAL scoping. A NON-lateral derived table must not see
        // the outer schemas `buildJoin` pushed for its LATERAL siblings, so
        // they are hidden for the duration; a LATERAL one ADOPTS them into
        // ordinary correlated scope, so a plain subquery nested inside it can
        // still resolve them.
        let hidden = (self.lateral_outer_count > 0 && !lateral).then(|| {
            let keep = self.outer_schemas.len() - self.lateral_outer_count;
            let saved_schemas = self.outer_schemas.split_off(keep);
            let saved_names = self.outer_names.split_off(keep);
            let saved_count = std::mem::take(&mut self.lateral_outer_count);
            (saved_schemas, saved_names, saved_count)
        });
        let adopted = (self.lateral_outer_count > 0 && lateral)
            .then(|| std::mem::take(&mut self.lateral_outer_count));
        // Go sets `buildingLateralSubquery` on that same LATERAL arm, scoped
        // to this table source, so a recursive CTE part may ORDER BY / LIMIT
        // inside it.
        let saved_building_lateral = self.building_lateral_subquery;
        if adopted.is_some() {
            self.building_lateral_subquery = true;
        }

        let modified_ctes = self.prepare_cte_check_for_sub_query();
        let built = match subquery {
            QueryStmt::Select(select) => {
                // `:482` "b.optFlag |= rule.FlagConstantPropagation".
                self.opt_flag |= flags::CONSTANT_PROPAGATION;
                self.build_select(select).map(|(plan, _)| plan)
            }
            // `buildResultSetNode`'s `*ast.SetOprStmt` arm (`:579`), which
            // landed in 6d as [`super::set_opr`].
            QueryStmt::SetOpr(set_opr) => {
                self.opt_flag |= flags::CONSTANT_PROPAGATION;
                self.build_set_opr(set_opr)
            }
        };
        self.reset_cte_check_for_subquery(&modified_ctes);

        if let Some((saved_schemas, saved_names, saved_count)) = hidden {
            self.outer_schemas.extend(saved_schemas);
            self.outer_names.extend(saved_names);
            self.lateral_outer_count = saved_count;
        }
        if let Some(saved_count) = adopted {
            self.lateral_outer_count = saved_count;
        }
        self.building_lateral_subquery = saved_building_lateral;
        let mut plan = built?;

        // `:497` The alias rename. A HIDDEN name is passed through untouched,
        // and a derived table's `DBName` is CLEARED so an error message reads
        // "alias.col" rather than "db.alias.col".
        let mut names = plan.output_names().to_vec();
        if let Some(alias) = alias.filter(|alias| !alias.is_empty()) {
            for name in &mut names {
                if name.hidden {
                    continue;
                }
                name.names.database = IdentifierMetadata::default();
                name.names.table = IdentifierMetadata::new(alias);
            }
        }

        // `:556` "TableName is not a select block": a derived table's block
        // records its alias, which join-hint aliases read.
        if let Some(first) = names.first() {
            self.select_block_as_names
                .write().unwrap()
                .insert(plan.query_block_offset(), first.names.table.lower.to_string());
        }

        // `:530` The `AS dt(c1, c2, ...)` column list, harvested from
        // `driver/from.rs:1484` `rename_derived_columns` (whose
        // `ViewWrongList` error is this same one).
        if !column_names.is_empty() {
            let visible = names.iter().filter(|name| !name.hidden).count();
            if visible != column_names.len() {
                return Err(PlanError::from(
                    tidb_dbterror::ERR_VIEW_WRONG_LIST.gen_with_stack_by_args(&[]),
                ));
            }
            let mut aliases = column_names.iter();
            for name in names.iter_mut().filter(|name| !name.hidden) {
                let Some(alias) = aliases.next() else { break };
                name.names.column = IdentifierMetadata::new(alias);
                name.names.original_column = IdentifierMetadata::new(alias);
            }
        }

        // NOT `LogicalPlan::set_output_names`: that is Go
        // `BaseLogicalPlan.SetOutputNames`, which FORWARDS to `children[0]`.
        // A derived table's alias belongs to the projection at its root.
        plan.base_mut().base.set_output_names(names);
        Ok(plan)
    }

    /// Go `buildJoin(ctx, joinNode)` (`:736`).
    ///
    /// Ported: the single-operand unwrap, the `LATERAL` outer-schema push and
    /// its two-condition apply decision, the opt-flag set, the handle-map
    /// merge, the schema/name merge, the three join types with their
    /// `ResetNotNullFlag`, the `FullSchema`/`FullNames` merge with the RIGHT
    /// join's side swap, the hint preference, and the
    /// `NATURAL`/`USING`/`ON` dispatch — including the rule that an INNER join
    /// with an `ON` clause returns a [`LogicalSelection`] ABOVE the join
    /// rather than attaching the conditions to it.
    ///
    /// # Errors
    ///
    /// Any child's error, an `ON` clause containing a subquery, or a
    /// `NATURAL`/`USING` clause's own ambiguity/unknown-column errors.
    pub fn build_join(&mut self, join_node: &Join) -> Result<LogicalPlan, PlanError> {
        // `:738` "For this scenario joinNode.Right is nil and we only build
        // the left ResultSetNode."
        let Some(right_node) = join_node.right.as_ref() else {
            return self.build_result_set_node(&join_node.left);
        };

        let is_lateral = contains_lateral_table_source(right_node);
        // Go master: "Current FULL OUTER JOIN limitations: 1)
        // NATURAL/USING/full-join-without-ON are still out of scope. 2) FULL
        // OUTER JOIN is enabled in volcano path only. 3) LATERAL is rejected
        // before the LogicalApply path can consume the join type and silently
        // turn it into an inner apply."
        if join_node.tp == JoinType::Full {
            let not_supported = |what: &str| {
                PlanError::from(tidb_plannererrors::ERR_NOT_SUPPORTED_YET.gen_with_stack_by_args(&[what.to_owned().into()]))
            };
            if !self.enable_full_outer_join {
                return Err(not_supported("FULL OUTER JOIN"));
            }
            if self.enable_cascades_planner {
                return Err(not_supported("FULL OUTER JOIN with cascades planner"));
            }
            if join_node.natural || !join_node.using.is_empty() || join_node.on.is_none() || is_lateral {
                return Err(not_supported("FULL OUTER JOIN"));
            }
        }

        self.opt_flag |= flags::PREDICATE_PUSH_DOWN | flags::JOIN_KEY_TYPE_CAST;
        // "Don't enable join reorder for LATERAL (similar to StraightJoin).
        // LATERAL has order dependencies: right side can reference left side."
        if !is_lateral {
            self.opt_flag |= flags::JOIN_REORDER;
        }
        self.opt_flag |= flags::PREDICATE_SIMPLIFICATION | flags::EMPTY_SELECTION_ELIMINATOR;

        let left_plan = self.build_result_set_node(&join_node.left)?;

        // `:765` For LATERAL, the left side's schema becomes an OUTER schema
        // while the right side is built, so its columns resolve as correlated
        // ones. A `USING`/`NATURAL` left side contributes its FULL schema,
        // which still holds the coalesced-away duplicates.
        let pushed_lateral = if is_lateral {
            let (outer_schema, outer_names) = match find_join_full_schema(&left_plan) {
                Some((schema, names)) => {
                    (std::sync::Arc::new(schema.clone()), std::sync::Arc::new(names.to_vec()))
                }
                None => snapshot_schema_and_names(&left_plan),
            };
            // Go: "The left side is also the source of the right side's
            // correlated columns for masking, like the outer plan of a
            // subquery."
            self.push_masking_outer_plan(&left_plan)?;
            self.outer_schemas.push(outer_schema);
            self.outer_names.push(outer_names);
            self.lateral_outer_count += 1;
            true
        } else {
            false
        };

        let right_built = self.build_result_set_node(right_node);
        if pushed_lateral {
            // Go's single `defer`: popped on the error path too.
            self.outer_schemas.pop();
            self.outer_names.pop();
            self.masking_outer_plans.pop();
            self.lateral_outer_count -= 1;
        }
        let mut right_plan = right_built?;

        // `:806` The apply decision, which is deliberately TIGHTER than the
        // push decision: only an immediately-LATERAL right operand, or a right
        // plan that really does correlate with THIS left side.
        if is_lateral {
            let outer_schema = match find_join_full_schema(&left_plan) {
                Some((schema, _)) => schema.clone(),
                None => left_plan.schema().cloned().unwrap_or_default(),
            };
            let cor_cols =
                extract_cor_columns_by_schema_4_logical_plan(&mut right_plan, &outer_schema);
            if is_immediate_lateral_table_source(right_node) || !cor_cols.is_empty() {
                return self.build_lateral_join(left_plan, right_plan, join_node);
            }
        }

        // `:829` "The recursive part in CTE must not be on the right side of a
        // LEFT JOIN."
        if let LogicalPlan::CTETable(cte) = &right_plan {
            if join_node.tp == JoinType::Left {
                return Err(PlanError::from(
                    tidb_plannererrors::ERR_CTERECURSIVE_FORBIDDEN_JOIN_ORDER
                        .gen_with_stack_by_args(&[(cte.name.clone()).into()]),
                ));
            }
        }

        self.handle_helper.pop_two_and_merge().ok_or_else(|| {
            PlanError::internal("handleHelper does not hold both join children's maps")
        })?;

        // Section 3: everything Go reads off the children AFTER `SetChildren`.
        let (left_schema, left_names) = snapshot_schema_and_names(&left_plan);
        let (right_schema, right_names) = snapshot_schema_and_names(&right_plan);
        let left_len = left_schema.columns.len();
        // Only a child that is itself a join has one: an inner join with ON is
        // a selection here, and shows its visible schema.
        let left_full = join_full_schema(&left_plan)
            .map(|(schema, names)| (schema.clone(), names.to_vec()));
        let right_full = join_full_schema(&right_plan)
            .map(|(schema, names)| (schema.clone(), names.to_vec()));

        let mut join_plan = LogicalJoin::new(
            self.base(LogicalJoin::TYPE),
            // The join type is set below; `InnerJoin` is Go's zero value.
            LogicalJoinType::Inner,
        );
        join_plan.straight_join = join_node.straight || self.in_straight_join;
        join_plan.base.set_children(vec![left_plan, right_plan]);

        let mut schema = merge_schema(Some(&left_schema), Some(&right_schema)).unwrap_or_default();
        let mut names: Vec<FieldName> = left_names.to_vec();
        names.extend(right_names.iter().cloned());
        let schema_len = schema.columns.len();

        // `:843` The join type, and the nullability the outer side loses.
        match join_node.tp {
            JoinType::Left => {
                self.opt_flag |= flags::ELIMINATE_OUTER_JOIN | flags::OUTER_JOIN_TO_SEMI_JOIN;
                join_plan.join_type = LogicalJoinType::LeftOuter;
                tidb_planner_util::null_misc::reset_not_null_flag(&mut schema, left_len, schema_len);
            }
            JoinType::Right => {
                self.opt_flag |= flags::ELIMINATE_OUTER_JOIN | flags::OUTER_JOIN_TO_SEMI_JOIN;
                join_plan.join_type = LogicalJoinType::RightOuter;
                tidb_planner_util::null_misc::reset_not_null_flag(&mut schema, 0, left_len);
            }
            // Go master: "The rule EliminateOuterJoin does not remove full
            // outer joins, but null-rejected predicates may simplify a full
            // outer join into a one-sided outer join or an inner join."
            JoinType::Full => {
                self.opt_flag |= flags::ELIMINATE_OUTER_JOIN;
                join_plan.join_type = LogicalJoinType::FullOuter;
                tidb_planner_util::null_misc::reset_not_null_flag(&mut schema, 0, schema_len);
            }
            JoinType::Cross => join_plan.join_type = LogicalJoinType::Inner,
        }
        join_plan.base.base.set_schema(Some(schema));
        join_plan.base.base.set_output_names(names);

        // `:860` The `FullSchema`/`FullNames` merge. A child that already
        // carries one contributes it; otherwise its own schema is its full
        // schema. For a RIGHT join the two are SWAPPED first so that `l`
        // always means the OUTER side, which is what the `Redundant` marking
        // in [`Self::coalesce_common_columns`] then relies on.
        let (mut l_full_schema, mut l_full_names) =
            left_full.unwrap_or_else(|| ((*left_schema).clone(), left_names.to_vec()));
        let (mut r_full_schema, mut r_full_names) =
            right_full.unwrap_or_else(|| ((*right_schema).clone(), right_names.to_vec()));
        if join_node.tp == JoinType::Right {
            std::mem::swap(&mut l_full_schema, &mut r_full_schema);
            std::mem::swap(&mut l_full_names, &mut r_full_names);
        }
        let l_full_len = l_full_schema.columns.len();
        let mut full_schema =
            merge_schema(Some(&l_full_schema), Some(&r_full_schema)).unwrap_or_default();
        if matches!(join_node.tp, JoinType::Left | JoinType::Right) {
            let full_len = full_schema.columns.len();
            tidb_planner_util::null_misc::reset_not_null_flag(&mut full_schema, l_full_len, full_len);
        } else if join_node.tp == JoinType::Full {
            let full_len = full_schema.columns.len();
            tidb_planner_util::null_misc::reset_not_null_flag(&mut full_schema, 0, full_len);
        }
        join_plan.full_schema = Some(full_schema);
        join_plan.full_names = l_full_names
            .iter()
            .chain(r_full_names.iter())
            .cloned()
            .collect();

        // `:900` "Set preferred join algorithm if some join hints is specified
        // by user."
        let join_hints = self.join_hints.clone();
        let child_offset =
            |index: usize, plan: &LogicalJoin| plan.base.children()[index].query_block_offset();
        let (left_offset, right_offset) = (child_offset(0, &join_plan), child_offset(1, &join_plan));
        set_preferred_join_type_and_order(
            &mut join_plan,
            &join_hints,
            (&left_names, left_offset),
            (&right_names, right_offset),
            self.ctx,
        );

        if join_node.natural {
            self.build_natural_join(
                &mut join_plan,
                (&left_schema, &left_names),
                (&right_schema, &right_names),
                join_node.tp,
            )?;
        } else if !join_node.using.is_empty() {
            self.build_using_clause(
                &mut join_plan,
                (&left_schema, &left_names),
                (&right_schema, &right_names),
                join_node,
            )?;
        } else if let Some(on) = join_node.on.as_ref() {
            self.cur_clause = ClauseCode::On;
            let (join, on_condition) = self.rewrite_on_condition(
                on,
                LogicalPlan::Join(Box::new(join_plan)),
                || {
                    PlanError::from(tidb_terror::MysqlError::unknown(
                        "ON condition doesn't support subqueries yet",
                    ))
                },
            )?;
            let LogicalPlan::Join(join) = join else {
                unreachable!("an ON clause keeps its join");
            };
            join_plan = *join;
            // `:930` "Keep these expressions as a LogicalSelection upon the
            // inner join, in order to apply possible decorrelate
            // optimizations. The ON clause is actually treated as a WHERE
            // clause now."
            if join_plan.join_type == LogicalJoinType::Inner {
                let mut selection =
                    LogicalSelection::new(self.base(LogicalSelection::TYPE), on_condition);
                selection
                    .base
                    .set_children(vec![LogicalPlan::Join(Box::new(join_plan))]);
                return Ok(LogicalPlan::Selection(Box::new(selection)));
            }
            let builder = RealFunctionBuilder::new(self.ctx);
            let opts = SubstituteOptions::new(&builder);
            // A subquery attached to the right child added its columns there.
            let (right_schema, _) = snapshot_schema_and_names(&join_plan.base.children()[1]);
            join_plan.attach_on_conds(&on_condition, &left_schema, &right_schema, &opts);
        }
        Ok(LogicalPlan::Join(Box::new(join_plan)))
    }

    /// Go `b.rewrite(ctx, joinNode.On.Expr, join, nil, false)`: the ON clause
    /// is rewritten over the join, so an uncorrelated scalar or EXISTS
    /// subquery is planned and evaluated into a constant, or joined to the
    /// join's right child when none may run while planning; one that would
    /// replace the join with an apply or a semi-join (`newPlan != join`) is
    /// `refused`. Answers the join and the clause's conjuncts.
    fn rewrite_on_condition(
        &mut self,
        on: &tidb_ast::Expr,
        join: LogicalPlan,
        refused: impl FnOnce() -> PlanError,
    ) -> Result<(LogicalPlan, Vec<Expression>), PlanError> {
        let join_id = join.id();
        let mut scratch = Self::clause_scratch(on);
        let (join, lowered) = self.lower_scalar_subqueries(join, &mut scratch, &BTreeMap::new())?;
        if join.id() != join_id {
            return Err(refused());
        }
        let mut markers = BTreeMap::new();
        if lowered {
            let (schema, _) = snapshot_schema_and_names(&join);
            markers.insert(MarkerKind::Column, schema.columns.clone());
        }
        let condition = into_cnf_items(self.rewrite_scalar_with_plan(&scratch, &join, &markers)?);
        Ok((join, condition))
    }

    /// Go `buildLateralJoin(ctx, leftPlan, rightPlan, joinNode)` (`:956`):
    /// a `LATERAL` derived table is a `LogicalApply` with `InnerJoin` or
    /// `LeftOuterJoin`.
    ///
    /// # Errors
    ///
    /// `ErrInvalidLateralJoin` for `NATURAL`, `USING`, or `RIGHT JOIN` beside
    /// `LATERAL`, or the `ON` clause's own error.
    pub fn build_lateral_join(
        &mut self,
        left_plan: LogicalPlan,
        mut right_plan: LogicalPlan,
        join_node: &Join,
    ) -> Result<LogicalPlan, PlanError> {
        // `:961` "NATURAL JOIN and USING clauses are not supported with
        // LATERAL derived tables."
        if join_node.natural {
            return Err(PlanError::from(
                tidb_plannererrors::ERR_INVALID_LATERAL_JOIN.gen_with_stack_by_args(&[
                    "NATURAL JOIN is not supported with LATERAL".into(),
                ]),
            ));
        }
        if !join_node.using.is_empty() {
            return Err(PlanError::from(
                tidb_plannererrors::ERR_INVALID_LATERAL_JOIN.gen_with_stack_by_args(&[
                    "USING clause is not supported with LATERAL".into(),
                ]),
            ));
        }
        // "Supports INNER JOIN, comma syntax (which the parser represents as
        // CrossJoin) and LEFT JOIN." (Go master d152e4b78d3)
        let join_type = match join_node.tp {
            JoinType::Left => {
                // "Once the Apply is decorrelated into a plain LogicalJoin it
                // becomes a candidate for the outer-join simplification rules,
                // same as a non-LATERAL LEFT JOIN."
                self.opt_flag |= flags::ELIMINATE_OUTER_JOIN | flags::OUTER_JOIN_TO_SEMI_JOIN;
                LogicalJoinType::LeftOuter
            }
            JoinType::Right => {
                return Err(PlanError::from(
                    tidb_plannererrors::ERR_INVALID_LATERAL_JOIN
                        .gen_with_stack_by_args(&[
                            "RIGHT JOIN is not supported with LATERAL".into()
                        ]),
                ))
            }
            // Comma syntax and an explicit `INNER JOIN` are the same node.
            JoinType::Cross => LogicalJoinType::Inner,
            // `buildJoin` refuses a LATERAL full outer join first.
            JoinType::Full => unreachable!("FULL OUTER JOIN with LATERAL is refused before the apply"),
        };

        let outer_schema = match find_join_full_schema(&left_plan) {
            Some((schema, _)) => schema.clone(),
            None => left_plan.schema().cloned().unwrap_or_default(),
        };
        let cor_cols = extract_cor_columns_by_schema_4_logical_plan(&mut right_plan, &outer_schema);

        self.opt_flag |= flags::PREDICATE_PUSH_DOWN
            | flags::BUILD_KEY_INFO
            | flags::DECORRELATE
            | flags::CONSTANT_PROPAGATION;

        let (left_schema, left_names) = snapshot_schema_and_names(&left_plan);
        let (right_schema, right_names) = snapshot_schema_and_names(&right_plan);
        let left_full = find_join_full_schema(&left_plan)
            .map(|(schema, names)| (schema.clone(), names.to_vec()));
        let right_full = find_join_full_schema(&right_plan)
            .map(|(schema, names)| (schema.clone(), names.to_vec()));

        let mut apply = LogicalApply::new(self.base(LogicalApply::TYPE), join_type);
        apply.cor_cols = cor_cols;
        // "Allow decorrelation; optimizer will decide if safe."
        apply.no_decorrelate = false;
        // "Mark as LATERAL join to prevent unsafe elimination in PruneColumns."
        apply.is_lateral = true;
        apply.join.base.set_children(vec![left_plan, right_plan]);

        let mut schema = merge_schema(Some(&left_schema), Some(&right_schema)).unwrap_or_default();
        if join_type == LogicalJoinType::LeftOuter {
            let schema_len = schema.len();
            tidb_planner_util::null_misc::reset_not_null_flag(&mut schema, left_schema.len(), schema_len);
        }
        apply.join.base.base.set_schema(Some(schema));
        // `:1017` The names are CLONED and the `DBName` is deliberately NOT
        // overridden: a real table inside the right subtree must keep its own
        // so that `ORDER BY test.t2.a` still resolves.
        let mut names: Vec<FieldName> = left_names.to_vec();
        names.extend(right_names.iter().cloned());
        apply.join.base.base.set_output_names(names);

        // `:1029` The same `FullSchema`/`FullNames` merge `buildJoin` does.
        // There is no RIGHT-join swap because `LATERAL` refuses `RIGHT JOIN`
        // above. LEFT JOIN null-extends the inner side, so its FullSchema
        // columns lose NOT NULL just like the visible schema above.
        let (l_full_schema, l_full_names) =
            left_full.unwrap_or_else(|| ((*left_schema).clone(), left_names.to_vec()));
        let (r_full_schema, r_full_names) =
            right_full.unwrap_or_else(|| ((*right_schema).clone(), right_names.to_vec()));
        let mut full_schema =
            merge_schema(Some(&l_full_schema), Some(&r_full_schema)).unwrap_or_default();
        if join_type == LogicalJoinType::LeftOuter {
            let full_len = full_schema.len();
            tidb_planner_util::null_misc::reset_not_null_flag(&mut full_schema, l_full_schema.len(), full_len);
        }
        apply.join.full_schema = Some(full_schema);
        apply.join.full_names = l_full_names
            .iter()
            .chain(r_full_names.iter())
            .cloned()
            .collect();

        // boundary: `setIsInApplyForCTE(rightPlan, ap.FullSchema)` (`:1066`);
        // see this module's boundaries.

        if let Some(on) = join_node.on.as_ref() {
            self.cur_clause = ClauseCode::On;
            let (lateral, on_condition) = self.rewrite_on_condition(
                on,
                LogicalPlan::Apply(Box::new(apply)),
                || {
                    PlanError::from(
                        tidb_plannererrors::ERR_INVALID_LATERAL_JOIN
                            .gen_with_stack_by_args(&["ON condition contains subqueries".into()]),
                    )
                },
            )?;
            let LogicalPlan::Apply(lateral) = lateral else {
                unreachable!("an ON clause keeps its join");
            };
            apply = *lateral;
            let builder = RealFunctionBuilder::new(self.ctx);
            let opts = SubstituteOptions::new(&builder);
            // A subquery attached to the right child added its columns there.
            let (right_schema, _) = snapshot_schema_and_names(&apply.join.base.children()[1]);
            apply.join.attach_on_conds(&on_condition, &left_schema, &right_schema, &opts);
        }

        self.handle_helper.pop_two_and_merge().ok_or_else(|| {
            PlanError::internal("handleHelper does not hold both join children's maps")
        })?;

        let join_hints = self.join_hints.clone();
        let left_offset = apply.join.base.children()[0].query_block_offset();
        let right_offset = apply.join.base.children()[1].query_block_offset();
        set_preferred_join_type_and_order(
            &mut apply.join,
            &join_hints,
            (&left_names, left_offset),
            (&right_names, right_offset),
            self.ctx,
        );
        Ok(LogicalPlan::Apply(Box::new(apply)))
    }

    /// Go `buildUsingClause(p, leftPlan, rightPlan, join)` (`:1104`).
    ///
    /// The UPDATE/DELETE restore arm is a dropped narrowing; see this module.
    ///
    /// # Errors
    ///
    /// `ErrAmbiguous` for a `USING` column appearing twice on one side, or
    /// `ErrUnknownColumn` for one that is not common to both.
    pub fn build_using_clause(
        &self,
        p: &mut LogicalJoin,
        left: (&Schema, &[FieldName]),
        right: (&Schema, &[FieldName]),
        join: &Join,
    ) -> Result<(), PlanError> {
        let mut filter: BTreeMap<String, bool> = join
            .using
            .iter()
            .map(|path| {
                let col = path.last().map(|part| part.as_str()).unwrap_or("");
                (tidb_mysql::to_lowercase(col), true)
            })
            .collect();
        self.coalesce_common_columns(p, left, right, join.tp, Some(&mut filter))
    }

    /// Go `buildNaturalJoin(p, leftPlan, rightPlan, join)` (`:1128`): the same
    /// coalescing with NO filter, so every common column matches.
    ///
    /// # Errors
    ///
    /// `ErrAmbiguous` when a common column name is not unique on one side.
    pub fn build_natural_join(
        &self,
        p: &mut LogicalJoin,
        left: (&Schema, &[FieldName]),
        right: (&Schema, &[FieldName]),
        join_tp: JoinType,
    ) -> Result<(), PlanError> {
        self.coalesce_common_columns(p, left, right, join_tp, None)
    }

    /// Go `coalesceCommonColumns(p, leftPlan, rightPlan, joinTp, filter)`
    /// (`:1142`), the whole of it.
    ///
    /// The standard's column order — the coalesced common columns first, in
    /// LEFT order, then the rest of the left, then the rest of the right — is
    /// produced exactly as Go produces it: by ROTATING each matched column to
    /// position `commonLen` in both sides' cloned column and name vectors.
    ///
    /// For a `RIGHT` join the two sides are SWAPPED first, so "left" below
    /// means the join's OUTER side throughout, and the `Redundant` flag then
    /// lands on the side the outer join does not keep. That is the swap
    /// [`Self::build_join`]'s `FullSchema` merge already performed, and the
    /// two must agree — the index this writes into `FullNames` is an index
    /// into the SWAPPED full schema.
    ///
    /// # Errors
    ///
    /// `ErrAmbiguous` and `ErrUnknownColumn`, as Go raises them.
    pub fn coalesce_common_columns(
        &self,
        p: &mut LogicalJoin,
        left: (&Schema, &[FieldName]),
        right: (&Schema, &[FieldName]),
        join_tp: JoinType,
        filter: Option<&mut BTreeMap<String, bool>>,
    ) -> Result<(), PlanError> {
        let mut lsc = left.0.clone();
        let mut rsc = right.0.clone();
        // The outer join's inner side is nullable in the coalesced output.
        match join_tp {
            JoinType::Left => {
                let len = rsc.columns.len();
                tidb_planner_util::null_misc::reset_not_null_flag(&mut rsc, 0, len);
            }
            JoinType::Right => {
                let len = lsc.columns.len();
                tidb_planner_util::null_misc::reset_not_null_flag(&mut lsc, 0, len);
            }
            JoinType::Full => {
                let (left_len, right_len) = (lsc.columns.len(), rsc.columns.len());
                tidb_planner_util::null_misc::reset_not_null_flag(&mut lsc, 0, left_len);
                tidb_planner_util::null_misc::reset_not_null_flag(&mut rsc, 0, right_len);
            }
            JoinType::Cross => {}
        }
        // Go aliases `lColumns`/`rColumns` onto `lsc`/`rsc`'s slices and then
        // swaps the ALIASES for a RIGHT join while `lsc`/`rsc` keep their
        // original meaning — the final `conds` loop reads `lsc.Columns[i]` and
        // `rsc.Columns[i]`, NOT the aliases. Both are kept here for the same
        // reason.
        let swapped = join_tp == JoinType::Right;
        let (mut l_columns, mut r_columns) = if swapped {
            (rsc.columns.clone(), lsc.columns.clone())
        } else {
            (lsc.columns.clone(), rsc.columns.clone())
        };
        let (mut l_names, mut r_names) = if swapped {
            (right.1.to_vec(), left.1.to_vec())
        } else {
            (left.1.to_vec(), right.1.to_vec())
        };

        match filter.as_ref() {
            Some(filter) => {
                // "Check using clause with ambiguous columns."
                for names in [&l_names, &r_names] {
                    let mut seen = BTreeSet::new();
                    for name in names {
                        if !filter.contains_key(name.names.column.lower.as_str()) {
                            continue;
                        }
                        if !seen.insert(name.names.column.lower.clone()) {
                            return Err(ambiguous(&name.names.column.lower));
                        }
                    }
                }
            }
            None => {
                // "(t3 cross join t4) natural join t1": a cross join can
                // present the same name twice, and then no common column of a
                // NATURAL join is well defined.
                let mut l_name_map: BTreeMap<tidb_ast::Name, usize> = BTreeMap::new();
                let mut r_name_map: BTreeMap<tidb_ast::Name, usize> = BTreeMap::new();
                let mut common_names = Vec::new();
                for (index, name) in l_names.iter().enumerate() {
                    if is_extra_column_name(&name.names.column.lower)
                        || l_columns.get(index).is_some_and(|column| column.is_hidden)
                    {
                        continue;
                    }
                    *l_name_map
                        .entry(name.names.column.lower.clone())
                        .or_insert(0) += 1;
                }
                for (index, name) in r_names.iter().enumerate() {
                    if is_extra_column_name(&name.names.column.lower)
                        || r_columns.get(index).is_some_and(|column| column.is_hidden)
                    {
                        continue;
                    }
                    *r_name_map
                        .entry(name.names.column.lower.clone())
                        .or_insert(0) += 1;
                    if let Some(count) = l_name_map.get(name.names.column.lower.as_str()) {
                        if *count > 1 {
                            return Err(ambiguous(&name.names.column.lower));
                        }
                        common_names.push(name.names.column.lower.clone());
                    }
                }
                for common in &common_names {
                    if r_name_map.get(common).copied().unwrap_or(0) > 1 {
                        return Err(ambiguous(common));
                    }
                }
            }
        }

        // "Find out all the common columns and put them ahead."
        let mut filter = filter;
        let mut common_len = 0usize;
        for i in 0..l_names.len() {
            if is_extra_column_name(&l_names[i].names.column.lower)
                || l_columns.get(i).is_some_and(|column| column.is_hidden)
            {
                continue;
            }
            for j in common_len..r_names.len() {
                if r_columns.get(j).is_some_and(|column| column.is_hidden) {
                    continue;
                }
                if l_names[i].names.column.lower != r_names[j].names.column.lower {
                    continue;
                }
                if let Some(filter) = filter.as_deref_mut() {
                    if !filter.is_empty() {
                        match filter.get_mut(l_names[i].names.column.lower.as_str()) {
                            // The USING list does not name this column, so it
                            // is NOT common: Go breaks out of the inner loop,
                            // leaving the left column where it is.
                            None | Some(false) => break,
                            // "Mark this column exist."
                            Some(slot) => *slot = false,
                        }
                    }
                }
                // Go's two `copy`s per side are a rotation of the element at
                // `i` (resp. `j`) down to `common_len`.
                l_columns[common_len..=i].rotate_right(1);
                l_names[common_len..=i].rotate_right(1);
                r_columns[common_len..=j].rotate_right(1);
                r_names[common_len..=j].rotate_right(1);
                common_len += 1;
                break;
            }
        }

        if let Some(filter) = filter.as_deref() {
            if !filter.is_empty() && filter.len() != common_len {
                if let Some((column, _)) = filter.iter().find(|(_, not_exist)| **not_exist) {
                    return Err(PlanError::from(
                        tidb_plannererrors::ERR_UNKNOWN_COLUMN.gen_with_stack_by_args(
                            &[tidb_hack::go_to_lower(column).into(), "from clause".into()],
                        ),
                    ));
                }
            }
        }

        // The coalesced output: every left column (the common ones now first),
        // then the right columns the coalescing did NOT absorb.
        let mut schema_columns = l_columns.clone();
        schema_columns.extend_from_slice(&r_columns[common_len.min(r_columns.len())..]);
        let mut names = l_names.clone();
        names.extend_from_slice(&r_names[common_len.min(r_names.len())..]);

        let builder = RealFunctionBuilder::new(self.ctx);
        let mut conditions = Vec::with_capacity(common_len);
        let mut redundant_mappings = Vec::with_capacity(common_len);
        for i in 0..common_len {
            // Go reads `lsc.Columns[i]`/`rsc.Columns[i]` here — the ROTATED
            // clones, not the swapped aliases.
            // Go reads `lsc.Columns[i]`/`rsc.Columns[i]`: the ORIGINAL left
            // and right sides. The RIGHT-join swap moved the ALIASES
            // `lColumns`/`rColumns`, not `lsc`/`rsc`, so it is undone here.
            let (Some(lc), Some(rc)) = (if swapped {
                (r_columns.get(i), l_columns.get(i))
            } else {
                (l_columns.get(i), r_columns.get(i))
            }) else {
                break;
            };
            let condition = builder
                .new_function(
                    "eq",
                    Some(FieldType::new(FieldTypeCode::Tiny)),
                    vec![
                        Expression::Column(lc.clone()),
                        Expression::Column(rc.clone()),
                    ],
                )?;
            conditions.push(condition);
            if let Some(full_schema) = p.full_schema.as_ref() {
                // "since FullSchema is derived from left and right schema in
                // upper layer, so rc/lc must be in FullSchema."
                if swapped {
                    // "Right join keeps right side as canonical output for
                    // USING/NATURAL common columns."
                    let index = full_schema.column_index(lc);
                    if let Ok(index) = usize::try_from(index) {
                        if let Some(name) = p.full_names.get_mut(index) {
                            name.redundant = true;
                        }
                    }
                    redundant_mappings.push((lc.clone(), rc.clone()));
                } else {
                    // "For inner/left join, left side is the canonical visible
                    // output."
                    let index = full_schema.column_index(rc);
                    if let Ok(index) = usize::try_from(index) {
                        if let Some(name) = p.full_names.get_mut(index) {
                            name.redundant = true;
                        }
                    }
                    redundant_mappings.push((rc.clone(), lc.clone()));
                }
            }
        }

        let coalesced_schema = Schema::new(schema_columns);
        p.base.base.set_schema(Some(coalesced_schema.clone()));
        p.base.base.set_output_names(names);
        if self.in_update_or_delete_stmt {
            // "We do not need to coalesce columns for update and delete."
            // (`buildUsingClause`/`buildNaturalJoin`): restore the merged
            // child schema, and skip the redundant mapping registration,
            // whose output indexes would be stale (`coalesceCommonColumns`).
            let merged = Schema::new(
                left.0
                    .columns
                    .iter()
                    .chain(right.0.columns.iter())
                    .cloned()
                    .collect(),
            );
            p.base.base.set_schema(Some(merged));
            p.base
                .base
                .set_output_names(left.1.iter().chain(right.1.iter()).cloned().collect());
        } else {
            for (redundant, visible) in &redundant_mappings {
                p.register_redundant_column_mapping(redundant, visible, &coalesced_schema);
            }
        }
        conditions.extend(std::mem::take(&mut p.other_conditions));
        p.other_conditions = conditions;
        Ok(())
    }

    /// Go `buildMemTable(ctx, dbName, tableInfo)` (`:5372`), over
    /// [`SourceTable`].
    ///
    /// "We can use the `TableInfo.Columns` directly because the memory table
    /// has a stable schema and there is no online DDL on the memory table."
    /// The `Extractor` switch is
    /// [`crate::memtable_predicate_extractor::MemTableExtractor::for_table`].
    pub fn build_mem_table(
        &mut self,
        db_name: &str,
        table: &SourceTable,
        alias: Option<&str>,
    ) -> LogicalPlan {
        let table_name = table.table_name();
        let visible_table = alias.unwrap_or(&table_name);
        let mut schema_columns = Vec::with_capacity(table.columns.len());
        let mut names = Vec::with_capacity(table.columns.len());
        let mut handle_cols: Option<HandleCols> = None;
        for source_column in table.columns.iter() {
            names.push(FieldName {
                names: FieldNameMetadata {
                    database: IdentifierMetadata::new(db_name),
                    table: IdentifierMetadata::new(visible_table),
                    original_table: IdentifierMetadata::new(&table.table_name()),
                    column: IdentifierMetadata::new(source_column.read().name.original()),
                    original_column: IdentifierMetadata::new(source_column.read().name.original()),
                },
                ..FieldName::default()
            });
            let mut column = Column::new(self.column_ids.alloc(), source_column.read().field_type.clone());
            column.id = source_column.read().id;
            if table.pk_is_handle() && source_column.read().field_type.has_flag(FieldTypeFlags::PRI_KEY) {
                handle_cols = self.plan_handle_cols(table, std::slice::from_ref(&column), true);
            }
            schema_columns.push(column);
        }

        // Go pushes a nil map when the table has no handle, which is
        // `push_empty`.
        match handle_cols {
            Some(handle) => {
                let mut map = super::handle_col_helper::HandleColMap::new();
                map.insert(table.table_id(), vec![handle]);
                self.handle_helper.push_map(map);
            }
            None => self.handle_helper.push_empty(),
        }

        let columns: Vec<MemTableColumn> = table
            .columns
            .iter()
            .map(|source_column| MemTableColumn {
                id: source_column.read().id,
                name: source_column.read().name.original().to_owned(),
            })
            .collect();
        let mut mem_table = LogicalMemTable::new(
            self.base(LogicalMemTable::TYPE),
            db_name,
            table
                .table_info
                .clone()
                .expect("a memory table carries its TableInfo"),
        );
        mem_table.columns = columns;
        // Some memory tables can receive some predicates.
        mem_table.extractor =
            crate::memtable_predicate_extractor::MemTableExtractor::for_table(
                db_name,
                &table.table_name(),
            )
            .map(|extractor| {
                Box::new(extractor) as Box<dyn tidb_planner_core_base::MemTablePredicateExtractor>
            });
        // Go sets the summary tables' `QueryTimeRange` with their extractors.
        if db_name.eq_ignore_ascii_case("information_schema")
            && matches!(
                table.table_name().to_ascii_uppercase().as_str(),
                "INSPECTION_RESULT"
                    | "INSPECTION_SUMMARY"
                    | "METRICS_SUMMARY"
                    | "METRICS_SUMMARY_BY_LABEL"
            )
        {
            mem_table.query_time_range = self.time_range_for_summary_table();
        }
        mem_table
            .base
            .base
            .set_schema(Some(Schema::new(schema_columns)));
        mem_table.base.base.set_output_names(names);
        LogicalPlan::MemTable(Box::new(mem_table))
    }

    /// Go `checkRecursiveView(dbName, tableName)` (`:5487`), returning the
    /// RAII form of the `func()` Go's caller defers.
    ///
    /// The `renameView` arm is a dropped 6a narrowing (`b.capFlag` and
    /// `b.renamingViewName` have no producer on the SELECT path).
    ///
    /// # Errors
    ///
    /// `ErrViewRecursive` when the view is already on the building stack.
    pub fn check_recursive_view(
        &mut self,
        db_name: &str,
        table_name: &str,
    ) -> Result<ViewBuildGuard, PlanError> {
        let key: super::SchemaTableKey = (
            tidb_mysql::to_lowercase(db_name),
            tidb_mysql::to_lowercase(table_name),
        );
        // "If this view has already been on the building stack, it means this
        // view contains a recursive definition."
        if self.building_view_stack.contains(&key) {
            return Err(PlanError::from(
                tidb_plannererrors::ERR_VIEW_RECURSIVE
                    .gen_with_stack_by_args(&[db_name.into(), table_name.into()]),
            ));
        }
        // "If the view is being renamed, we return the mysql compatible error
        // message."
        if self.renaming_view_name.as_ref() == Some(&key) {
            return Err(PlanError::from(
                tidb_plannererrors::ERR_NO_SUCH_TABLE
                    .gen_with_stack_by_args(&[db_name.into(), table_name.into()]),
            ));
        }
        self.building_view_stack.insert(key.clone());
        Ok(ViewBuildGuard { key })
    }

    /// Go `BuildDataSourceFromView(ctx, dbName, tableInfo, qbNameMap4View,
    /// viewHints)` (`:5509`).
    ///
    /// Ported: the recursion guard, view-hint query-block conversion, the view
    /// body's parse and build, the CTE save/restore around it, the body's
    /// visit info (verified against a `SQL SECURITY DEFINER` view's definer,
    /// otherwise the reader's), the EXPLAIN arms (`ErrViewNoExplain`), the
    /// column-count check, and the projection over the result.
    ///
    /// # Errors
    ///
    /// `ErrViewRecursive`, a parse error, or `ErrViewInvalid` when the body's
    /// column count no longer matches the view's.
    pub fn build_data_source_from_view(
        &mut self,
        view: &SourceView,
    ) -> Result<LogicalPlan, PlanError> {
        self.build_data_source_from_view_with_hints(
            view,
            None,
            tidb_hint::ViewHintContext::default(),
        )
    }

    pub(crate) fn build_data_source_from_view_with_hints(
        &mut self,
        view: &SourceView,
        alias: Option<&str>,
        inherited_hints: tidb_hint::ViewHintContext,
    ) -> Result<LogicalPlan, PlanError> {
        let view_depth = self.view_depth;
        self.view_depth += 1;
        let guard = self.check_recursive_view(&view.db_name, &view.view_name)?;
        let statement = match self.parse_view_body(view) {
            Ok(statement) => statement,
            Err(error) => {
                guard.release(self);
                return Err(error);
            }
        };
        // Go relaxes truncation only while folding this view's constant
        // predicates; the outer statement keeps its own semantics.
        let outer_ignore_truncate = std::mem::replace(
            &mut self.ignore_truncate_err_for_view_predicate_folding,
            true,
        );
        // Go keeps the view body's visit info apart (`originalVisitInfo`): a
        // DEFINER view's is checked against its definer and then dropped,
        // an INVOKER view's is appended for the invoker to hold.
        let original_visit_info = std::mem::take(&mut self.visit_info);
        // Under `canExpandAST` Go expands this body's freshly parsed AST too
        // and drops it with the parse; its query-block offsets restart at 1,
        // so its records must not reach the statement's (see
        // [`super::create_view`]).
        let outer_expanded = std::mem::take(&mut self.expanded_selects);
        let built = self.build_view_body(view, statement, inherited_hints);
        self.expanded_selects = outer_expanded;
        self.ignore_truncate_err_for_view_predicate_folding = outer_ignore_truncate;
        guard.release(self);
        let body_visit_info = std::mem::replace(&mut self.visit_info, original_visit_info);
        let mut plan = built?;
        let (db_lower, view_lower) = (
            tidb_mysql::to_lowercase(&view.db_name),
            tidb_mysql::to_lowercase(&view.view_name),
        );
        // Under EXPLAIN every view after the statement's first needs SELECT
        // of the session's own account.
        if view_depth != 0 && self.in_explain_stmt {
            if let Some(verifier) = self.source.privilege_verifier() {
                if !verifier.request_verification(
                    &db_lower,
                    &view_lower,
                    "",
                    tidb_mysql::SelectPriv,
                ) {
                    return Err(PlanError::from(
                        tidb_plannererrors::ERR_VIEW_NO_EXPLAIN
                            .gen_with_stack_by_args(&[]),
                    ));
                }
            }
        }
        if view.security_definer {
            if let Some(verifier) = self.source.privilege_verifier() {
                for visit in &body_visit_info {
                    if !verifier.verify_with_user(
                        &view.definer_user,
                        &view.definer_host,
                        &visit.database,
                        &visit.table,
                        &visit.column,
                        visit.privilege,
                    ) {
                        return Err(PlanError::from(
                            tidb_plannererrors::ERR_VIEW_INVALID
                                .gen_with_stack_by_args(&[
                                    (&view.db_name).into(),
                                    (&view.view_name).into(),
                                ]),
                        ));
                    }
                }
            }
        } else {
            self.visit_info.extend(body_visit_info);
        }
        if self.in_explain_stmt {
            self.visit_info.push(super::visit_info::VisitInfo {
                privilege: tidb_mysql::ShowViewPriv,
                database: db_lower.into(),
                table: view_lower.into(),
                column: tidb_ast::Name::default(),
                error: super::visit_info::VisitAuthError::ViewNoExplain,
                dynamic_privs: Vec::new(),
                dynamic_with_grant: false,
                alter_writable: false,
            });
        }
        if let Some(alias) = alias.filter(|alias| !alias.is_empty()) {
            let mut names = plan.output_names().to_vec();
            for name in &mut names {
                if !name.hidden {
                    name.names.table = IdentifierMetadata::new(alias);
                }
            }
            plan.base_mut().base.set_output_names(names);
        }
        Ok(plan)
    }

    /// The body's parse and what Go checks before it swaps in the body's
    /// own visit info.
    fn parse_view_body(&mut self, view: &SourceView) -> Result<tidb_ast::Stmt, PlanError> {
        // Go parses the body with the session's charset and parser switches
        // (`GetCharsetInfo`, `BuildParserConfig`) on a fresh parser.
        let (charset, collation) = self.ctx.connection_charset_info();
        let statement = tidb_parser::parse_with_config_and_connection(
            &view.select_sql,
            self.parser_config,
            charset,
            collation,
        )
        .map_err(|error| PlanError::internal(error.compatibility_message(&view.select_sql)))?;
        // Go: view definitions are expanded after preprocessing. Check them
        // as inner queries, preserving legacy modifiers as noops and
        // rejecting or falling back on non-repeatable expressions.
        if self.building_found_rows {
            if let tidb_ast::Stmt::Query(query) = &statement {
                self.check_view_for_found_rows(query)?;
            }
        }
        if !self.flags.disable_subquery_preprocessing && !view.security_definer {
            // "Verify the enclosing statement's privileges before swapping in
            // the view-body visit slice, so a nested pre-evaluation in an
            // INVOKER view body cannot run before outer FROM/DML target or
            // the view's own SELECT privileges are checked. DEFINER view
            // bodies ... must not run this caller-side pre-check."
            self.check_sub_query_privilege()?;
        }
        Ok(statement)
    }

    fn build_view_body(
        &mut self,
        view: &SourceView,
        mut statement: tidb_ast::Stmt,
        inherited_hints: tidb_hint::ViewHintContext,
    ) -> Result<LogicalPlan, PlanError> {
        let (view_hint_handler, view_hint_state) =
            tidb_hint::QBHintHandler::for_view_body(&mut statement, inherited_hints);
        let tidb_ast::Stmt::Query(query) = statement else {
            return Err(PlanError::internal(format!(
                "View '{}.{}' body is not a query",
                view.db_name, view.view_name
            )));
        };

        // `:5545` "For the case that views appear in CTE queries, we need to
        // save the CTEs after the views are established."
        let saved_ctes = std::mem::take(&mut self.outer_ctes);
        let saved_building_cte = std::mem::replace(&mut self.building_cte, false);
        let outer_hint_handler = self.qb_hint_handler.replace(view_hint_handler);
        let outer_hint_state = self.qb_hint_state.replace(view_hint_state);
        // Go reads each block's `QueryBlockOffset`, which the view body's own
        // `QBHintHandler` walk numbered from 1, so the body's blocks restart
        // the numbering its hints were resolved against.
        let outer_next_qb_offset = std::mem::replace(&mut self.next_qb_offset, 0);
        // Go gives the body a fresh `PlannerSelectBlockAsName`.
        let outer_block_as_names = std::mem::take(&mut self.select_block_as_names);
        // "A DEFINER view's body is verified against the definer's privileges
        // only after it is built. Pre-evaluating non-correlated subqueries
        // during the build would run them before that verification ... Defer
        // them to execution time for DEFINER views. INVOKER views keep
        // evaluating with the caller's privileges, checking each subquery
        // before it runs."
        let outer_disable_preprocessing = self.flags.disable_subquery_preprocessing;
        self.flags.disable_subquery_preprocessing |= view.security_definer;
        let built = match query.as_ref() {
            QueryStmt::Select(select) => self.build_select(select).map(|(plan, _)| plan),
            QueryStmt::SetOpr(set_operation) => self.build_set_opr(set_operation),
        };
        self.flags.disable_subquery_preprocessing = outer_disable_preprocessing;
        self.next_qb_offset = outer_next_qb_offset;
        self.select_block_as_names = outer_block_as_names;
        self.flush_hint_build_warnings();
        self.qb_hint_handler = outer_hint_handler;
        self.qb_hint_state = outer_hint_state;
        self.outer_ctes = saved_ctes;
        self.building_cte = saved_building_cte;
        let plan = built.map_err(|error| {
            use tidb_planner_core_base::PlanErrorKind;
            use tidb_plannererrors as pe;
            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/planner/core/BuildDataSourceFailed");
            // Go BuildDataSourceFromView preserves these planner errors;
            // ordinary missing dependencies instead invalidate the view.
            // A message-only refusal of this tier is `ErrInternal`'s kind,
            // and an ask for a memory table's rows is no error: the session
            // retrieves them and plans again.
            if matches!(error.kind(), PlanErrorKind::Internal | PlanErrorKind::MemTableRetrievalNeeded)
                || [
                    &pe::ERR_VIEW_RECURSIVE,
                    &pe::ERR_NO_SUCH_TABLE,
                    &pe::ERR_INTERNAL,
                    &pe::ERR_FIELD_NOT_IN_GROUP_BY,
                    &pe::ERR_MIX_OF_GROUP_FUNC_AND_FIELDS,
                    &pe::ERR_VIEW_NO_EXPLAIN,
                    // "A subquery denied by the pre-evaluation privilege
                    // check reports the same access-denied error the
                    // statement-level check would raise."
                    &pe::ERR_TABLEACCESS_DENIED,
                    &pe::ERR_SPECIFIC_ACCESS_DENIED,
                    &pe::ERR_PRIVILEGE_CHECK_FAIL,
                    &pe::ERR_DBACCESS_DENIED,
                    &pe::ERR_NOT_SUPPORTED_YET,
                ]
                .into_iter()
                .any(|proto| error.equal(proto))
            {
                error
            } else {
                view_invalid(&view.db_name, &view.view_name)
            }
        })?;

        let (schema, names) = snapshot_schema_and_names(&plan);
        if view.columns.len() != schema.columns.len() {
            return Err(view_invalid(&view.db_name, &view.view_name));
        }
        self.build_proj_upon_view(view, plan, &schema, &names)
    }

    /// Go `buildProjUponView(_, dbName, tableInfo, selectLogicalPlan)`
    /// (`:5646`): the projection that renames the body's output to the VIEW's
    /// own column names.
    ///
    /// Go reads `selectLogicalPlan.Schema()` after `SetChildren`; per
    /// [`super`]'s section 3 the snapshot arrives as a parameter.
    ///
    /// # Errors
    ///
    /// `ErrViewInvalid` when a stored `View.Cols` name is not in the body's
    /// output.
    pub fn build_proj_upon_view(
        &mut self,
        view: &SourceView,
        plan: LogicalPlan,
        schema: &Schema,
        names: &[FieldName],
    ) -> Result<LogicalPlan, PlanError> {
        // "In the old version of VIEW implementation, TableInfo.View.Cols is
        // used to store the origin columns' names of the underlying SelectStmt
        // used when creating the view."
        let (columns, underlying_names): (Vec<Column>, Vec<FieldName>) =
            if view.view_cols.is_empty() {
                (schema.columns.clone(), names.to_vec())
            } else {
                let mut columns = Vec::with_capacity(view.columns.len());
                let mut underlying = Vec::with_capacity(view.columns.len());
                for info in &view.columns {
                    // Go `expression.FindFieldNameIdxByColName(names, info.Name.L)`.
                    let index = names
                        .iter()
                        .position(|name| lower_name_matches(&name.names.column.lower, info.read().name.original()))
                        .ok_or_else(|| view_invalid(&view.db_name, &view.view_name))?;
                    let (Some(column), Some(name)) = (schema.columns.get(index), names.get(index))
                    else {
                        return Err(view_invalid(&view.db_name, &view.view_name));
                    };
                    columns.push(column.clone());
                    underlying.push(name.clone());
                }
                (columns, underlying)
            };

        let mut proj_schema = Vec::with_capacity(view.columns.len());
        let mut proj_exprs = Vec::with_capacity(view.columns.len());
        let mut proj_names = Vec::with_capacity(view.columns.len());
        for (i, name) in underlying_names.iter().enumerate() {
            let Some(column_info) = view.columns.get(i) else {
                break;
            };
            let orig_column = view
                .view_cols
                .get(i)
                .map_or(name.names.column.original.as_str(), |column| column.as_str());
            proj_names.push(FieldName {
                names: FieldNameMetadata {
                    database: IdentifierMetadata::new(&view.db_name),
                    // "TblName is the of view instead of the name of the
                    // underlying table."
                    table: IdentifierMetadata::new(&view.view_name),
                    original_table: name.names.original_table.clone(),
                    column: IdentifierMetadata::new(column_info.read().name.original()),
                    original_column: IdentifierMetadata::new(orig_column),
                },
                ..FieldName::default()
            });
            let Some(column) = columns.get(i) else { break };
            // Go re-uses the UniqueID and takes the STATIC type, so the
            // projection's column is the body column's identity with a frozen
            // type.
            let mut projected = column.clone();
            projected.index = i as i64;
            proj_schema.push(Column::new(
                column.unique_id,
                column.ret_type.as_deref().map_or_else(|| FieldType::new(FieldTypeCode::Unspecified), tidb_datatype::FieldType::clone),
            ));
            proj_exprs.push(Expression::Column(column.clone()));
        }

        let mut projection = LogicalProjection::new(self.base(LogicalProjection::TYPE), proj_exprs);
        projection.base.set_children(vec![plan]);
        projection
            .base
            .base
            .set_schema(Some(Schema::new(proj_schema)));
        projection.base.base.set_output_names(proj_names);
        Ok(LogicalPlan::Projection(Box::new(projection)))
    }

    /// Go setExtraPhysTblIDColsOnDataSource/addExtraPhysTblIDColumn4DS.
    /// The synthetic value belongs to the record reader, not to SQL data.
    pub(super) fn set_extra_phys_tbl_id_cols(
        &mut self,
        plan: &mut LogicalPlan,
        locked: &dyn Fn(&tidb_planner_core_operator_logicalop::DataSource) -> bool,
        columns: &mut BTreeMap<i64, Column>,
    ) {
        if let LogicalPlan::DataSource(source) = plan {
            if source.partition_definition_ids().is_empty() {
                return;
            }
            if let Some(column) = source
                .table_columns
                .iter()
                .rev()
                .find(|column| column.id == tidb_model::column::EXTRA_PHYS_TBL_ID)
            {
                if locked(source) {
                    columns.insert(source.table_id(), column.clone());
                }
                return;
            }
            let mut column = Column::new(
                self.column_ids.alloc(),
                FieldType::new(FieldTypeCode::LongLong),
            );
            column.id = tidb_model::column::EXTRA_PHYS_TBL_ID;
            column.orig_name = tidb_ast::format_name!(
                "{}.{}.{}",
                source.db_name, source.table_name(), EXTRA_PHYS_TBL_ID_NAME
            );
            let name = table_field_name(
                &source.db_name,
                &source.table_name(),
                source
                    .table_as_name
                    .as_deref()
                    .unwrap_or(&source.table_name()),
                EXTRA_PHYS_TBL_ID_NAME,
                false,
                false,
            );
            source
                .columns
                .push(tidb_model::GoShared::new(
                    tidb_model::ColumnInfo::new_extra_phys_tbl_id_col_info(),
                ));
            let mut schema = source.base.base.schema().cloned().unwrap_or_default();
            schema.append([column.clone()]);
            source.base.base.set_schema(Some(schema));
            let mut names = source.base.base.output_names().to_vec();
            names.push(name);
            source.base.base.set_output_names(names);
            std::sync::Arc::make_mut(&mut source.table_columns).push(column.clone());
            if locked(source) {
                columns.insert(source.table_id(), column);
            }
        } else {
            for child in plan.base_mut().children_mut() {
                self.set_extra_phys_tbl_id_cols(child, locked, columns);
            }
        }
    }

    /// Go `buildSelectLock(src, lock)` (`planbuilder.go:1610`).
    ///
    /// Go's `TblID2Handle` is `map[int64][]util.HandleCols`; 6a's
    /// [`HandleCols`] carries handle IDENTITIES rather than whole
    /// [`Column`]s, and [`LogicalLock`] wants the columns, so each identity is
    /// resolved back against the child's schema by unique id. Losing an
    /// identity is a planning error, never permission to omit a row lock.
    ///
    /// # Errors
    ///
    /// An empty `handleHelper` stack, where Go panics.
    pub fn build_select_lock(
        &mut self,
        mut src: LogicalPlan,
        lock_info: tidb_planner_core_operator_logicalop::lock::SelectLockInfo,
    ) -> Result<LogicalPlan, PlanError> {
        let tail = self
            .handle_helper
            .tail_map()
            .ok_or_else(|| PlanError::internal("handleHelper is empty at buildSelectLock"))?;
        // Go `TblID2Handle: b.handleHelper.tailMap()`; a table without a
        // handle (a cluster table, whose `ds.HandleCols` is nil) has none to
        // lock.
        let tbl_id2_handle: BTreeMap<i64, Vec<HandleCols>> = tail
            .iter()
            .filter(|(_, handles)| !handles.is_empty())
            .map(|(table_id, handles)| (*table_id, handles.clone()))
            .collect();
        let mut physical_columns = BTreeMap::new();
        // Go keeps the last `DataSource` of a table, which may be a subquery's:
        // its column is not in the locked rows, and Go then locks a key of the
        // logical table, which no row has. Only a locked handle's own
        // `DataSource` gives the column here.
        let locked_handles: std::collections::BTreeSet<i64> =
            tbl_id2_handle
                .values()
                .flatten()
                .flat_map(|handle| (0..handle.num_cols()).map(|idx| handle.get_col(idx).unique_id))
                .collect();
        let locked = |source: &tidb_planner_core_operator_logicalop::DataSource| {
            source.handle_cols.iter().any(|column| locked_handles.contains(&column.unique_id))
        };
        self.set_extra_phys_tbl_id_cols(&mut src, &locked, &mut physical_columns);
        let mut lock = LogicalLock::new(self.base(LogicalLock::TYPE), lock_info);
        lock.tbl_id2_phys_tbl_id_col = physical_columns;
        lock.tbl_id2_handle = tbl_id2_handle;
        lock.base.set_children(vec![src]);
        Ok(LogicalPlan::Lock(Box::new(lock)))
    }
}

/// Go's three extra columns, which `NATURAL`/`USING` matching skips.
fn is_extra_column_name(lower: &str) -> bool {
    lower == EXTRA_HANDLE_NAME || lower == EXTRA_COMMIT_TS_NAME || lower == EXTRA_PHYS_TBL_ID_NAME
}

/// Go `plannererrors.ErrAmbiguous.GenWithStackByArgs(name, "from clause")`.
fn ambiguous(column: &str) -> PlanError {
    PlanError::from(
        tidb_plannererrors::ERR_AMBIGUOUS
            .gen_with_stack_by_args(&[column.into(), "from clause".into()]),
    )
}

/// Go `plannererrors.ErrViewInvalid.GenWithStackByArgs(dbName.O, name.O)`.
fn view_invalid(db_name: &str, view_name: &str) -> PlanError {
    PlanError::from(
        tidb_plannererrors::ERR_VIEW_INVALID
            .gen_with_stack_by_args(&[db_name.into(), view_name.into()]),
    )
}

/// A `MarkerKind`-keyed empty map, for a clause with no marker producer.
///
/// `ON` clauses can hold no aggregate, window function or select-list
/// reference, so [`Self::build_join`]'s rewrite binds no marker at all — this
/// names that rather than leaving a bare `BTreeMap::new()` in the body.
#[must_use]
pub fn no_markers() -> BTreeMap<MarkerKind, Vec<Column>> {
    BTreeMap::new()
}
