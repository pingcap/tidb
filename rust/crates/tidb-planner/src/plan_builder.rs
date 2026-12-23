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

//! AST to [`LogicalPlan`]: the SELECT build spine.
//!
//! Go sources:
//! * `pkg/planner/core/planbuilder.go` — `PlanBuilder` (line 219),
//!   `handleColHelper` (375), `GetOptFlag` (455), `getSelectOffset` (465).
//! * `pkg/planner/core/logical_plan_builder.go` — `buildResultSetNode` (434),
//!   `buildSelection` (1343), `buildProjectionField` (1535),
//!   `buildProjection` (1767), `buildSort` (2399), `buildLimit` (2569),
//!   `unfoldWildStar` (4115), `buildSelect` (4254), `buildTableDual` (4658),
//!   `buildDataSource` (4927).
//!
//! This is the piece the rest of `pkg/planner/core` was ported AGAINST: the
//! logical tree (batch 7a), the plan-aware expression rewriter (batch 5) and
//! the access paths all had a shape but no producer. It is a SEED of the two
//! Go files above — the SELECT spine lands, and the boundaries below name
//! every clause that does not.
//!
//! # 1. The catalogue seam
//!
//! [`catalog::TableSource`] is the ONLY way a table reaches this crate.
//! `tidb-planner` has no `tidb-model`/`tidb-meta` dependency and must not gain
//! one; see [`catalog`]'s header for the method set and why each method is
//! there.
//!
//! # 2. The marker scheme
//!
//! Go's eight `map[*ast.XxxExpr]int` side tables cannot be transcreated —
//! their keys are AST node ADDRESSES, and Rust AST values are cloned and
//! moved. [`marker`] ratifies the replacement: the producing pass substitutes
//! a reserved `#kind#index` column INTO the clause, and the reading pass
//! decodes it. Every later batch uses that and no other mechanism; the spec,
//! the collision bound and the instruction to 6c/6e are all in [`marker`]'s
//! header. It is harvested from `tidb-executor`'s
//! `driver/agg_build.rs:787` `substitute_aggregates`, which already shipped
//! on it.
//!
//! Consequently [`PlanBuilder`] carries NO `col_mapper`, `agg_mapper`,
//! `having_map`, `order_map`, `total_map`, `window_agg_map` or
//! `window_mapper` field: each is a [`marker::MarkerKind`]. Go's
//! `correlatedAggMapper` maps to a `*expression.CorrelatedColumn` rather than
//! an index, so its VALUES live in
//! [`PlanBuilder::correlated_agg_columns`] and the key is the
//! [`marker::MarkerKind::CorrelatedAgg`] marker's index into that vector.
//!
//! # 3. THE READ-AFTER-MOVE RULE. Stated once, for every clause builder.
//!
//! Go writes
//!
//! ```text
//! selection.SetChildren(p)
//! selection.SetSchema(p.Schema())          // p is still live
//! ```
//!
//! and `dual.SetOutputNames(p.OutputNames()); dual.SetSchema(p.Schema())` in
//! `buildSelection`'s always-false arm. Here the child is MOVED into the
//! parent's child list, so `p` is gone by the second line.
//!
//! **Rule: snapshot [`LogicalPlan::schema`] and [`LogicalPlan::output_names`]
//! off the child BEFORE moving it.** Both are cheap clones — a `Schema` is a
//! `Vec<Column>` of small structs, and `FieldName` is five short strings — and
//! [`snapshot_schema_and_names`] is the one helper that does it. Every builder
//! in this module calls it as its first statement after it has a child.
//!
//! Do NOT reach for `Rc`, interior mutability or a second traversal to work
//! around this: the logical tree's whole rule surface is
//! `fn(self, ...) -> LogicalPlan` precisely so children can be owned, and a
//! shared handle on a child edge would undo that (see [`tidb_planner_core_operator_logicalop`]'s
//! header).
//!
//! # 4. `opt_flag`, and where it lives
//!
//! Go accumulates `PlanBuilder.optFlag` as the clauses are built and hands it
//! to `logicalOptimize` beside the plan. [`PlanBuilder::opt_flag`] is that
//! `u64`, over [`tidb_planner_core_rule::flags`]' already-ported bit values, and
//! [`PlanBuilder::build_select`] returns `(LogicalPlan, u64)`.
//!
//! It is deliberately NOT a field on [`BasePlan`](tidb_planner_core_base::BasePlan):
//! that struct's layout is load-bearing (`PLAN_SIZE`, the memo's hashing, the
//! plan-cache clone), the flag is a property of the BUILD and not of any node,
//! and Go itself keeps it on the builder.
//!
//! # 5. One error type
//!
//! [`PlanError`] is the crate's plan-side error and what
//! [`crate::rule`] already returns; [`RewriteError`] is the
//! expression rewriter's. Rather than a third type, `PlanError: From<RewriteError>`
//! (and `From<EvalError>`) lets every builder body use `?` over both. Rewrite
//! failures remain message-only, while evaluation failures retain their typed
//! variant when the executor must preserve a MySQL error identity.
//!
//! # Boundaries, by exact Go symbol
//!
//! Each is a symbol whose dependency is genuinely absent, not a body skipped.
//!
//! * `PlanBuilder.Build` and every non-SELECT statement builder
//!   (`planbuilder.go`: `buildInsert`, `buildDDL`, `buildShow`,
//!   `buildExplain`, `buildSimple`, ...). Out of scope for this batch by
//!   construction; the SELECT path is what the logical tree needs.
//! * The UPDATE/DELETE column machinery
//!   (`logical_plan_builder.go:5808-6494`, `6705`) and
//!   `ExtractTableList`/`tableListExtractor` (`:7450-7666`). Explicitly out of
//!   scope; both are DML/privilege surfaces with no logical-tree consumer.
//! * `buildWindowFunctions` (`:7064`) and the whole window stage landed in 6e
//!   ([`window`]), whose own section 3 names what INSIDE that stage is still
//!   refused — chiefly the `windowAggMap` half of `resolveWindowFunction`
//!   (`:3048`).
//!   `buildSetOpr` (`:2108`) and `buildCte`/`buildWith` (`:7714`, `:7994`)
//!   landed in 6d ([`set_opr`], [`cte`]).
//!   `buildJoin` (`:723`) landed in 6b ([`from`]); `buildAggregation` (`:255`),
//!   `resolveHavingAndOrderBy` (`:2905`), `buildDistinct` (`:1966`) and
//!   `buildExpand` (`:144`) landed in 6c ([`aggregation`], [`expand`],
//!   [`only_full_group_by`]).
//! * `expression.EvalBool` on a folded predicate
//!   (`buildSelection`'s always-false arm). The rewriter hands back a folded
//!   [`Constant`](tidb_expr::constant::Constant), whose truth
//!   [`constant_is_always_false`] reads under the statement context. A
//!   constant that is NOT materialised (a parameter marker, a
//!   non-deterministic builtin) is kept as a condition, which is Go's
//!   `useCache` arm.
//! * The unconsumed `hint.PlanHints` families.
//!   Query-block hint handling, view-hint inheritance, table-syntax index
//!   hints, and the consumed query-block hint families have ordinary planner
//!   owners; the remaining catalogue fields stay explicit dependencies rather
//!   than empty stubs.
//! * `tableHasDirtyContent` and `addExtraPhysTblIDColumn4DS`. The transaction
//!   membuffer needs a handle this crate does not hold.
//!
//! # Narrowings, by name
//!
//! * `visitInfo` (`planbuilder.go:220`) — DROPPED, not narrowed. It is the
//!   privilege-check record. There is no privilege model anywhere in the
//!   workspace, so carrying an always-empty vector would be a stub that later
//!   readers would mistake for coverage.
//! * `rewriterPool` / `rewriterCounter` (`:229`) — DROPPED. A free-list of
//!   `*expressionRewriter` to dodge Go's allocator. Rust constructs a rewriter
//!   by value; pooling would be a pessimisation with no semantic content.
//! * `isCreateView` / `capFlag`'s `canExpandAST` (`:267`) — DROPPED. It
//!   gates a statement kind this batch does not build. `inUpdateStmt` /
//!   `inDeleteStmt` (`:234`) are `in_update_or_delete_stmt` and
//!   `in_delete_stmt`.
//! * `partitionedTable []table.PartitionedTable`, `hintProcessor`,
//!   `renamingViewName`, `nonViableFTSMatch`, `predicateMatchSeen`,
//!   — no reader on the SELECT spine; each belongs to a boundary above.
//! * `allowBuildCastArray` has one SELECT-side reader while resolving virtual
//!   generated expressions. ARRAY cast construction remains an expression
//!   dependency; ordinary generated expressions use the same rewrite path as
//!   Go, while an ARRAY target is still rejected by `tidb-expr`.
//! * `outerCTEs []*cteInfo` becomes [`OuterCte`], which 6d completed: the
//!   seed and recursive plans, the storage ID, the shared `CTEClass` and every
//!   recursion flag are all there now. The two fields that stay narrowed
//!   (`ConsumerCount` and `limitLP`) are named in [`cte`]'s own narrowings.

pub mod aggregation;
pub mod analyze;
#[cfg(test)]
mod aggregation_tests;
pub mod catalog;
pub mod create_view;
pub mod calc_found_rows;
pub mod cte;
pub mod delete_pruning;
pub mod dml_source;
mod dml_targets;
pub mod update_targets;
mod update_build;
mod dml_visits;
pub mod insert;
pub mod insert_on_duplicate;
pub mod insert_values;
pub mod single_update;
pub mod ordered_list;
pub mod generated_assignments;
pub mod expand;
pub mod field_name;
pub mod from;
pub mod admin_check;
pub mod handle_col_helper;
pub mod marker;
pub mod only_full_group_by;
mod projection_group_check;
pub mod set_opr;
#[cfg(test)]
mod set_opr_tests;
#[cfg(test)]
mod tests;
pub mod set;
mod show;
pub mod stmt_build;
mod import_into;
#[cfg(test)]
mod show_tests;
mod summary_time_range;
pub mod visit_info;
pub mod window;
#[cfg(test)]
mod window_tests;

use std::collections::{BTreeMap, BTreeSet};

use tidb_ast::{Expr, JoinNode, Limit, SelectField, SelectStmt, TableRef};
use tidb_datatype::{
    Datum, FieldName, FieldNameMetadata, FieldType, FieldTypeCode, FieldTypeFlags,
    IdentifierMetadata, SessionTimeZone,
};
use tidb_expression_aggregation::ByItems;
use tidb_expr::column::Column;
use tidb_expr::constant::Constant;

use tidb_expr::expr_util::normal_form::into_cnf_items;
use tidb_expr::expression::Expression;
use crate::expression_rewriter::leave::rewrite_expr_resolved;
use tidb_expr::column_resolver::ColumnResolver;
use tidb_expr::schema::Schema;
use tidb_exprctx::Columns;
use tidb_exprctx::EvalError;

use tidb_planner_core_base::ColumnIdAllocator;
use crate::expression_rewriter::{
    ClauseCode, CompareOp, ExprRewriterPlanCtx, ExpressionRewriter,
    RewriteError, RewriterEnv, RewriterHints, RewriterSessionFlags, ScalarSubqueryOutcome,
    SubQueryCtx,
};
use tidb_planner_core_operator_logicalop::data_source::{
    DataSource, DataSourceIndexHint, DataSourceIndexMergeHint, EXTRA_HANDLE_ID,
    PREFER_TIFLASH, PREFER_TIKV,
};
use tidb_planner_core_operator_logicalop::limit::LogicalLimit;
use tidb_planner_core_operator_logicalop::projection::LogicalProjection;
use tidb_planner_core_rule::flags;
use tidb_planner_core_operator_logicalop::selection::LogicalSelection;
use tidb_planner_core_operator_logicalop::sort::LogicalSort;
use tidb_planner_core_operator_logicalop::table_dual::LogicalTableDual;
use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalPlan};
use tidb_planner_core_base::{PlanError, PlanIdAllocator};

use tidb_infoschema::table_source::TableSource;
use handle_col_helper::{HandleColHelper, HandleColMap, HandleCols};
use marker::{MarkerKind, PlanMarker};
use only_full_group_by::inner_from_parentheses_and_unary_plus;

/// Go `model.ExtraPhysTblID` (`meta/model/table.go:43`).
pub const EXTRA_PHYS_TBL_ID: i64 = -3;
/// Go `model.ExtraCommitTSID` (`meta/model/table.go:52`).
pub const EXTRA_COMMIT_TS_ID: i64 = -5;
/// Go `model.ExtraHandleName` (`meta/model/table.go:92`).
pub const EXTRA_HANDLE_NAME: &str = "_tidb_rowid";
/// Go `model.ExtraCommitTSName` (`meta/model/table.go:98`).
pub const EXTRA_COMMIT_TS_NAME: &str = "_tidb_commit_ts";

impl From<RewriteError> for PlanError {
    #[cold]
    fn from(error: RewriteError) -> Self {
        match error {
            // The rewriter's own typed errors keep the MySQL identity Go
            // gives them; only the builder-level messages stay flat.
            RewriteError::Eval(error) => error.into(),
            RewriteError::Mysql(error) => Self::from(error),
            other => Self::internal(other.to_string()),
        }
    }
}

/// The expression rewriter's own error, which reaches a builder through
/// [`rewrite_expr_resolved`].
///
/// Go `cteInfo` (`planbuilder.go:190`), the per-CTE bookkeeping
/// [`PlanBuilder::outer_ctes`] is a stack of.
///
/// Batch 6d replaced 6a's three-field placeholder with the whole struct; see
/// [`cte`]'s header for the two fields that stayed narrowed
/// (`ConsumerCount` and `limitLP`) and why, and for why every function that
/// touches one of these takes an INDEX rather than a handle.
///
/// NOT [`Clone`]: it owns built [`LogicalPlan`] trees, and this crate does not
/// deep-clone a plan (see [`tidb_planner_core_operator_logicalop`]'s header).
#[derive(Debug)]
pub struct OuterCte {
    /// Go `cteInfo.def.Name.L`.
    pub name: String,
    /// Go `cteInfo.def.Name.O`, which is what an error message prints.
    pub name_original: String,
    /// Go `cteInfo.def.ColNameList`.
    pub col_name_list: Vec<String>,
    /// Go `cteInfo.def.Query.Query`, kept because an INLINED CTE is rebuilt
    /// from its AST at the reference site. Every build of the CTE reads this
    /// one tree, as Go's read `cte.def`: what a build records by AST node
    /// (Go `SubstituteSources.Defer`'s key) is shared between them.
    pub definition: Option<std::sync::Arc<tidb_ast::QueryStmt>>,
    /// The query-block counter before the body's first build. Go rebuilds
    /// an inlined CTE from the same AST nodes, whose `QueryBlockOffset` the
    /// statement's walk fixed, so a rebuild replays these offsets.
    pub qb_offset_start: i32,
    /// Go `cteInfo.nonRecursive`: the declaring `WITH` had no `RECURSIVE`.
    pub non_recursive: bool,
    /// Go `cteInfo.isBuilding`.
    pub is_building: bool,
    /// Go `cteInfo.useRecursive`: the term just built REFERENCED this CTE.
    pub use_recursive: bool,
    /// Go `cteInfo.recursiveRef`: a reference has already been taken in the
    /// recursive part, so a second one is `ErrInvalidRequiresSingleReference`.
    pub recursive_ref: bool,
    /// Go `cteInfo.enterSubquery`.
    pub enter_subquery: bool,
    /// Go `cteInfo.isDistinct`: the seed/recursive union is `UNION` and not
    /// `UNION ALL`.
    pub is_distinct: bool,
    /// Go `cteInfo.seedLP`.
    pub seed_lp: Option<Box<LogicalPlan>>,
    /// Go `cteInfo.recurLP`, `None` for a non-recursive CTE.
    pub recur_lp: Option<Box<LogicalPlan>>,
    /// Go `cteInfo.limitLP`, narrowed to the `(LimitBeg, LimitEnd)` pair that
    /// is all `tryBuildCTE` reads off it; see [`cte`]'s narrowings.
    pub limit_bounds: Option<(u64, u64)>,
    /// Go `cteInfo.storageID`.
    pub storage_id: i32,
    /// Go `cteInfo.optFlag`: the flags the CTE's OWN build accumulated.
    pub opt_flag: u64,
    /// Go `cteInfo.seedStat`, aliased by every `LogicalCTE`/`LogicalCTETable`
    /// for this CTE; see [`tidb_planner_core_operator_logicalop::cte`]'s header.
    pub seed_stat: std::sync::Arc<tidb_goruntime::sync::RwLock<tidb_planner_property::stats_info::StatsInfo>>,
    /// Go `cteInfo.cteClass`, created at the FIRST reference and shared.
    pub cte_class: Option<
        std::sync::Arc<tidb_goruntime::sync::RwLock<tidb_planner_core_operator_logicalop::cte::CteClass>>,
    >,
    /// Go `cteInfo.isInline`.
    pub is_inline: bool,
    /// Go `cteInfo.forceInlineByHintOrVar`.
    pub force_inline_by_hint_or_var: bool,
    /// Go `cteInfo.consumerCount`, filled by the port of preprocess
    /// `UpdateCTEConsumerCount` before this CTE is built.
    pub consumer_count: i32,
    /// Go `cteInfo.containRecursiveForbiddenOperator`.
    pub contain_recursive_forbidden_operator: bool,
}

impl Default for OuterCte {
    /// Go's `&cteInfo{...}` zero value, except for `seedStat`, which
    /// `buildWith` always constructs (`&property.StatsInfo{}`) because every
    /// `LogicalCTE`/`LogicalCTETable` for this CTE aliases it.
    fn default() -> Self {
        Self {
            name: String::new(),
            name_original: String::new(),
            col_name_list: Vec::new(),
            definition: None,
            qb_offset_start: 0,
            non_recursive: false,
            is_building: false,
            use_recursive: false,
            recursive_ref: false,
            enter_subquery: false,
            is_distinct: false,
            seed_lp: None,
            recur_lp: None,
            limit_bounds: None,
            storage_id: 0,
            opt_flag: 0,
            seed_stat: std::sync::Arc::new(tidb_goruntime::sync::RwLock::new(
                tidb_planner_property::stats_info::StatsInfo::new(0.0, []),
            )),
            cte_class: None,
            is_inline: false,
            force_inline_by_hint_or_var: false,
            consumer_count: 0,
            contain_recursive_forbidden_operator: false,
        }
    }
}

/// One select-list entry after wildcard expansion.
///
/// Go keeps `[]*ast.SelectField` and reads `field.Text()` / `field.AsName` /
/// `field.Auxiliary` off it. `tidb_ast::SelectFieldList` stores the source
/// text BESIDE the field slice, so the two travel together here instead.
#[derive(Clone, Debug)]
pub struct ProjectionField {
    /// The projected expression, with any [`marker`] already substituted in.
    pub expr: Expr,
    /// Whether Go's `getInnerFromParenthesesAndUnaryPlus(field.Expr)` is a
    /// `*ast.ColumnNameExpr`, recorded BEFORE
    /// `extract_agg_funcs_in_select_fields` overwrites `expr` with a `#agg#N`
    /// marker. `buildProjectionField` takes the origin-name branch only for a
    /// column reference; a rewritten aggregate is an `Expr::Column` too, but
    /// Go names it from the field text.
    pub column_reference: bool,
    /// Go `SelectField.AsName`.
    pub alias: Option<String>,
    /// Go `SelectField.Text()`: the exact source bytes. Absent for a
    /// wildcard-expanded or builder-appended field.
    pub text: Option<String>,
    /// Go `buildProjectionFieldNameFromExpressions` over the parsed field:
    /// the name an unaliased computed column takes (`select null` is
    /// `NULL`). Absent where [`Self::text`] is.
    pub default_name: Option<String>,
    /// Go `SelectField.Auxiliary`: a column ORDER BY or HAVING needs but the
    /// select list does not project. Trimmed by `buildSelect`'s `:4640`
    /// trailing projection.
    pub hidden: bool,
    /// A column a window SPEC (partition/order) references was already
    /// projected by the select list, so this hidden duplicate exists only to
    /// bind the spec's reference during resolution. Go resolves spec columns
    /// in place (the `havingWindowAndOrderbyExprResolver` column arm maps them
    /// without appending a field), so its window-stage projection never emits
    /// such a row; `build_projection_consider_window` skips them for the same
    /// result.
    pub window_spec_column: bool,
}

/// Go `PlanBuilder.currentBlockExpand` / `outerBlockExpand`, narrowed to the
/// grouping-set columns the ported bodies read off a `*LogicalExpand`.
#[derive(Clone, Debug, Default)]
pub struct BlockExpand {
    /// Per-column grouping marks, computed by the owning LogicalExpand.
    pub grouping_marks: Vec<BTreeSet<u64>>,
    /// Go's grouping-id interpretation, including NumericSet for wide ROLLUP.
    pub grouping_mode: Option<tidb_expr::GroupingMode>,
    /// The `Expand`'s `GID`, when one has been allocated.
    pub grouping_id_col: Option<Column>,
    /// The `Expand`'s `GPos`, present only when two grouping sets duplicate.
    pub grouping_pos_col: Option<Column>,
    /// Go `LogicalExpand.DistinctGroupByCol`: the grouping columns the block's
    /// `ROLLUP` projected.
    pub distinct_group_by_cols: Vec<Column>,
    /// Go `LogicalExpand.DistinctGbyColNames`, index-parallel to
    /// [`Self::distinct_group_by_cols`].
    pub distinct_group_by_names: Vec<FieldName>,
    /// Go `LogicalExpand.DistinctGbyExprs`: the ORIGINAL group-by expressions,
    /// which [`expand::PlanBuilder::replace_grouping_func`] matches against.
    pub distinct_group_by_exprs: Vec<Expression>,
}

/// One query-block-local Go `IndexMergeHint`, reduced to the fields used by
/// `PruneIndexesByWhereAndOrder`.
#[derive(Clone, Debug, Default)]
struct IndexMergeHint {
    /// Optional explicitly qualified database name.
    db_name: Option<String>,
    /// The table name or alias named by the hint.
    table_name: String,
    /// Optional index names; empty means general index-merge preference.
    index_names: Vec<String>,
    /// Go `HintedIndex.Partitions`.
    partitions: Vec<String>,
    /// Go `Restore2IndexHint(HintIndexMerge, hint)` warning text.
    restored: String,
    matched: bool,
}

#[derive(Clone, Debug)]
struct IndexHint {
    db_name: Option<String>,
    table_name: String,
    kind: tidb_ast::IndexHintKind,
    index_names: Vec<String>,
    partitions: Vec<String>,
    push_down_lookup: bool,
    force_keep_order: bool,
    force_no_keep_order: bool,
    restored: String,
    matched: bool,
}

#[derive(Clone, Debug)]
struct NoIndexLookupPushDownHint {
    db_name: Option<String>,
    table_name: String,
    matched: bool,
}

struct QueryBlockHintFrame {
    hints: RewriterHints,
    join_hints: std::sync::Arc<tidb_planner_util::misc::JoinHints>,
    plan_hints: Option<std::sync::Arc<tidb_goruntime::sync::RwLock<tidb_hint::PlanHints>>>,
    index_merge_hints: Vec<IndexMergeHint>,
    index_hints: Vec<IndexHint>,
    no_index_lookup_push_down_hints: Vec<NoIndexLookupPushDownHint>,
    in_straight_join: bool,
}

fn index_hints_from_plan(
    plan: &tidb_hint::PlanHints,
) -> (Vec<IndexHint>, Vec<NoIndexLookupPushDownHint>) {
    let hints = plan
        .index_hint_list
        .iter()
        .map(|hint| {
            let (kind, force_keep_order, force_no_keep_order, hint_name) = match hint.kind {
                tidb_hint::IndexHintType::Use => (
                    tidb_ast::IndexHintKind::Use,
                    false,
                    false,
                    if hint.push_down_lookup {
                        "INDEX_LOOKUP_PUSHDOWN"
                    } else {
                        "USE_INDEX"
                    },
                ),
                tidb_hint::IndexHintType::Ignore => (
                    tidb_ast::IndexHintKind::Ignore,
                    false,
                    false,
                    "IGNORE_INDEX",
                ),
                tidb_hint::IndexHintType::Force => {
                    (tidb_ast::IndexHintKind::Force, false, false, "FORCE_INDEX")
                }
                tidb_hint::IndexHintType::Order => {
                    (tidb_ast::IndexHintKind::Use, true, false, "ORDER_INDEX")
                }
                tidb_hint::IndexHintType::NoOrder => {
                    (tidb_ast::IndexHintKind::Use, false, true, "NO_ORDER_INDEX")
                }
            };
            IndexHint {
                db_name: Some(hint.database_name.clone()),
                table_name: hint.table_name.clone(),
                kind,
                index_names: hint.index_names.clone(),
                partitions: hint.partitions.clone(),
                push_down_lookup: hint.push_down_lookup,
                force_keep_order,
                force_no_keep_order,
                restored: tidb_hint::restore_index_hint(hint_name, hint),
                matched: false,
            }
        })
        .collect();
    let no_lookup = plan
        .no_index_lookup_pushdown
        .iter()
        .map(|hint| NoIndexLookupPushDownHint {
            db_name: Some(hint.database_name.clone()),
            table_name: hint.table_name.clone(),
            matched: false,
        })
        .collect();
    (hints, no_lookup)
}

fn index_merge_hints_from_plan(plan: &tidb_hint::PlanHints) -> Vec<IndexMergeHint> {
    plan.index_merge_hint_list
        .iter()
        .map(|hint| IndexMergeHint {
            db_name: Some(hint.database_name.clone()),
            table_name: hint.table_name.clone(),
            index_names: hint.index_names.clone(),
            partitions: hint.partitions.clone(),
            restored: tidb_hint::restore_index_hint("USE_INDEX_MERGE", hint),
            matched: false,
        })
        .collect()
}

/// Go `schemaTableKey` (`planbuilder.go`), the recursion guard's key.
pub type SchemaTableKey = (String, String);

/// Go `PlanBuilder` (`planbuilder.go:219`), on the SELECT path.
///
/// The dropped fields are listed in this module's narrowings, each with the
/// reason it is absent rather than empty.
/// Which separately evaluated subquery Go's `handleScalarSubquery` /
/// `handleExistSubquery` tail is lowering.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SubqueryKind {
    /// `(SELECT ...)`: the first row's columns are folded into constants
    /// carrying `ScalarQueryCol` ids.
    Scalar,
    /// `[NOT] EXISTS (SELECT ...)`: Go folds a plain 1/0 constant and only
    /// registers the child plan for EXPLAIN.
    Exists,
}

/// The evaluated first row of one uncorrelated subquery.
///
/// `column_ids` is Go's `subqueryCtx.outputColIDs`: one freshly allocated
/// plan-column id per output column, allocated BEFORE the child runs so the
/// registered EXPLAIN root can name the placeholders. `row` is
/// `EvalSubqueryFirstRow`'s datum row, and `has_row` distinguishes Go's nil
/// row (no child row, which the scalar path never sees because
/// `MaxOneRowExec` appends NULLs) from a zero-column row. Unevaluated, both
/// are empty.
///
/// Go's non-eval EXISTS allocates a single output id whatever the child's
/// width; every other case allocates one per output column.
#[derive(Clone, Debug)]
pub struct EvaluatedSubquery {
    /// `AllocPlanColumnID()` per output column, in schema order.
    pub column_ids: Vec<i64>,
    /// The first row's datums, in schema order.
    pub row: Vec<tidb_datatype::Datum>,
    /// Whether the child produced a row at all.
    pub has_row: bool,
    /// Go's registered `ScalarSubqueryEvalCtx`, which the non-eval
    /// `ScalarSubQueryExpr` placeholders evaluate through.
    pub eval_ctx: std::sync::Arc<dyn tidb_expr::expression::ScalarSubqueryEval>,
}

/// Go's `planner/core.EvalSubqueryFirstRow` function variable plus the
/// `DoOptimize` call around it: the executor installs the
/// optimizer-and-execute hook, the planner calls it from
/// `handleScalarSubquery` / `handleExistSubquery`. The `u64` is
/// `planCtx.builder.optFlag` at the moment of the call, which is the flag set
/// Go hands `DoOptimize`; the `bool` is whether to run the child (false is
/// Go's non-eval EXPLAIN branch, which only optimizes and registers it).
pub type SubqueryEvaluator<'a> =
    &'a dyn Fn(&LogicalPlan, SubqueryKind, u64, bool) -> Result<EvaluatedSubquery, PlanError>;

/// Go `evalFieldDefaultValue` (`expression_rewriter.go:3303`) over the
/// executor's catalog and statement context: the constant `DEFAULT(column)`
/// reads for the public column `column` of `database.table`. The planner
/// cannot evaluate a column default itself, as Go's cannot reach `table`.
pub type DefaultEvaluator<'a> = &'a dyn Fn(&str, &str, &str) -> Result<Expression, EvalError>;

/// Go `PlanBuilder`: builds a statement's logical plan.
pub struct PlanBuilder<'a, S: TableSource, C: Columns> {
    /// Go `b.is infoschema.InfoSchema`, through the seam.
    pub source: &'a S,
    /// Go `b.ctx.GetExprCtx()`: the expression build context.
    pub ctx: &'a C,
    /// Go `PlanID`.
    pub plan_ids: &'a PlanIdAllocator,
    /// Go `PlanColumnID`.
    pub column_ids: &'a ColumnIdAllocator,
    /// Go `ctx.GetSessionVars().Location()`, which every expression rewrite
    /// runs under.
    pub time_zone: SessionTimeZone,
    /// Go `resolveCtx`, shared by preprocessing and every recursive build.
    pub resolve_ctx: tidb_model::GoShared<tidb_resolve::Context>,

    /// Go `optFlag`; see this module's section 4.
    pub opt_flag: u64,
    /// The `optFlag` bits the expression rewriter's builders set while the
    /// builder is only borrowed (`buildSemiJoin`'s `FlagSemiJoinRewrite`).
    /// [`Self::get_opt_flag`] reads them; a CTE build drains them into its
    /// own flags first.
    pub rewriter_opt_flags: std::cell::Cell<u64>,
    /// Whether Go's static `FlagPartitionProcessor` is active for this build.
    partition_processor_enabled: bool,
    /// Go `buildDataSource`'s dynamic-mode check for a partitioned table
    /// (`logical_plan_builder.go:4997`): answers, for a table's id and name,
    /// whether the statement must fall back to static pruning because the
    /// table has no global statistics -- having already cleared the
    /// statement's `UseDynamicPruneMode` and warned.
    dynamic_prune_fallback: Option<&'a dyn Fn(i64, &str) -> bool>,
    /// Go `SessionVars.EnableAdvancedJoinHint` (`tidb_opt_advanced_join_hint`).
    pub advanced_join_hint: bool,
    /// Go `SessionVars.PlannerSelectBlockAsName`: each derived table's alias
    /// by its query block, which join-hint aliases read.
    pub(crate) select_block_as_names:
        std::sync::Arc<tidb_goruntime::sync::RwLock<std::collections::BTreeMap<i32, String>>>,
    /// Go `allowBuildCastArray`: set only around a virtual generated column's
    /// rebuild, where a multi-valued index's `CAST(... AS ... ARRAY)` lives.
    allow_build_cast_array: std::cell::Cell<bool>,
    /// Go `isSampling`: disables logical rewrites for TABLESAMPLE queries.
    pub is_sampling: bool,
    /// Go `curClause`.
    pub cur_clause: ClauseCode,
    /// Whether the rewrite under way resolves against a `LogicalUnionAll`
    /// (Go `toColumn` reads `planCtx.plan`; see `rewrite_scalar_with_plan`).
    rewriting_over_union_all: std::cell::Cell<bool>,
    /// Go `qbOffset`; [`Self::select_offset`] reads its tail.
    pub qb_offset: Vec<i32>,
    /// The next query-block offset assigned by the statement's preorder walk.
    pub(crate) next_qb_offset: i32,
    /// Go `QBHintHandler`, shared by every query block in one build.
    qb_hint_handler: Option<tidb_hint::QBHintHandler>,
    /// Go `QBHintBuildState`, scoped to one statement build.
    qb_hint_state: Option<tidb_hint::QBHintBuildState>,

    /// Go `outerSchemas`, outermost first.
    pub outer_schemas: Vec<std::sync::Arc<Schema>>,
    /// Go `outerNames`, index-parallel to [`Self::outer_schemas`].
    pub outer_names: Vec<std::sync::Arc<Vec<FieldName>>>,
    /// Go `lateralOuterCount`: how many trailing [`Self::outer_schemas`]
    /// entries `buildJoin` pushed for a `LATERAL` derived table, which a
    /// NON-lateral derived table must not see.
    pub lateral_outer_count: usize,
    /// Go `buildingLateralSubquery`: a `LATERAL` derived table's body is
    /// being built, where a recursive CTE part may use ORDER BY / LIMIT.
    pub building_lateral_subquery: bool,
    /// Go `outerCTEs`.
    pub outer_ctes: Vec<OuterCte>,
    /// Go `outerBlockExpand`.
    pub outer_block_expand: Vec<BlockExpand>,
    /// Go `currentBlockExpand`.
    pub current_block_expand: Option<BlockExpand>,

    /// Go `windowSpecs map[string]*ast.WindowSpec`, keyed by the LOWER-cased
    /// window name. The value keeps the name in its written case because
    /// `getWindowName` (`logical_plan_builder.go:6716`) reports errors under
    /// it; [`WindowDef`](tidb_ast::WindowDef) alone carries no name.
    pub window_specs: BTreeMap<String, window::NamedWindowSpec>,
    /// Go `b.ctx.GetSessionVars().EnablePipelinedWindowExec`
    /// (`handleDefaultFrame`, `:7276`). Go's variable defaults to ON.
    pub enable_pipelined_window_exec: bool,
    /// Go master `b.ctx.GetSessionVars().EnableFullOuterJoin`.
    pub enable_full_outer_join: bool,
    /// Go `b.ctx.GetSessionVars().GetEnableCascadesPlanner()`.
    pub enable_cascades_planner: bool,
    /// Go `inStraightJoin`.
    pub in_straight_join: bool,
    /// Go `handleHelper`.
    pub handle_helper: HandleColHelper,
    /// Go `EvalSubqueryFirstRow`, installed by the executor. `None` keeps the
    /// documented planner-only boundary (the `EvaluateSeparately` outcome is
    /// reported as an error instead of a wrong plan).
    pub subquery_evaluator: Option<SubqueryEvaluator<'a>>,
    /// A builder that only resolves the names a DML statement writes
    /// (`resolve_update_targets` and its siblings, a pass Go folds into its
    /// one `buildUpdate`/`buildDelete`): an uncorrelated subquery stands in as
    /// a typed NULL (EXISTS as 0) instead of running a second time.
    pub resolve_names_only: bool,
    /// Go `PlanContext`'s session-side reach for the statement builders:
    /// the privilege manager, the login user and the session manager.
    /// `None` builds as Go does without a privilege manager.
    pub session_ctx: Option<&'a dyn stmt_build::SessionPlanContext>,
    /// Go `SessionVars.RaiseWarningWhenMPPEnforced`'s sink. `None` raises
    /// nothing, as a builder without a session.
    pub mpp_warning_sink: Option<&'a dyn tidb_planner_core_operator_physicalop::enforce::MppWarningSink>,
    /// Go `StmtCtx.TiFlashEngineRemovedDueToStrictSQLMode`.
    pub tiflash_engine_removed_due_to_strict_sql_mode: bool,
    /// Go `evalFieldDefaultValue`, installed by the executor. `None` keeps a
    /// query's `DEFAULT(column)` unsupported, as Go's is without a plan.
    pub default_evaluator: Option<DefaultEvaluator<'a>>,
    /// Go `getDefaultValueForInsert`: the default an INSERT's own `DEFAULT`
    /// takes, which differs from `DEFAULT(col)` inside an expression.
    pub insert_default_evaluator: Option<DefaultEvaluator<'a>>,
    /// Go `expressionRewriter.planCtx.insertPlan`: while an ON DUPLICATE
    /// assignment is rewritten, `VALUES(col)` names one of the first `.0`
    /// (the target's) columns of this schema and names.
    pub values_scope: Option<(usize, Schema, Vec<FieldName>)>,
    /// The constants `MarkerKind::Constant` markers select, in insertion
    /// order. Go pushes them straight onto `ctxStack`; this port stores them
    /// here because the marker tail can only carry column paths.
    pub subquery_constants: Vec<Expression>,
    /// Go `allNames [][]*types.FieldName`: the output names as they stood
    /// BEFORE each projection, which `evalDefaultExpr` searches.
    pub all_names: Vec<std::sync::Arc<Vec<FieldName>>>,
    /// Go `projNameIndex`: the input names of the projection
    /// `buildProjection` is building, indexed so resolving many select
    /// fields (`SELECT *` on a wide table) does not scan every input name
    /// once per field. A lookup uses it only when the rewriter's names are
    /// exactly the indexed slice.
    pub(crate) proj_name_index: Option<tidb_expr::FieldNameIndex>,
    /// The VALUES of Go `correlatedAggMapper`; the key is the
    /// [`MarkerKind::CorrelatedAgg`] marker's index. See section 2.
    pub correlated_agg_columns: Vec<tidb_expr::column::CorrelatedColumn>,

    /// Go `buildingCTE`.
    pub building_cte: bool,
    /// Go `buildingSetOprOperands`: the nesting depth while building
    /// set-operator operands.
    pub building_set_opr_operands: usize,
    /// Go `buildingResultSetNode`: true while building a subquery inside a
    /// FROM clause or an expression, so the final masking projection is
    /// built only for the outermost query block.
    pub building_result_set_node: bool,
    /// Go `maskingPolicyTables`: whether a table read by the statement has a
    /// masking policy, by table ID.
    pub(crate) masking_policy_tables: hashbrown::HashMap<i64, bool>,
    /// Go `maskingSources`: the sources recorded for the result expressions
    /// of the statement being built. The functions hold weak references to
    /// it, so dropping it with the builder is Go's `Release`.
    pub(crate) masking_sources: Option<tidb_expr::substitute_source::SubstituteSources>,
    /// Go `rewriter.preserveMaskingDependencies` for the expression being
    /// rewritten.
    pub(crate) preserve_masking_dependencies: std::cell::Cell<bool>,
    /// Go `maskingSourcePlans`: the masking projections built, whose source
    /// plan (their child) RESTRICT ON checks walk through.
    pub(crate) masking_source_plans: hashbrown::HashSet<i32>,
    /// The values the rewrites of the query block being built keep in
    /// observable state (Go `checkMaskingStateWrite`), checked against the
    /// block's plan when it is complete
    /// ([`PlanBuilder::check_masking_state_writes`]).
    pub(crate) pending_state_writes: std::cell::RefCell<Vec<crate::masking_policy_restrict::PendingStateWrite>>,
    /// Go `maskingOuterPlans`: the outer plans of the subqueries and the left
    /// sides of the LATERAL joins being built, the sources of their
    /// correlated columns. A plan that reads no table with a masking policy
    /// adds nothing to what they decide, so it is kept as `None` rather than
    /// copied.
    pub(crate) masking_outer_plans: Vec<Option<LogicalPlan>>,
    /// Go `maskScalarSubqueryValue`: positive while building expressions
    /// whose values are stored or returned without a final SELECT projection
    /// (SET, DO, UPDATE assignments, INSERT values).
    pub(crate) mask_scalar_subquery_value: usize,
    /// Go `scalarSubqueryClause`: "set while an expression is rewritten
    /// outside the clause that uses its value, such as the arguments of
    /// aggregate and window functions"; scalar subqueries are classified by
    /// it instead of `cur_clause`.
    pub(crate) scalar_subquery_clause: Option<ClauseCode>,
    /// Go `comparedSubquery`: the fields of the subquery being built are only
    /// compared by an UPDATE or DELETE, not displayed.
    pub(crate) compared_subquery: bool,
    /// Go `isCTE`.
    pub is_cte: bool,
    /// Go `buildingRecursivePartForCTE`.
    pub building_recursive_part_for_cte: bool,
    /// Go `nameMapCTE`.
    pub name_map_cte: BTreeSet<String>,
    /// Go `allocIDForCTEStorage`.
    pub alloc_id_for_cte_storage: i32,
    /// Go `buildingViewStack`, the recursive-view guard.
    pub building_view_stack: BTreeSet<SchemaTableKey>,
    /// Go `tableModeCheckTables` (Go master 53dfbb9d6d): tables resolved
    /// outside the statement's resolve context (those a view expands to)
    /// that `CheckTableMode` still checks after the build.
    pub table_mode_check_tables: Vec<(String, tidb_model::TableMode)>,
    /// Go `foundRowsPlan`: the logical count branch of the top-level
    /// SELECT's `SQL_CALC_FOUND_ROWS`.
    pub found_rows_plan: Option<LogicalPlan>,
    /// Go `buildingFoundRows`: true while building the data and count plans
    /// for `SQL_CALC_FOUND_ROWS`. View definitions are unavailable during
    /// preprocessing, so their expressions are checked when expanded to keep
    /// the two plans from reading different rows.
    pub building_found_rows: bool,
    /// The statement context Go's found-rows build reads through `b.ctx`
    /// (`StmtCtx.IgnoreCalcFoundRows`, `NoopFuncsMode`, warnings); `None`
    /// for a build that is no statement's, which never counts.
    pub found_rows_stmt_ctx: Option<tidb_sessionctx::StmtContext>,
    /// Go `b.visitInfo`: the privileges the plan being built needs.
    pub visit_info: Vec<visit_info::VisitInfo>,

    /// Go `subQueryCtx`.
    pub sub_query_ctx: SubQueryCtx,
    /// Go `subQueryHintFlags`.
    pub sub_query_hint_flags: u64,
    /// Go `noDecorrelate`.
    pub no_decorrelate: bool,
    /// Go `isForUpdateRead`.
    pub is_for_update_read: bool,
    /// Go `inUpdateStmt || inDeleteStmt`: a multi-table write keeps the
    /// merged child schema of a `USING`/`NATURAL` join, so every target's
    /// columns and handle stay in the joined row (`buildUsingClause`).
    pub in_update_or_delete_stmt: bool,
    /// Go `inDeleteStmt`: a DELETE's read is over `DeletableCols()`, an
    /// UPDATE's over `WritableCols()` (`buildDataSource`).
    pub in_delete_stmt: bool,
    /// Go `StmtCtx.InInsertStmt`: the statement is an INSERT or REPLACE.
    pub in_insert_stmt: bool,
    /// The columns a DML read keeps, as `(table or alias, column)` pairs in
    /// lower case (Go `pruneAndBuildColPositionInfoForDelete` for DELETE; the
    /// `used` set of `buildUpdate` for a multi-table UPDATE): everything
    /// else leaves the read. `None` keeps every column.
    pub dml_keep: Option<BTreeSet<(tidb_ast::Name, tidb_ast::Name)>>,
    /// The table qualifiers (lower-case, `""` for an unqualified one) under
    /// which an UPDATE's SET expressions read `_tidb_commit_ts`: Go
    /// `buildUpdate` keeps such a commit timestamp (`colRef.Has`), every
    /// other one is pruned from the write's read.
    pub(crate) update_commit_ts_refs: BTreeSet<String>,
    /// Go `buildDelete` initializes the `Delete` root right after its source
    /// (the lock, sort and limit included) and before the pruning projection.
    /// When set, [`Self::build_dml_source`] draws that root's plan id at that
    /// point and leaves the root in [`Self::dml_root`].
    pub allocate_delete_root: bool,
    /// The root [`Self::allocate_delete_root`] drew.
    pub dml_root: Option<tidb_planner_core_operator_physicalop::BasePhysicalPlan>,
    /// Go `buildDelete`'s `BuildOnDeleteFKTriggers`, which runs right after
    /// the `Delete` root is initialized and before the pruning projection
    /// and `DoOptimize`: called once that root drew its plan id.
    pub on_delete_root: Option<&'a dyn Fn()>,
    /// Asks a single-table DELETE's build to prune its read as Go's
    /// `pruneAndBuildColPositionInfoForDelete` does; the value is whether any
    /// foreign key trigger exists (Go `hasFK`), which declines the pruning.
    pub delete_prune_has_fk: Option<bool>,
    /// The position information that pruning produced, for the `Delete` root.
    pub delete_col_pos: Option<tidb_planner_core_operator_physicalop::DeleteColPos>,
    /// Asks a multi-table DELETE's build to prune its read and to lay out its
    /// targets' rows (`pruneAndBuildColPositionInfoForDelete`).
    pub delete_multi: Option<delete_pruning::DeleteMultiInput>,
    /// The layouts [`Self::delete_multi`] produced, for the `Delete` root.
    pub delete_tables: Vec<tidb_planner_core_operator_physicalop::DeleteTablePos>,
    /// The layouts of a multi-table UPDATE's updated aliases.
    pub update_tables: Vec<tidb_planner_core_operator_physicalop::UpdateTablePos>,
    /// A multi-table UPDATE's assignments.
    pub update_assigns: Vec<tidb_planner_core_operator_physicalop::UpdateAssign>,

    /// Go `SessionVars`, narrowed exactly as the rewriter narrows it.
    pub flags: RewriterSessionFlags,
    /// Go `b.TableHints()`, narrowed; see this module's boundaries.
    pub hints: RewriterHints,
    /// Go `b.TableHints()`'s JOIN half, which `buildJoin` reads through
    /// `SetPreferredJoinTypeAndOrder`; see [`tidb_planner_util::misc::JoinHints`].
    pub join_hints: std::sync::Arc<tidb_planner_util::misc::JoinHints>,
    /// Canonical Go `PlanHints` for the current query block.
    plan_hints: Option<std::sync::Arc<tidb_goruntime::sync::RwLock<tidb_hint::PlanHints>>>,
    /// Go `PlanHints.IndexMergeHintList` for the current query block.
    index_merge_hints: Vec<IndexMergeHint>,
    /// Go `PlanHints.IndexHintList` for the current query block.
    index_hints: Vec<IndexHint>,
    /// Go `PlanHints.NoIndexLookUpPushDown` for the current query block.
    no_index_lookup_push_down_hints: Vec<NoIndexLookupPushDownHint>,

    /// Go `b.ctx.GetSessionVars().SQLMode.HasOnlyFullGroupBy()`, which gates
    /// [`only_full_group_by`]'s whole rule and `buildSortWithCheck`.
    ///
    /// Not a [`RewriterSessionFlags`] field: that struct is the EXPRESSION
    /// rewriter's narrowing of `SessionVars` and nothing in it reads the SQL
    /// mode. Go likewise reads the mode off `SQLMode`, not off the rewriter.
    pub only_full_group_by: bool,
    /// Go `SessionVars.EnableUnsafeSubstitute`, read by `collectGenerateColumn`
    /// when `buildProjection` expands the generated columns.
    pub enable_unsafe_substitute: bool,
    /// Whether the session `sql_mode` carries `ORACLE`, under which Go's
    /// preprocessor skips `checkNonUniqTableAlias`.
    pub oracle_mode: bool,
    /// Go `ignoreTruncateErrForViewPredicateFolding`: set while a view body
    /// is built, so folding its constant predicates ignores truncation.
    pub(crate) ignore_truncate_err_for_view_predicate_folding: bool,
    /// Go `SessionVars.OptimizerEnableNewOnlyFullGroupByCheck` (default OFF).
    /// It also gates statement-scoped projection expression-ID registration.
    pub new_only_full_group_by_check: bool,
    /// Go `SessionVars.RemoveOrderbyInSubquery` (`@@tidb_remove_orderby_in_subquery`,
    /// default ON): a derived table's `ORDER BY` is dropped unless the query is
    /// top level or carries a `LIMIT`.
    pub remove_orderby_in_subquery: bool,
    /// Go `capFlag & canExpandAST`: building a `CREATE VIEW` body, which
    /// skips the storage-engine check and expands the body's AST (see
    /// [`create_view`]).
    pub can_expand_ast: bool,
    /// Go `isCreateView`: building a `CREATE VIEW` body, whose ungrouped
    /// columns `tblInfoFromCol` ignores.
    pub is_create_view: bool,
    /// Go `capFlag & renameView` with `renamingViewName`: the view a `CREATE
    /// VIEW` defines, which its own body may not read (`checkRecursiveView`).
    pub renaming_view_name: Option<SchemaTableKey>,
    /// What Go's `buildSelect` writes back into each `*ast.SelectStmt` under
    /// `canExpandAST`, keyed by the statement's `QueryBlockOffset`.
    pub(crate) expanded_selects: BTreeMap<i32, create_view::ExpandedSelect>,
    /// Under `canExpandAST`, the aggregate each `MarkerKind::CorrelatedAgg`
    /// slot replaced in a subquery's AST, by slot.
    pub(crate) expanded_correlated_aggs: BTreeMap<usize, Expr>,
    /// Go `SessionVars.StmtCtx.InExplainStmt`: an EXPLAIN builds the
    /// statement, so each expanded view needs SHOW VIEW
    /// (`BuildDataSourceFromView`).
    pub in_explain_stmt: bool,
    /// Go `SessionVars.StmtCtx.InExplainAnalyzeStmt`.
    pub in_explain_analyze_stmt: bool,
    /// Go `SessionVars.ExplainNonEvaledSubQuery`
    /// (`tidb_opt_enable_non_eval_scalar_subquery`).
    pub explain_non_evaled_sub_query: bool,
    /// Go `SessionVars.StmtCtx.ViewDepth`: how many views this statement has
    /// expanded so far, nested or not; never decremented.
    pub view_depth: usize,
    /// Go `SessionVars.BuildParserConfig()`, which `BuildDataSourceFromView`
    /// sets on the parser of a stored view body.
    pub parser_config: tidb_parser::ParserConfig,
    /// Whether `SessionVars.IsolationReadEngines` contains TiKV.
    pub tikv_in_isolation_read: bool,
    /// Whether `SessionVars.IsolationReadEngines` contains TiFlash.
    pub tiflash_in_isolation_read: bool,
    /// Whether `SessionVars.IsolationReadEngines` contains TiDB.
    pub tidb_in_isolation_read: bool,
    /// Canonical session-variable value used by isolation-read diagnostics.
    pub isolation_read_engines_value: String,
    /// Session/transaction facts used by Go's index-lookup-pushdown gates.
    pub index_lookup_push_down_session: tidb_sessionctx::IndexLookupPushDownSession,
    /// Go `b.ctx.GetSessionVars().EnableSkewDistinctAgg`
    /// (`buildAggregation`, `:271`).
    pub enable_skew_distinct_agg: bool,
    /// Go `b.ctx.GetSessionVars().EnableForceInlineCTE()` (`buildWith`,
    /// `:8013`), which sets every CTE's `forceInlineByHintOrVar`.
    pub enable_force_inline_cte: bool,
    /// Go never ran `preprocess` (the Index Advisor): no CTE has consumers
    /// counted, so none is inlined by default.
    pub skip_cte_consumer_counts: bool,
    /// Go `buildInsert`'s one `TableInfo2SchemaAndNames` of the target, which
    /// `mockTablePlan`, `Insert.tableSchema` and `Schema4OnDuplicate` share.
    pub(crate) insert_target_schema: std::cell::OnceCell<(Schema, Vec<FieldName>)>,
    /// Go `b.ctx.GetSessionVars().EnableMPPSharedCTEExecution`
    /// (`tryToBuildSequence`, `:4625`). Go's variable defaults to OFF, so a
    /// `LogicalSequence` is not built unless a caller asks for one.
    pub enable_mpp_shared_cte_execution: bool,
}

/// Go `projNameIndexThreshold`: the number of select fields and input
/// columns from which `buildProjection` indexes the input names. Below it,
/// scanning the names for each field is cheaper than building the index.
const PROJ_NAME_INDEX_THRESHOLD: usize = 32;

/// Go `rewriterNames`: the names an expression rewriter over `plan` resolves
/// column references against first. Go reads a join's `FullNames` when the
/// plan is that join; the port's resolver reads the full names of the join
/// it finds through the plans above it (`find_join_full_schema`) when they
/// are as long as the output names (`PlanScopeResolver::resolve_column`),
/// so those are the slice to index.
fn rewriter_names(plan: &LogicalPlan) -> &[FieldName] {
    let names = plan.output_names();
    from::find_join_full_schema(plan)
        .map(|(_, full_names)| full_names)
        .filter(|full_names| full_names.len() == names.len())
        .unwrap_or(names)
}

/// The child's schema and output names, taken BEFORE the child is moved.
///
/// This is section 3's rule in one call. Go reads `p.Schema()` after
/// `SetChildren(p)`; here that would be a use-after-move, so every builder
/// starts with this.
#[must_use]
pub fn snapshot_schema_and_names(
    plan: &LogicalPlan,
) -> (std::sync::Arc<Schema>, std::sync::Arc<Vec<FieldName>>) {
    // Go reads `p.Schema()` and `p.OutputNames()`: the snapshot shares the
    // plan's handles, so it costs no copy however wide the table is.
    (
        plan.schema_shared().cloned().unwrap_or_default(),
        plan.output_names_shared().cloned().unwrap_or_default(),
    )
}

/// The table qualifiers under which `update`'s SET expressions read
/// `_tidb_commit_ts` (lower-case; `""` when unqualified).
pub(crate) fn update_commit_ts_refs(update: &tidb_ast::UpdateStmt) -> BTreeSet<String> {
    let mut refs = BTreeSet::new();
    for assignment in &update.assignments {
        let mut value = assignment.value.clone();
        aggregation::visit_exprs(&mut value, &mut |node| {
            if let Expr::Column(path) = node {
                if path.last().is_some_and(|name| tidb_hack::go_to_lower(&name) == EXTRA_COMMIT_TS_NAME) {
                    let table = if path.len() >= 2 { tidb_hack::go_to_lower(path[path.len() - 2].clone()) } else { String::new() };
                    refs.insert(table);
                }
            }
            false
        });
    }
    refs
}

/// Go `rewriteExprNode`'s deferred output-name reset
/// (`expression_rewriter.go:283-299`).
///
/// Rewriting one expression can grow the plan's schema — a subquery becomes an
/// `Apply` or a join with the inner side appended — and Go makes those new
/// columns invisible to NAME resolution by renaming everything past the
/// pre-rewrite length to `types.EmptyName`. The comment there spells out the
/// motivating case: `select * from t where t.a in (select t1.a from t1)`
/// leaves `t1.*` in the plan, and a second subquery that also uses `t1` would
/// otherwise resolve against the stale names. Without the reset,
/// `SELECT a FROM s WHERE a IN (SELECT a FROM u)` makes the join's inner
/// `u.a` collide with the outer `s.a` and the outer projection's `a` becomes
/// ambiguous.
pub fn hide_rewrite_columns(plan: &mut LogicalPlan, original_len: usize) {
    let schema_len = plan.schema().map_or(0, Schema::len);
    if schema_len <= original_len {
        return;
    }
    let mut names = plan.output_names().to_vec();
    names.truncate(original_len);
    names.resize(schema_len, FieldName::default());
    plan.set_output_names(names);
}

/// Go's `expression.EvalBool(ctx, []{con}, chunk.Row{})` on an already-folded
/// constant: NULL filters every row, and every other value is `Datum.ToBool`
/// under the statement context, whose string truncation it warns about or
/// refuses (or, folding a view's predicate, ignores).
///
/// `Ok(None)` means "not decidable here" -- a parameter marker or a constant
/// whose value the fold left deferred -- which is exactly Go's `useCache`
/// arm, where the constant is KEPT as a condition rather than decided at plan
/// time.
///
/// # Errors
///
/// The truncation error a strict statement context raises.
pub fn constant_is_always_false(
    constant: &Constant,
    ctx: &dyn tidb_exprctx::Columns,
    ignore_truncate: bool,
) -> Result<Option<bool>, PlanError> {
    if constant.deferred_expr.is_some() || constant.param_marker.is_some() {
        return Ok(None);
    }
    let truth = if ignore_truncate {
        tidb_expr::truthy_of(&constant.value)
    } else {
        tidb_expr::truthy_in(&constant.value, ctx)
    }
    .map_err(PlanError::eval)?;
    Ok(Some(truth != Some(true)))
}

/// Resolves a column path against one plan's schema and output names, and
/// decodes the markers a previous pass substituted in.
///
/// This is Go `expressionRewriter.toColumn`'s NAME half
/// (`expression_rewriter.go`'s `Leave` for `*ast.ColumnNameExpr`) plus
/// `expression.FindFieldName`, in the shape [`ColumnResolver`] wants. The
/// SUBQUERY half stays in [`crate::expression_rewriter`], which this does not
/// duplicate.
pub struct PlanScopeResolver<'a> {
    block_expand: Option<&'a BlockExpand>,
    schema: &'a Schema,
    names: &'a [FieldName],
    /// The underlying join's full schema/name slice, when the visible schema
    /// coalesces a `USING`/`NATURAL` column. Go keeps the redundant side in
    /// `FullSchema` for qualified references even though it is absent from
    /// the executable join schema.
    full_schema: Option<&'a Schema>,
    full_names: Option<&'a [FieldName]>,
    /// Go `PlanBuilder.projNameIndex`: the input names of the projection
    /// being built, indexed; a lookup uses it when it covers the names.
    name_index: Option<&'a tidb_expr::FieldNameIndex>,
    /// The columns a marker index refers to, per [`MarkerKind`]. A kind absent
    /// from this map has no producer yet in the current build.
    marker_columns: &'a BTreeMap<MarkerKind, Vec<Column>>,
    /// The side vector `MarkerKind::Constant` markers index.
    marker_constants: Option<&'a [Expression]>,
    /// Go `correlatedAggMapper`'s values, which `MarkerKind::CorrelatedAgg`
    /// markers index.
    correlated_agg_columns: &'a [tidb_expr::column::CorrelatedColumn],
    outer_schemas: &'a [std::sync::Arc<Schema>],
    outer_names: &'a [std::sync::Arc<Vec<FieldName>>],
    time_zone: SessionTimeZone,
    /// The session-selected charset/collation for coercible string literals.
    /// Go's expression rewriter reads this from `BuildContext.GetCharsetInfo`;
    /// it must not fall back to the server default after `SET NAMES`.
    connection_charset: tidb_ast::Name,
    connection_collation: tidb_ast::Name,
    /// The session-selected implicit escape byte for LIKE expressions.
    ///
    /// Go's expression rewriter reads this from the statement context while
    /// lowering an AST `LIKE`. Keeping it on the plan scope ensures the
    /// planner's third `like(expr, pattern, escape)` argument agrees with the
    /// evaluator and ranger under `NO_BACKSLASH_ESCAPES`.
    like_default_escape: u8,
    /// Whether integer subtraction must keep a signed result domain for this
    /// statement (`NO_UNSIGNED_SUBTRACTION`).
    no_unsigned_subtraction: bool,
    /// The statement's `div_precision_increment`, which shapes every `/`
    /// result's decimal scale. Go reads it from the statement context while
    /// building the operator.
    div_precision_increment: u32,
    /// The live statement context used by Go's comparison constant
    /// refinement to retain build-time conversion warnings.
    warning_context: Option<&'a dyn tidb_exprctx::Columns>,
    /// Go `er.clause()`: the clause an unknown-column error names. The
    /// default is Go's `expressionClause` spelling.
    clause_message: &'static str,
    /// The plan the rewrite resolves against is a `LogicalUnionAll` (Go
    /// `toColumn`'s `planCtx.plan.(*logicalop.LogicalUnionAll)`).
    over_union_all: bool,
    /// Go `FindFieldName`'s errNonUniq side-channel: the Option-only resolve
    /// contract cannot raise, so an ambiguous path records its written name
    /// here and the rewrite caller swaps the 1054 fall-through for 1052.
    ambiguous_column: std::cell::RefCell<Option<String>>,
    /// Go `preserveMaskingDependencies` with `b.maskingSources`.
    masking_sources: Option<&'a tidb_expr::substitute_source::SubstituteSources>,
    /// The builder's [`PlanBuilder::pending_state_writes`], which
    /// [`ColumnResolver::record_masking_state_write`] fills.
    state_writes: Option<&'a std::cell::RefCell<Vec<crate::masking_policy_restrict::PendingStateWrite>>>,
    /// Go `expressionRewriter.allowBuildCastArray`: only the rebuild of a
    /// virtual generated column may contain `CAST(... AS ... ARRAY)`.
    allow_build_cast_array: bool,
    /// Go `evalDefaultExprWithPlanCtx` for a `DEFAULT(column)` leaf, bound by
    /// the builder that owns the name scopes and the catalog hook.
    default_lookup: Option<&'a dyn Fn(&[tidb_ast::Name]) -> Result<Expression, EvalError>>,
    /// Go `insertPlan.Schema4OnDuplicate`'s target half, which `VALUES(col)`
    /// resolves instead of the current scope.
    values_scope: Option<(usize, &'a Schema, &'a [FieldName])>,
    /// Go `expressionRewriter.planCtx` as `MATCH ... AGAINST` reads it.
    match_against_scope: Option<MatchAgainstScope<'a>>,
}

/// What Go's rewriter asks its plan builder about a `MATCH ... AGAINST`.
struct MatchAgainstScope<'a> {
    /// The `MATCH` nodes Go `inDirectMatchBooleanContext` accepts: those of
    /// a WHERE, HAVING or ON clause under parentheses, AND, OR and NOT only.
    direct: Vec<*const Expr>,
    /// Go `ftsNativeViable`'s test of one matched column.
    native_viable_column: &'a dyn Fn(&[tidb_ast::Name]) -> bool,
}

impl tidb_expr::column_resolver::MatchAgainstPlanCtx for PlanScopeResolver<'_> {
    fn in_direct_match_boolean_context(&self, node: &Expr) -> bool {
        self.match_against_scope
            .as_ref()
            .is_some_and(|scope| scope.direct.contains(&std::ptr::from_ref(node)))
    }

    fn enable_alternative_logical_plans(&self) -> bool {
        self.warning_context
            .is_some_and(tidb_exprctx::Columns::enable_alternative_logical_plans)
    }

    fn alternative_logical_plan_fts_like_fallback(&self) -> bool {
        self.alternative_logical_plan_signals()
            .is_some_and(|signals| signals.fts_like_fallback.load(std::sync::atomic::Ordering::Acquire))
    }

    fn mark_predicate_match(&self) {
        if let Some(signals) = self.alternative_logical_plan_signals() {
            signals.predicate_match.store(true, std::sync::atomic::Ordering::Release);
        }
    }

    fn mark_non_viable_fts_match(&self) {
        if let Some(signals) = self.alternative_logical_plan_signals() {
            signals.non_viable_fts_match.store(true, std::sync::atomic::Ordering::Release);
        }
    }

    fn fts_native_viable_column(&self, path: &[tidb_ast::Name]) -> bool {
        self.match_against_scope
            .as_ref()
            .is_some_and(|scope| (scope.native_viable_column)(path))
    }
}

/// The `MATCH ... AGAINST` nodes of a boolean clause whose every ancestor is
/// a parenthesis, an AND, an OR or a NOT (Go `inDirectMatchBooleanContext`).
fn direct_match_nodes(expr: &Expr, nodes: &mut Vec<*const Expr>) {
    match expr {
        Expr::Paren(inner) | Expr::Unary(tidb_ast::UnaryOp::Not | tidb_ast::UnaryOp::NotKeyword, inner) => {
            direct_match_nodes(inner, nodes);
        }
        Expr::Binary(tidb_ast::BinaryOp::LogicAnd | tidb_ast::BinaryOp::LogicOr, lhs, rhs) => {
            direct_match_nodes(lhs, nodes);
            direct_match_nodes(rhs, nodes);
        }
        Expr::MatchAgainst { .. } => nodes.push(std::ptr::from_ref(expr)),
        _ => {}
    }
}

impl<'a> PlanScopeResolver<'a> {
    /// A resolver over one plan's schema and names, with no markers bound.
    #[must_use]
    pub fn new(
        schema: &'a Schema,
        names: &'a [FieldName],
        marker_columns: &'a BTreeMap<MarkerKind, Vec<Column>>,
        time_zone: SessionTimeZone,
    ) -> Self {
        let (connection_charset, connection_collation) =
            tidb_expr::collation_derive::connection_charset_info();
        Self {
            schema,
            names,
            full_schema: None,
            full_names: None,
            name_index: None,
            marker_columns,
            marker_constants: None,
            correlated_agg_columns: &[],
            block_expand: None,
            outer_schemas: &[],
            outer_names: &[],
            time_zone,
            connection_charset: connection_charset.into(),
            connection_collation: connection_collation.into(),
            like_default_escape: b'\\',
            no_unsigned_subtraction: false,
            div_precision_increment: 4,
            warning_context: None,
            clause_message: "expression",
            over_union_all: false,
            ambiguous_column: std::cell::RefCell::new(None),
            masking_sources: None,
            state_writes: None,
            allow_build_cast_array: false,
            default_lookup: None,
            values_scope: None,
            match_against_scope: None,
        }
    }

    /// A resolver at Go's plan-aware query-block seam, with enclosing scopes
    /// searched from innermost to outermost after the local schema.
    #[must_use]
    pub fn with_outer_scopes(
        schema: &'a Schema,
        names: &'a [FieldName],
        marker_columns: &'a BTreeMap<MarkerKind, Vec<Column>>,
        outer_schemas: &'a [std::sync::Arc<Schema>],
        outer_names: &'a [std::sync::Arc<Vec<FieldName>>],
        time_zone: SessionTimeZone,
    ) -> Self {
        let (connection_charset, connection_collation) =
            tidb_expr::collation_derive::connection_charset_info();
        Self {
            schema,
            names,
            full_schema: None,
            full_names: None,
            name_index: None,
            marker_columns,
            marker_constants: None,
            correlated_agg_columns: &[],
            block_expand: None,
            outer_schemas,
            outer_names,
            time_zone,
            connection_charset: connection_charset.into(),
            connection_collation: connection_collation.into(),
            like_default_escape: b'\\',
            no_unsigned_subtraction: false,
            div_precision_increment: 4,
            warning_context: None,
            clause_message: "expression",
            over_union_all: false,
            ambiguous_column: std::cell::RefCell::new(None),
            masking_sources: None,
            state_writes: None,
            allow_build_cast_array: false,
            default_lookup: None,
            values_scope: None,
            match_against_scope: None,
        }
    }

    /// Attach the scope `VALUES(col)` resolves in (an ON DUPLICATE KEY UPDATE
    /// assignment): the first `target_len` names of `schema` and `names`.
    #[must_use]
    pub const fn with_values_scope(
        mut self,
        target_len: usize,
        schema: &'a Schema,
        names: &'a [FieldName],
    ) -> Self {
        self.values_scope = Some((target_len, schema, names));
        self
    }

    /// Attach Go's `evalDefaultExprWithPlanCtx` for `DEFAULT(column)`.
    #[must_use]
    pub fn with_default_lookup(
        mut self,
        lookup: &'a dyn Fn(&[tidb_ast::Name]) -> Result<Expression, EvalError>,
    ) -> Self {
        self.default_lookup = Some(lookup);
        self
    }

    /// Attach the statement's implicit charset/collation pair to this
    /// resolver, preserving `SET NAMES` through planning.
    #[must_use]
    pub fn with_connection_charset_info(self, info: (&str, &str)) -> Self {
        self.with_connection_charset_info_inner(info)
    }

    /// Go `rewriter.preserveMaskingDependencies`: the functions built record
    /// their sources in `sources`.
    #[must_use]
    pub fn with_masking_sources(mut self, sources: Option<&'a tidb_expr::substitute_source::SubstituteSources>) -> Self {
        self.masking_sources = sources;
        self
    }

    /// Where [`ColumnResolver::record_masking_state_write`] records.
    pub(crate) fn with_state_writes(
        mut self,
        state_writes: &'a std::cell::RefCell<Vec<crate::masking_policy_restrict::PendingStateWrite>>,
    ) -> Self {
        self.state_writes = Some(state_writes);
        self
    }

    fn with_connection_charset_info_inner(mut self, info: (&str, &str)) -> Self {
        self.connection_charset = info.0.into();
        self.connection_collation = info.1.into();
        self
    }

    /// Go `FindFieldName`'s errNonUniq side-channel: the Option-only resolve
    /// contract cannot raise, so an ambiguous path records its written name
    /// here; the rewrite caller swaps the 1054 fall-through for 1052.
    fn record_ambiguity(&self, names: Option<&[FieldName]>, path: &[tidb_ast::Name]) {
        let Some(names) = names else {
            return;
        };
        if self.ambiguous_column.borrow().is_some() {
            return;
        }
        if let Some(display) = field_name_ambiguity(names, path) {
            *self.ambiguous_column.borrow_mut() = Some(display);
        }
    }

    /// Attach the side vector `MarkerKind::Constant` markers select from.
    #[must_use]
    pub const fn with_marker_constants(mut self, constants: &'a [Expression]) -> Self {
        self.marker_constants = Some(constants);
        self
    }

    /// Attach the correlated columns `MarkerKind::CorrelatedAgg` markers
    /// select from.
    #[must_use]
    pub const fn with_correlated_agg_columns(
        mut self,
        columns: &'a [tidb_expr::column::CorrelatedColumn],
    ) -> Self {
        self.correlated_agg_columns = columns;
        self
    }

    /// Attach the statement's implicit LIKE escape to this resolver.
    #[must_use]
    pub const fn with_like_default_escape(mut self, escape: u8) -> Self {
        self.like_default_escape = escape;
        self
    }

    /// Attach the statement's `div_precision_increment`, which shapes every
    /// `/` result's decimal scale.
    #[must_use]
    pub const fn with_div_precision_increment(mut self, increment: u32) -> Self {
        self.div_precision_increment = increment;
        self
    }

    /// Attach the clause an unknown-column error must name, Go's
    /// `er.clause()` (`planbuilder.go:132`).
    #[must_use]
    pub const fn with_clause_message(mut self, clause: &'static str) -> Self {
        self.clause_message = clause;
        self
    }

    /// Resolve over a `LogicalUnionAll`'s output (see `over_union_all`).
    #[must_use]
    pub const fn with_over_union_all(mut self, over_union_all: bool) -> Self {
        self.over_union_all = over_union_all;
        self
    }

    /// Allow `CAST(... AS ... ARRAY)` in this rewrite (Go
    /// `allowBuildCastArray`).
    #[must_use]
    pub const fn with_allow_build_cast_array(mut self, allow: bool) -> Self {
        self.allow_build_cast_array = allow;
        self
    }

    /// Attach the statement's `NO_UNSIGNED_SUBTRACTION` mode to this
    /// resolver so arithmetic result metadata is selected during rewriting,
    /// before execution evaluates any row.
    #[must_use]
    pub const fn with_no_unsigned_subtraction(mut self, enabled: bool) -> Self {
        self.no_unsigned_subtraction = enabled;
        self
    }

    /// Resolves names through `index` where it covers them (Go
    /// `expressionRewriter.findFieldName`).
    #[must_use]
    pub const fn with_field_name_index(mut self, index: Option<&'a tidb_expr::FieldNameIndex>) -> Self {
        self.name_index = index;
        self
    }

    /// Go `expressionRewriter.findFieldName`: the projection name index when
    /// it covers `names`, else the full scan. `first` marks a reference's
    /// first lookup, the one Go makes; the port's retries on the other name
    /// slices are not reported to the test hook.
    fn find_field_name(&self, names: &[FieldName], path: &[tidb_ast::Name], first: bool) -> Option<usize> {
        let index = self.name_index.filter(|index| index.covers(names));
        #[cfg(test)]
        if first {
            field_name_lookup_hook_for_test(path, index.is_some());
        }
        #[cfg(not(test))]
        let _ = first;
        find_field_name_in(names, path, index)
    }

    /// Attach a join's `FullSchema`/`FullNames` for qualified resolution.
    /// The ordinary visible schema remains authoritative for unqualified
    /// names and wildcard expansion; the full pair is only a fallback for a
    /// redundant side that `JOIN ... USING` coalesced away.
    #[must_use]
    pub const fn with_full_scope(mut self, schema: &'a Schema, names: &'a [FieldName]) -> Self {
        self.full_schema = Some(schema);
        self.full_names = Some(names);
        self
    }

    fn alternative_logical_plan_signals(
        &self,
    ) -> Option<&tidb_exprctx::context::AlternativeLogicalPlanSignals> {
        self.warning_context
            .and_then(tidb_exprctx::Columns::alternative_logical_plan_signals)
    }

    /// Attach the live statement context used by Go's comparison builder.
    #[must_use]
    pub fn with_warning_context<C: tidb_exprctx::Columns>(mut self, ctx: &'a C) -> Self {
        self.warning_context = Some(ctx);
        self
    }
}

/// Go `expression.FindFieldName(names, astCol)`: the unique index whose name
/// matches, or `None` when none or several do.
///
/// Go raises `ErrAmbiguous` for the "several" case. [`ColumnResolver`] has no
/// error channel, so an ambiguous name resolves to nothing and the caller
/// reports the unresolved column; the clause resolvers in
/// [`aggregation`] and [`only_full_group_by`] read this directly and take the
/// same permissive arm.
#[must_use]
pub fn find_field_name(names: &[FieldName], path: &[tidb_ast::Name]) -> Option<usize> {
    find_field_name_in(names, path, None)
}

/// Go `findFieldName`: [`find_field_name`] over every position of `names`,
/// or, with `index` (which covers `names`), only the positions whose column
/// name is the written one, in the same ascending order.
fn find_field_name_in(
    names: &[FieldName],
    path: &[tidb_ast::Name],
    index: Option<&tidb_expr::FieldNameIndex>,
) -> Option<usize> {
    let (db, table, column) = match path {
        [column] => (None, None, column.as_str()),
        [table, column] => (None, Some(table.as_str()), column.as_str()),
        [db, table, column] => (Some(db.as_str()), Some(table.as_str()), column.as_str()),
        _ => return None,
    };
    let lower_column = index.map(|_| tidb_mysql::to_lowercase(column));
    let positions: Box<dyn Iterator<Item = usize>> = match (index, &lower_column) {
        (Some(index), Some(lower_column)) => Box::new(index.positions(lower_column)),
        _ => Box::new(0..names.len()),
    };
    let mut found = None;
    for index in positions {
        let name = &names[index];
        if name.hidden || name.not_explicit_usable {
            continue;
        }
        let matches = lower_name_matches(&name.names.column.lower, column)
            && table.is_none_or(|t| lower_name_matches(&name.names.table.lower, t))
            && db.is_none_or(|d| lower_name_matches(&name.names.database.lower, d));
        if matches {
            if let Some(previous) = found {
                // Go: "Do not allow multiple non-redundant columns with the
                // same name" -- a redundant USING/NATURAL copy yields to the
                // canonical one.
                let previous: &FieldName = &names[previous];
                if previous.redundant || name.redundant {
                    if !name.redundant {
                        found = Some(index);
                    }
                    continue;
                }
                return None;
            }
            found = Some(index);
        }
    }
    found
}

#[cfg(test)]
thread_local! {
    /// Go `fieldNameLookupHookForTest`: told, for each column reference a
    /// rewriter resolves, its written table qualifier (lower-case) and
    /// whether the projection name index served it.
    pub(crate) static FIELD_NAME_LOOKUP_HOOK_FOR_TEST: std::cell::RefCell<Option<Box<dyn FnMut(&str, bool)>>> =
        std::cell::RefCell::new(None);
}

#[cfg(test)]
fn field_name_lookup_hook_for_test(path: &[tidb_ast::Name], indexed: bool) {
    FIELD_NAME_LOOKUP_HOOK_FOR_TEST.with(|hook| {
        if let Some(hook) = hook.borrow_mut().as_mut() {
            let table = match path {
                [_, table, _] | [table, _] => tidb_mysql::to_lowercase(table),
                _ => String::new(),
            };
            hook(&table, indexed);
        }
    });
}

/// Whether a written identifier names `lower`, a stored `CIStr.L`: Go
/// compares the two `L`s, so the written side goes through `strings.ToLower`
/// as well -- a non-ASCII letter folds (`Σ` names `σ`) and each byte that is
/// not UTF-8 reads as U+FFFD (a latin1 client's `É` names its `é`).
pub(crate) fn lower_name_matches(lower: &str, written: &str) -> bool {
    tidb_mysql::lowercase_equal(lower, written)
}

/// Go `tables.FindPartitionByName`'s test: `strings.EqualFold` of the
/// definition's `Name.L` and the lowered written name, so a name matches
/// under BOTH foldings (`S` names a `ſ` partition, `İ` names an `i` one).
pub(crate) fn partition_name_matches(definition: &str, written: &str) -> bool {
    tidb_mysql::equal_fold(
        &tidb_mysql::to_lowercase(definition),
        &tidb_mysql::to_lowercase(written),
    )
}

/// Whether `path` matches several NON-redundant names in `names` -- go
/// `expression.FindFieldName`'s errNonUniq (1052) case, which the
/// Option-only [`find_field_name`] cannot distinguish from an ordinary
/// miss. Returns the path as written for the error text.
#[must_use]
pub(crate) fn field_name_ambiguity(names: &[FieldName], path: &[tidb_ast::Name]) -> Option<String> {
    let (db, table, column) = match path {
        [column] => (None, None, column.as_str()),
        [table, column] => (None, Some(table.as_str()), column.as_str()),
        [db, table, column] => (Some(db.as_str()), Some(table.as_str()), column.as_str()),
        _ => return None,
    };
    let mut found: Option<usize> = None;
    for (index, name) in names.iter().enumerate() {
        if name.hidden || name.not_explicit_usable {
            continue;
        }
        let matches = lower_name_matches(&name.names.column.lower, column)
            && table.is_none_or(|t| lower_name_matches(&name.names.table.lower, t))
            && db.is_none_or(|d| lower_name_matches(&name.names.database.lower, d));
        if matches {
            if let Some(previous) = found {
                let previous: &FieldName = &names[previous];
                if previous.redundant || name.redundant {
                    if !name.redundant {
                        found = Some(index);
                    }
                    continue;
                }
                return Some(path.join("."));
            }
            found = Some(index);
        }
    }
    None
}

impl ColumnResolver for PlanScopeResolver<'_> {
    fn masking_sources(&self) -> Option<&tidb_expr::substitute_source::SubstituteSources> {
        self.masking_sources
    }

    fn record_masking_state_write(&self, stored: &Expression, shape: &'static str) {
        if let Some(state_writes) = self.state_writes {
            if let Some(write) = crate::masking_policy_restrict::PendingStateWrite::of(stored, shape) {
                state_writes.borrow_mut().push(write);
            }
        }
    }

    fn resolve_values(&self, path: &[tidb_ast::Name]) -> Option<(usize, FieldType)> {
        if let Some((target_len, schema, names)) = self.values_scope {
            let index = find_field_name(&names[..target_len.min(names.len())], path)?;
            let field_type = schema.columns.get(index)?.ret_type.clone()?;
            return Some((index, field_type.into_inner()));
        }
        let (index, field_type, _) = self.resolve(path)?;
        Some((index, field_type))
    }

    fn resolve_default_in_query(&self, path: &[tidb_ast::Name]) -> Option<Result<Expression, EvalError>> {
        self.default_lookup.map(|lookup| lookup(path))
    }

    fn user_vars(&self) -> Option<&tidb_variable::user_vars::UserVars> {
        self.warning_context?.user_vars()
    }

    fn builtin_function_usage_inc(&self, scalar_func_sig_name: &str) {
        if let Some(context) = self.warning_context {
            context.builtin_function_usage_inc(scalar_func_sig_name);
        }
    }

    fn roll_expand_grouping(
        &self,
        args: &[Expression],
    ) -> Result<tidb_expr::column_resolver::RollExpandGrouping, EvalError> {
        let expand = self.block_expand.ok_or(EvalError::InvalidGroupFuncUse)?;
        expand.roll_expand_grouping(args)
    }

    fn param_value(&self, order: usize) -> Result<tidb_datatype::Datum, EvalError> {
        self.warning_context
            .ok_or(EvalError::Unsupported("unbound prepared parameter"))?
            .param_value(order)
    }

    fn clause_message(&self) -> &'static str {
        self.clause_message
    }

    /// Go `toColumn`: over a UNION ALL a qualified name names a table of one
    /// of its SELECTs (1250); otherwise `ErrUnknownColumn`, a global ORDER
    /// clause reported as the ORDER clause.
    fn unknown_column_error(&self, path: &[tidb_ast::Name]) -> EvalError {
        if self.over_union_all && path.len() > 1 {
            return EvalError::Conversion(tidb_plannererrors::ERR_TABLENAME_NOT_ALLOWED_HERE.gen_with_stack_by_args(&[
                path[path.len() - 2].as_str().into(),
                "SELECT".into(),
                self.clause_message.into(),
            ]));
        }
        let clause = if self.clause_message == ClauseCode::GlobalOrderBy.message() {
            ClauseCode::OrderBy.message()
        } else {
            self.clause_message
        };
        EvalError::UnknownColumnInClause(self.unknown_column_name(path), clause)
    }

    fn allow_build_cast_array(&self) -> bool {
        self.allow_build_cast_array
    }

    fn like_default_escape(&self) -> u8 {
        self.like_default_escape
    }

    fn connection_charset_info(&self) -> (&str, &str) {
        (&self.connection_charset, &self.connection_collation)
    }

    fn no_unsigned_subtraction(&self) -> bool {
        self.no_unsigned_subtraction
    }

    fn div_precision_increment(&self) -> u32 {
        self.div_precision_increment
    }

    fn comparison_context(&self) -> Option<&dyn tidb_exprctx::Columns> {
        self.warning_context
    }

    fn match_against_plan_ctx(&self) -> Option<&dyn tidb_expr::column_resolver::MatchAgainstPlanCtx> {
        self.match_against_scope.as_ref().map(|_| self as _)
    }

    /// A constant of this execution (a prepared parameter) is only
    /// readable in the live statement context.
    fn eval_constant(&self, expression: &Expression) -> Result<tidb_datatype::Datum, EvalError> {
        match self.warning_context {
            Some(context) => {
                let bookmark = context.warning_count();
                let value = tidb_expr::eval_expression_once(expression, context);
                tidb_expr::constant_fold::move_live_warnings_to_stash(context, bookmark);
                value
            }
            None => tidb_expr::eval_expression_once(
                expression,
                &tidb_expr::constant_fold::FoldWarningContext::new(self.time_zone()),
            ),
        }
    }

    /// Evaluates materialized constants in the LIVE statement context when
    /// one is bound. The trait default's zone-only context is deliberately
    /// dry — its `HandleTruncate` warnings vanish — which silently dropped
    /// go's 1292 rows for constants such as a derived table's
    /// `CAST('{}' AS JSON)` feeding `BITAND(j, j)` (captured on the oracle:
    /// two 1292 rows, values equal).
    fn fold_constant(&self, expression: &mut Expression, mode: tidb_expr::ConstantFoldMode) {
        // A live statement context owns warning emission. Defer value folding
        // until `PlanBuilder::rewrite_scalar` can invoke the folder with that
        // concrete context; the zone-only fallback below intentionally drops
        // warnings and must not run first for session-backed plans.
        if let Some(context) = self.warning_context {
            if mode != tidb_expr::ConstantFoldMode::Disabled {
                tidb_expr::derive_constant_null_flag(expression);
                // Go's `NewFunction` folds each builtin as it is constructed,
                // in the live statement context; the deferred top-level fold
                // in `rewrite_scalar_with_scope` cannot reach a closed leaf
                // under a non-constant parent. The fold's diagnostics re-home
                // into the thread stash: the statement boundary's warning
                // reset clears the live list before execution reads it.
                let bookmark = context.warning_count();
                tidb_expr::fold_constant_in_mode(expression, context, mode);
                tidb_expr::constant_fold::move_live_warnings_to_stash(context, bookmark);
            }
            return;
        }
        // Go's expression rewriter folds strict literal subtrees as each
        // builtin is constructed.  The planner resolver historically only
        // refreshed NULL metadata, leaving shapes such as
        // `CAST(-1 AS DECIMAL)` wrapped around a unary function.  That made
        // ranger treat a provably out-of-domain unsigned predicate as an
        // ordinary residual filter instead of an empty access range.  The
        // shared folder descends through row-dependent parents and folds only
        // their closed strict children, preserving the parent expression.
        if mode != tidb_expr::ConstantFoldMode::Disabled {
            tidb_expr::fold_constant_in_mode_preserving_warning_casts(
                expression,
                &tidb_exprctx::ZonedNoColumns(self.time_zone.clone()),
                mode,
            );
        } else {
            tidb_expr::derive_constant_null_flag(expression);
        }
    }

    fn resolve(&self, path: &[tidb_ast::Name]) -> Option<(usize, FieldType, i64)> {
        let column = self.resolve_column(path)?;
        Some((
            usize::try_from(column.index).unwrap_or(0),
            column.ret_type.as_deref()?.clone(),
            column.unique_id,
        ))
    }

    fn resolve_column(&self, path: &[tidb_ast::Name]) -> Option<Column> {
        // A marker is checked FIRST: a producing pass put it there in place of
        // a node this scope's names know nothing about.
        if let [name] = path {
            if let Some(marker) = PlanMarker::decode(name) {
                if let Some(column) = self
                    .marker_columns
                    .get(&marker.kind)
                    .and_then(|columns| columns.get(marker.index))
                {
                    let mut column = column.clone();
                    if marker.kind.index_is_schema_index() {
                        // Spec rule 4: the marker index IS the producing
                        // operator's schema index, which is also the evaluated
                        // row position Go's `Column.Index` carries.
                        column.index = marker.index as i64;
                    }
                    return Some(column);
                }
                // Rule 6 / the collision note: an undecodable-to-a-column
                // marker falls through to ordinary name resolution.
            }
        }
        // Go `getExpressionRewriter`: a join with a `FullSchema` resolves
        // against its full names, whose `Redundant` marks settle a common
        // `USING`/`NATURAL` column even when the output kept both copies (the
        // multi-table UPDATE/DELETE merged schema).
        let full = self
            .full_names
            .filter(|full| full.len() == self.names.len());
        let full_hit = full.and_then(|full| {
            let index = match self.find_field_name(full, path, true) {
                Some(index) => index,
                None => {
                    self.record_ambiguity(Some(full), path);
                    return None;
                }
            };
            Some((self.full_schema?, index))
        });
        let (schema, index) = if let Some(hit) = full_hit {
            hit
        } else if let Some(index) = self.find_field_name(self.names, path, full.is_none()) {
            (self.schema, index)
        } else {
            self.record_ambiguity(Some(self.names), path);
            let full_names = self.full_names?;
            let index = match self.find_field_name(full_names, path, false) {
                Some(index) => index,
                None => {
                    self.record_ambiguity(Some(full_names), path);
                    return None;
                }
            };
            (self.full_schema?, index)
        };
        let mut column = schema.columns.get(index)?.clone();
        column.index = index as i64;
        Some(column)
    }

    fn resolve_expression(&self, path: &[tidb_ast::Name]) -> Option<Expression> {
        if let [name] = path {
            if let Some(marker) = PlanMarker::decode(name) {
                if marker.kind == MarkerKind::Constant {
                    return self
                        .marker_constants
                        .and_then(|constants| constants.get(marker.index))
                        .cloned();
                }
                // Go `correlatedAggMapper`: an aggregate the enclosing block
                // evaluates reads as its output column, correlated.
                if marker.kind == MarkerKind::CorrelatedAgg {
                    return self
                        .correlated_agg_columns
                        .get(marker.index)
                        .cloned()
                        .map(Expression::CorrelatedColumn);
                }
            }
        }
        if let Some(column) = self.resolve_column(path) {
            return Some(Expression::Column(column));
        }
        for (schema, names) in self.outer_schemas.iter().zip(self.outer_names).rev() {
            let Some(index) = find_field_name(names, path) else {
                self.record_ambiguity(Some(names), path);
                continue;
            };
            let Some(mut column) = schema.columns.get(index).cloned() else {
                continue;
            };
            column.index = index as i64;
            return Some(Expression::CorrelatedColumn(
                tidb_expr::column::CorrelatedColumn::new(column),
            ));
        }
        None
    }

    fn time_zone(&self) -> SessionTimeZone {
        self.time_zone.clone()
    }

    /// The statement's SQL mode, which Go's `builtinDateLiteralSig` reads
    /// (`DATE '0-0-0'` is legal without NO_ZERO_DATE).
    fn date_modes(&self) -> tidb_datatype::DateModes {
        self.warning_context
            .map_or(tidb_datatype::DateModes::TIDB_DEFAULT_SQL_MODE, |context| {
                context.date_modes()
            })
    }

    fn current_database(&self) -> Option<String> {
        self.warning_context
            .and_then(tidb_exprctx::Columns::current_database)
    }
}

impl<'a, S: TableSource, C: Columns> PlanBuilder<'a, S, C> {
    /// Go `NewPlanBuilder().Init(sctx, is, processor)` (`planbuilder.go:520`),
    /// over this crate's seams.
    #[must_use]
    pub fn new(
        source: &'a S,
        ctx: &'a C,
        plan_ids: &'a PlanIdAllocator,
        column_ids: &'a ColumnIdAllocator,
        time_zone: SessionTimeZone,
    ) -> Self {
        Self {
            source,
            ctx,
            plan_ids,
            column_ids,
            time_zone,
            resolve_ctx: tidb_model::GoShared::new(tidb_resolve::Context::new()),
            opt_flag: 0,
            rewriter_opt_flags: std::cell::Cell::new(0),
            partition_processor_enabled: true,
            dynamic_prune_fallback: None,
            advanced_join_hint: tidb_vardef::defaults::DEF_TIDB_OPT_ADVANCED_JOIN_HINT,
            select_block_as_names: std::sync::Arc::default(),
            allow_build_cast_array: std::cell::Cell::new(false),
            is_sampling: false,
            cur_clause: ClauseCode::Unknow,
            rewriting_over_union_all: std::cell::Cell::new(false),
            qb_offset: Vec::new(),
            next_qb_offset: 0,
            qb_hint_handler: None,
            qb_hint_state: None,
            outer_schemas: Vec::new(),
            outer_names: Vec::new(),
            lateral_outer_count: 0,
            building_lateral_subquery: false,
            outer_ctes: Vec::new(),
            outer_block_expand: Vec::new(),
            current_block_expand: None,
            window_specs: BTreeMap::new(),
            enable_pipelined_window_exec: true,
            enable_full_outer_join: false,
            enable_cascades_planner: false,
            in_straight_join: false,
            handle_helper: HandleColHelper::new(),
            subquery_evaluator: None,
            resolve_names_only: false,
            session_ctx: None,
            mpp_warning_sink: None,
            tiflash_engine_removed_due_to_strict_sql_mode: false,
            default_evaluator: None,
            insert_default_evaluator: None,
            values_scope: None,
            subquery_constants: Vec::new(),
            all_names: Vec::new(),
            proj_name_index: None,
            correlated_agg_columns: Vec::new(),
            building_cte: false,
            building_set_opr_operands: 0,
            building_result_set_node: false,
            masking_policy_tables: hashbrown::HashMap::new(),
            masking_sources: None,
            preserve_masking_dependencies: std::cell::Cell::new(false),
            mask_scalar_subquery_value: 0,
            scalar_subquery_clause: None,
            masking_source_plans: hashbrown::HashSet::new(),
            pending_state_writes: std::cell::RefCell::new(Vec::new()),
            masking_outer_plans: Vec::new(),
            compared_subquery: false,
            is_cte: false,
            building_recursive_part_for_cte: false,
            name_map_cte: BTreeSet::new(),
            alloc_id_for_cte_storage: 0,
            building_view_stack: BTreeSet::new(),
            table_mode_check_tables: Vec::new(),
            found_rows_plan: None,
            building_found_rows: false,
            found_rows_stmt_ctx: None,
            visit_info: Vec::new(),
            sub_query_ctx: SubQueryCtx::NotHandlingSubquery,
            sub_query_hint_flags: 0,
            no_decorrelate: false,
            is_for_update_read: false,
            in_update_or_delete_stmt: false,
            in_delete_stmt: false,
            in_insert_stmt: false,
            dml_keep: None,
            update_commit_ts_refs: BTreeSet::new(),
            allocate_delete_root: false,
            dml_root: None,
            on_delete_root: None,
            delete_prune_has_fk: None,
            delete_col_pos: None,
            delete_multi: None,
            delete_tables: Vec::new(),
            update_tables: Vec::new(),
            update_assigns: Vec::new(),
            flags: RewriterSessionFlags::default(),
            hints: RewriterHints::default(),
            join_hints: std::sync::Arc::new(tidb_planner_util::misc::JoinHints::default()),
            plan_hints: None,
            index_merge_hints: Vec::new(),
            index_hints: Vec::new(),
            no_index_lookup_push_down_hints: Vec::new(),
            // Go's default `sql_mode` carries `ONLY_FULL_GROUP_BY`.
            only_full_group_by: true,
            enable_unsafe_substitute: false,
            oracle_mode: false,
            ignore_truncate_err_for_view_predicate_folding: false,
            new_only_full_group_by_check: false,
            // Go `DefTiDBRemoveOrderbyInSubquery = true`.
            remove_orderby_in_subquery: true,
            // Go `DefTiDBOptimizerUseInvisibleIndexes = false`.
            can_expand_ast: false,
            is_create_view: false,
            renaming_view_name: None,
            expanded_selects: BTreeMap::new(),
            expanded_correlated_aggs: BTreeMap::new(),
            in_explain_stmt: false,
            in_explain_analyze_stmt: false,
            explain_non_evaled_sub_query: false,
            view_depth: 0,
            parser_config: tidb_parser::ParserConfig::default(),
            tikv_in_isolation_read: true,
            tiflash_in_isolation_read: true,
            tidb_in_isolation_read: true,
            isolation_read_engines_value: "tikv,tiflash,tidb".to_owned(),
            index_lookup_push_down_session: Default::default(),
            enable_skew_distinct_agg: false,
            enable_force_inline_cte: false,
            skip_cte_consumer_counts: false,
            insert_target_schema: std::cell::OnceCell::new(),
            enable_mpp_shared_cte_execution: false,
        }
    }

    /// Go `getSelectOffset()` (`planbuilder.go:465`): the tail of `qbOffset`,
    /// or `-1`.
    #[must_use]
    pub fn select_offset(&self) -> i32 {
        self.qb_offset.last().copied().unwrap_or(-1)
    }

    /// Installs Go `SessionVars.IsolationReadEngines` for access-path and
    /// `READ_FROM_STORAGE` resolution.
    ///
    /// Go's `tidb_isolation_read_engines` can never be EMPTY: the sysvar
    /// validation rejects any value outside {tikv, tiflash, tidb}
    /// (`sysvar.go:370-386`) and the config default is the joined triple
    /// (`config.go:1304`). An empty string here therefore means the caller had
    /// no session variable to read at all (a bare `StmtContext::default()`),
    /// not a real setting — keep the builder's config default instead of
    /// blanking every access path.
    pub fn set_isolation_read_engines(&mut self, engines: &str) {
        if engines.is_empty() {
            return;
        }
        self.isolation_read_engines_value = engines.to_owned();
        self.tikv_in_isolation_read = engines
            .split(',')
            .any(|engine| engine.trim().eq_ignore_ascii_case("tikv"));
        self.tiflash_in_isolation_read = engines
            .split(',')
            .any(|engine| engine.trim().eq_ignore_ascii_case("tiflash"));
        self.tidb_in_isolation_read = engines
            .split(',')
            .any(|engine| engine.trim().eq_ignore_ascii_case("tidb"));
    }

    /// Installs Go's `EvalSubqueryFirstRow` function variable, which the
    /// executor package assigns at init because the planner cannot import it.
    ///
    /// Without a hook the `EvaluateSeparately` arms of
    /// [`Self::lower_scalar_subqueries`] are unsupported, exactly as Go is
    /// unsupported without `pkg/executor`.
    #[must_use]
    pub const fn with_subquery_evaluator(mut self, evaluator: SubqueryEvaluator<'a>) -> Self {
        self.subquery_evaluator = Some(evaluator);
        self
    }

    /// See [`Self::resolve_names_only`].
    #[must_use]
    pub const fn for_name_resolution(mut self) -> Self {
        self.resolve_names_only = true;
        self
    }

    /// Installs Go's `RaiseWarningWhenMPPEnforced` sink
    /// ([`Self::mpp_warning_sink`]).
    #[must_use]
    pub const fn with_mpp_warning_sink(
        mut self,
        sink: &'a dyn tidb_planner_core_operator_physicalop::enforce::MppWarningSink,
    ) -> Self {
        self.mpp_warning_sink = Some(sink);
        self
    }

    /// Go `Optimize`'s removal of TiFlash from the isolation read engines
    /// for a statement that is not read-only under a strict `sql_mode`.
    pub fn set_tiflash_engine_removed_due_to_strict_sql_mode(&mut self, removed: bool) {
        self.tiflash_engine_removed_due_to_strict_sql_mode = removed;
        if removed {
            self.tiflash_in_isolation_read = false;
        }
    }

    fn raise_mpp_warning(&self, message: &str) {
        if let Some(sink) = self.mpp_warning_sink {
            sink.raise_mpp_warning(message);
        }
    }

    /// Installs the session-side reach of Go's `PlanContext` the statement
    /// builders use ([`Self::session_ctx`]).
    #[must_use]
    pub const fn with_session_ctx(mut self, ctx: &'a dyn stmt_build::SessionPlanContext) -> Self {
        self.session_ctx = Some(ctx);
        self
    }

    /// Installs Go's `evalFieldDefaultValue` over the executor's catalog.
    #[must_use]
    pub const fn with_default_evaluator(mut self, evaluator: DefaultEvaluator<'a>) -> Self {
        self.default_evaluator = Some(evaluator);
        self
    }

    /// Installs the evaluator of an INSERT's own `DEFAULT`
    /// ([`Self::insert_default_evaluator`]).
    #[must_use]
    pub const fn with_insert_default_evaluator(mut self, evaluator: DefaultEvaluator<'a>) -> Self {
        self.insert_default_evaluator = Some(evaluator);
        self
    }

    /// Go `evalDefaultExprWithPlanCtx` (`expression_rewriter.go:3249`): the
    /// column a query's `DEFAULT(column)` names is looked up in `allNames`
    /// from the innermost block out (`select a from t1 where a > (select
    /// default(a) from t2)` reads `t2.a`), then in the rewrite's own `names`,
    /// and its table's default is read through the catalog hook.
    ///
    /// # Errors
    ///
    /// 1052 for an ambiguous name, 1054 for an unknown one, 1364 for a column
    /// that no base table owns (`select default(c) from (select a+1 as c from
    /// t) t0`), and the default's own evaluation error.
    fn eval_default_expr(
        &self,
        path: &[tidb_ast::Name],
        names: &[FieldName],
    ) -> Result<Expression, EvalError> {
        let ambiguous = |path: &[tidb_ast::Name]| {
            EvalError::Conversion(tidb_terror::TerrorError::registered(
                tidb_terror::TerrorClass::Expression,
                tidb_terror::TerrorCode::new(1052),
                format!("Column '{}' in field list is ambiguous", path.join(".")),
            ))
        };
        let mut found = None;
        for scope in self.all_names.iter().rev() {
            if field_name_ambiguity(scope, path).is_some() {
                return Err(ambiguous(path));
            }
            if let Some(index) = find_field_name(scope, path) {
                found = Some(&scope[index]);
                break;
            }
        }
        let name = match found {
            Some(name) => name,
            None => {
                if field_name_ambiguity(names, path).is_some() {
                    return Err(ambiguous(path));
                }
                match find_field_name(names, path) {
                    Some(index) => &names[index],
                    None => {
                        return Err(EvalError::UnknownColumnInClause(
                            path.last().map(ToString::to_string).unwrap_or_default(),
                            "field list",
                        ))
                    }
                }
            }
        };
        if name.names.original_table.original.is_empty() {
            // Go `table.ErrNoDefaultValue.GenWithStackByArgs(name.ColName)`:
            // a column some expression computed has no default.
            return Err(EvalError::Conversion(
                tidb_terror::TerrorError::registered(
                    tidb_terror::TerrorClass::Table,
                    tidb_terror::TerrorCode::new(1364),
                    format!(
                        "Field '{}' doesn't have a default value",
                        name.names.column.original
                    ),
                ),
            ));
        }
        let database = if name.names.database.original.is_empty() {
            self.source.current_database()
        } else {
            name.names.database.original.as_str()
        };
        let column = if name.names.original_column.original.is_empty() {
            &name.names.column.original
        } else {
            &name.names.original_column.original
        };
        let Some(evaluator) = self.default_evaluator else {
            return Err(EvalError::Unsupported(
                "Unsupported expr *ast.DefaultExpr when source table not provided",
            ));
        };
        evaluator(database, &name.names.original_table.original, column)
    }

    /// Go `GetOptFlag()` (`planbuilder.go:455`).
    #[must_use]
    pub fn get_opt_flag(&self) -> u64 {
        if self.is_sampling {
            0
        } else {
            self.opt_flag | self.rewriter_opt_flags.get()
        }
    }

    /// Moves the rewriter's flag bits into [`Self::opt_flag`], before a CTE
    /// build saves or claims the current flags.
    pub fn absorb_rewriter_opt_flags(&mut self) {
        self.opt_flag |= self.rewriter_opt_flags.take();
    }

    /// Go's `b.optFlag |= rule.FlagXxx`, which every clause builder does.
    pub const fn add_opt_flag(&mut self, flag: u64) {
        self.opt_flag |= flag;
    }

    /// Applies the session's partition-pruning mode before access paths are
    /// enumerated. Global indexes remain available in dynamic mode, as in Go.
    pub const fn set_partition_processor_enabled(&mut self, enabled: bool) {
        self.partition_processor_enabled = enabled;
    }

    /// Installs Go's dynamic-prune fallback check for partitioned tables
    /// ([`Self::dynamic_prune_fallback`]).
    pub fn set_dynamic_prune_fallback(&mut self, fallback: &'a dyn Fn(i64, &str) -> bool) {
        self.dynamic_prune_fallback = Some(fallback);
    }

    /// Go `optimize`'s `ast.Walk(node, hintProcessor)` before the build: the
    /// walk stamps every SelectStmt's `QueryBlockOffset` in Go's visit order
    /// (the select list before FROM). The query root then builds from the
    /// stamped copy, as Go builds from the stamped AST; `None` when an
    /// enclosing build already owns the hints.
    fn begin_hint_build(
        &mut self,
        query: impl FnOnce() -> tidb_ast::QueryStmt,
    ) -> Option<tidb_ast::QueryStmt> {
        if self.qb_hint_handler.is_some() {
            return None;
        }
        // The one copy the stamping needs, made only when it runs.
        let mut query = query();
        let mut handler = tidb_hint::QBHintHandler::build_query(&mut query);
        for warning in handler.take_warnings() {
            self.ctx.append_sql_warn(tidb_context::SqlWarn::from_error(
            tidb_context::WarningLevel::Warning,
            warning.code,
            warning.message.clone(),
            warning.identity,
        ));
        }
        self.qb_hint_state = Some(handler.new_build_state());
        self.qb_hint_handler = Some(handler);
        Some(query)
    }

    fn end_hint_build(&mut self) {
        self.flush_hint_build_warnings();
        self.qb_hint_handler = None;
        self.qb_hint_state = None;
    }

    fn flush_hint_build_warnings(&mut self) {
        if let (Some(handler), Some(state)) =
            (self.qb_hint_handler.as_mut(), self.qb_hint_state.as_ref())
        {
            for warning in handler.handle_unused_view_hints(state) {
                self.ctx.append_warning(1815, &warning);
            }
            for warning in handler.take_warnings() {
                self.ctx.append_sql_warn(tidb_context::SqlWarn::from_error(
            tidb_context::WarningLevel::Warning,
            warning.code,
            warning.message.clone(),
            warning.identity,
        ));
            }
        }
    }

    fn push_query_block_hints(&mut self, select: &SelectStmt) -> QueryBlockHintFrame {
        let select_offset = self.select_offset();
        let current_table_hints = {
            let handler = self
                .qb_hint_handler
                .as_mut()
                .expect("hint handler is initialized at the query root");
            let state = self
                .qb_hint_state
                .as_mut()
                .expect("hint state is initialized at the query root");
            handler.current_select_hints(&select.hints, select_offset, state)
        };
        let straight_join_order = select.straight_join
            || current_table_hints
                .iter()
                .any(|hint| hint.lower_name() == "straight_join");
        let (parsed_plan_hints, subquery_hint_flags, hint_warnings) =
            tidb_hint::parse_plan_hints(
                &current_table_hints,
                select_offset,
                self.source.current_database(),
                self.qb_hint_handler
                    .as_ref()
                    .expect("hint handler is initialized at the query root"),
                straight_join_order,
                self.sub_query_ctx == SubQueryCtx::In,
                self.sub_query_ctx == SubQueryCtx::Exists,
                self.sub_query_ctx == SubQueryCtx::NotHandlingSubquery,
            );
        for warning in hint_warnings {
            self.ctx.append_sql_warn(tidb_context::SqlWarn::from_error(
            tidb_context::WarningLevel::Warning,
            warning.code,
            warning.message.clone(),
            warning.identity,
        ));
        }
        self.sub_query_hint_flags |= subquery_hint_flags;
        // Go resolves conflicting aggregation hints only when the aggregate
        // is physicalized (`LogicalAggregation.ResetHintIfConflicted`).
        let current_hints = RewriterHints::from_plan_hints(&parsed_plan_hints);
        let current_plan_hints = std::sync::Arc::new(tidb_goruntime::sync::RwLock::new(parsed_plan_hints));
        let current_join_hints = std::sync::Arc::new(tidb_planner_util::misc::JoinHints::from_plan_hints(
            std::sync::Arc::clone(&current_plan_hints),
            select_offset,
            self.source.current_database(),
            self.advanced_join_hint,
            std::sync::Arc::clone(&self.select_block_as_names),
        ));
        let current_index_merge_hints =
            index_merge_hints_from_plan(&current_plan_hints.read().unwrap());
        let (current_index_hints, current_no_lookup_hints) =
            index_hints_from_plan(&current_plan_hints.read().unwrap());

        let frame = QueryBlockHintFrame {
            hints: std::mem::replace(&mut self.hints, current_hints),
            join_hints: std::mem::replace(&mut self.join_hints, current_join_hints),
            plan_hints: self.plan_hints.replace(current_plan_hints),
            index_merge_hints: std::mem::replace(
                &mut self.index_merge_hints,
                current_index_merge_hints,
            ),
            index_hints: std::mem::replace(&mut self.index_hints, current_index_hints),
            no_index_lookup_push_down_hints: std::mem::replace(
                &mut self.no_index_lookup_push_down_hints,
                current_no_lookup_hints,
            ),
            in_straight_join: self.in_straight_join,
        };
        if self
            .plan_hints
            .as_ref()
            .is_some_and(|hints| hints.read().unwrap().straight_join_order)
            || select.straight_join
        {
            self.in_straight_join = true;
        }
        frame
    }

    fn pop_query_block_hints(&mut self, frame: QueryBlockHintFrame) {
        if let Some(plan) = &self.plan_hints {
            let mut plan = plan.write().unwrap();
            for (canonical, applied) in plan.index_hint_list.iter_mut().zip(&self.index_hints) {
                canonical.matched = applied.matched;
            }
            for (canonical, applied) in plan
                .index_merge_hint_list
                .iter_mut()
                .zip(&self.index_merge_hints)
            {
                canonical.matched = applied.matched;
            }
            for (canonical, applied) in plan
                .no_index_lookup_pushdown
                .iter_mut()
                .zip(&self.no_index_lookup_push_down_hints)
            {
                canonical.matched = applied.matched;
            }
            for warning in tidb_hint::collect_unmatched_hint_warnings(&plan) {
                self.ctx.append_warning(1815, &warning);
            }
        }
        self.hints = frame.hints;
        self.join_hints = frame.join_hints;
        self.plan_hints = frame.plan_hints;
        self.index_merge_hints = frame.index_merge_hints;
        self.index_hints = frame.index_hints;
        self.no_index_lookup_push_down_hints = frame.no_index_lookup_push_down_hints;
        self.in_straight_join = frame.in_straight_join;
    }

    fn base(&self, tp: &str) -> BaseLogicalPlan {
        BaseLogicalPlan::new(self.plan_ids, tp, self.select_offset())
    }

    /// The rewriter environment this builder hands
    /// [`crate::expression_rewriter`], which is what makes that module
    /// callable from here UNCHANGED.
    #[must_use]
    pub fn rewriter_env(&self) -> RewriterEnv<'_, C> {
        RewriterEnv {
            ctx: self.ctx,
            plan_ids: self.plan_ids,
            column_ids: self.column_ids,
            select_offset: self.select_offset(),
            flags: self.flags,
            hints: self.hints,
            join_hints: std::sync::Arc::clone(&self.join_hints),
            opt_flags: &self.rewriter_opt_flags,
        }
    }

    /// Go `b.buildSubquery`'s `exprRewriterPlanCtx` fill-in: the outer scopes
    /// and the current clause, which is what makes a reference correlated.
    #[must_use]
    pub fn rewriter_plan_ctx(&self) -> ExprRewriterPlanCtx {
        ExprRewriterPlanCtx {
            cur_clause: self.cur_clause,
            outer_schemas: self.outer_schemas.clone(),
            outer_names: self.outer_names.clone(),
            // Go `inUpdateStmt || inDeleteStmt`.
            in_dml_stmt: self.in_update_or_delete_stmt,
        }
    }

    /// A plan-aware [`ExpressionRewriter`] positioned at this builder's
    /// scopes. The subquery handlers hang off the returned value.
    #[must_use]
    pub fn expression_rewriter(&self) -> ExpressionRewriter<'_, C> {
        let mut rewriter = ExpressionRewriter::new(self.rewriter_env());
        rewriter.plan_ctx = self.rewriter_plan_ctx();
        rewriter
    }

    /// Rule 5 of the marker spec: clause rewriting runs over a clone the
    /// builder owns, so the caller's AST is never mutated and the build is
    /// repeatable.
    #[must_use]
    pub fn clause_scratch(expr: &Expr) -> Expr {
        expr.clone()
    }

    /// Go `b.rewrite(ctx, expr, p, mapper, asScalar)` for scalar expressions.
    /// Plan-carrying subqueries are dispatched separately by
    /// [`Self::lower_filter_subquery`] and [`Self::lower_scalar_subqueries`].
    ///
    /// # Errors
    ///
    /// The expression builder's error, or an unresolved column.
    pub fn rewrite_scalar(
        &self,
        expr: &Expr,
        schema: &Schema,
        names: &[FieldName],
        markers: &BTreeMap<MarkerKind, Vec<Column>>,
    ) -> Result<Expression, PlanError> {
        self.rewrite_scalar_with_scope(expr, schema, names, None, None, markers)
    }

    /// `rewrite_scalar` with the current plan's optional `FullSchema` pair,
    /// as a whole clause expression: Go `rewriteExprNode` refuses a row there.
    /// A coalesced `USING`/`NATURAL` join keeps its redundant columns only in
    /// that pair, so qualified references such as `t2.a` must be resolved
    /// against it while `*` and unqualified names continue to use `schema`.
    pub fn rewrite_scalar_with_plan(
        &self,
        expr: &Expr,
        plan: &LogicalPlan,
        markers: &BTreeMap<MarkerKind, Vec<Column>>,
    ) -> Result<Expression, PlanError> {
        // The plan's own names, not a copy: the projection name index covers
        // only the slice it was built over.
        let empty;
        let schema = match plan.schema() {
            Some(schema) => schema,
            None => {
                empty = Schema::default();
                &empty
            }
        };
        let names = plan.output_names();
        let full = from::find_join_full_schema(plan);
        let (full_schema, full_names) = full
            .map(|(schema, names)| (Some(schema), Some(names)))
            .unwrap_or((None, None));
        let over_union_all = self
            .rewriting_over_union_all
            .replace(matches!(plan, LogicalPlan::UnionAll(_)));
        let rewritten = self.rewrite_scalar_with_scope(
            expr,
            schema,
            names,
            full_schema,
            full_names,
            markers,
        );
        self.rewriting_over_union_all.set(over_union_all);
        let rewritten = rewritten?;
        check_not_multi_column_row(&rewritten)?;
        Ok(rewritten)
    }

    /// Go `ftsNativeViable` for one matched column: its table has an
    /// available TiFlash replica and a public FULLTEXT index on the column.
    fn fts_native_viable_column(&self, names: &[FieldName], path: &[tidb_ast::Name]) -> bool {
        let Some(name) = find_field_name(names, path).and_then(|index| names.get(index)) else {
            return false;
        };
        let name = &name.names;
        let or_else = |first: &'_ str, second: &'_ str| -> String {
            if first.is_empty() { second } else { first }.to_owned()
        };
        let table = or_else(&name.original_table.lower, &name.table.lower);
        if table.is_empty() {
            return false;
        }
        let db = or_else(&name.database.lower, self.source.current_database());
        let Some(info) = self
            .source
            .find_table(&db, &table)
            .and_then(|table| table.table_info.as_ref())
        else {
            return false;
        };
        let info = info.read();
        let replicated = info.tiflash_replica.as_ref().is_some_and(|replica| {
            let replica = replica.read();
            replica.available && replica.count != 0
        });
        let column = or_else(&name.original_column.lower, &name.column.lower);
        // Go `tableHasPublicFTSIndexOnColumn`.
        replicated
            && info.indices.iter_deref().any(|index| {
                let index = index.read();
                index.full_text_info.is_some()
                    && index.is_public()
                    && index.find_column_by_name(&column).is_some()
            })
    }

    fn rewrite_scalar_with_scope(
        &self,
        expr: &Expr,
        schema: &Schema,
        names: &[FieldName],
        full_schema: Option<&Schema>,
        full_names: Option<&[FieldName]>,
        markers: &BTreeMap<MarkerKind, Vec<Column>>,
    ) -> Result<Expression, PlanError> {
        let mut resolver = PlanScopeResolver::with_outer_scopes(
            schema,
            names,
            markers,
            &self.outer_schemas,
            &self.outer_names,
            self.time_zone.clone(),
        )
        .with_connection_charset_info(self.ctx.connection_charset_info())
        .with_marker_constants(&self.subquery_constants)
        .with_correlated_agg_columns(&self.correlated_agg_columns)
        .with_like_default_escape(self.ctx.like_default_escape())
        .with_no_unsigned_subtraction(self.ctx.no_unsigned_subtraction())
        .with_div_precision_increment(self.ctx.div_precision_increment())
        .with_clause_message(self.cur_clause.message())
        .with_over_union_all(self.rewriting_over_union_all.get())
        .with_allow_build_cast_array(self.allow_build_cast_array.get())
        .with_warning_context(self.ctx)
        .with_field_name_index(self.proj_name_index.as_ref())
        .with_masking_sources(
            self.masking_sources
                .as_ref()
                .filter(|_| self.preserve_masking_dependencies.get()),
        )
        .with_state_writes(&self.pending_state_writes);
        resolver.block_expand = self.current_block_expand.as_ref();
        let default_lookup = |path: &[tidb_ast::Name]| self.eval_default_expr(path, names);
        let mut resolver = resolver.with_default_lookup(&default_lookup);
        let mut direct = Vec::new();
        if matches!(
            self.cur_clause,
            ClauseCode::Where | ClauseCode::Having | ClauseCode::On
        ) {
            direct_match_nodes(expr, &mut direct);
        }
        let native_viable_column = |path: &[tidb_ast::Name]| self.fts_native_viable_column(names, path);
        resolver.match_against_scope = Some(MatchAgainstScope {
            direct,
            native_viable_column: &native_viable_column,
        });
        let resolver = match &self.values_scope {
            Some((target_len, schema, names)) => {
                resolver.with_values_scope(*target_len, schema, names)
            }
            None => resolver,
        };
        let resolver = match (full_schema, full_names) {
            (Some(schema), Some(names)) => resolver.with_full_scope(schema, names),
            _ => resolver,
        };
        // Valid window calls have already become output-column markers.
        // The walker stops at subqueries, whose window maps belong to their
        // own query block (Go expression_rewriter.go's windowMap lookup).
        let mut unresolved = expr.clone();
        let mut window_error = None;
        aggregation::visit_exprs(&mut unresolved, &mut |node| {
            if let Expr::Window { name, .. } = node {
                if window_error.is_none() {
                    window_error = Some(PlanError::from(
                        tidb_plannererrors::ERR_WINDOW_INVALID_WINDOW_FUNC_USE
                            .gen_with_stack_by_args(&[(name).to_ascii_lowercase().into()]),
                    ));
                }
                return true;
            }
            false
        });
        if let Some(error) = window_error {
            return Err(error);
        }
        // Go raises `FindFieldName`'s errNonUniq (1052) the moment a rewrite
        // hits an ambiguous column; the Option-only resolve contract instead
        // falls through to the 1054 miss, so swap it back when the resolver
        // recorded this very column as ambiguous.
        let mut rewritten = match rewrite_expr_resolved(expr, &resolver) {
            Ok(rewritten) => Ok(rewritten),
            Err(EvalError::UnknownColumnInClause(column, _))
                if resolver.ambiguous_column.borrow().as_deref() == Some(column.as_str()) =>
            {
                Err(PlanError::from(
                    tidb_plannererrors::ERR_AMBIGUOUS
                        .gen_with_stack_by_args(&[column.into(), "field list".into()]),
                ))
            }
            Err(error) => Err(PlanError::from(error)),
        }?;
        // The resolver's structural pass intentionally preserves warning-
        // producing casts while it has only a zone-only no-column context.
        // Go's `NewFunction` still folds those closed casts with the live
        // statement context, so warnings from constants such as `'abc' + 1`
        // and `1 / 0` belong to this construction boundary, not execution.
        // The boundary's warning reset clears the live list after planning,
        // so the fold's diagnostics RE-HOME into the thread stash, which the
        // record-set drains after execution.
        let fold_bookmark = self.ctx.warning_count();
        tidb_expr::fold_constant_in_mode(
            &mut rewritten,
            self.ctx,
            tidb_expr::ConstantFoldMode::Normal,
        );
        tidb_expr::constant_fold::move_live_warnings_to_stash(self.ctx, fold_bookmark);
        Ok(rewritten)
    }

    /// Go's `handleScalarSubquery` / `handleExistSubquery` tail
    /// (`expression_rewriter.go:1601` / `:1226`): hand the uncorrelated child
    /// to the executor's [`SubqueryEvaluator`], then fold the evaluated first
    /// row into the expression Go pushes on `ctxStack`.
    ///
    /// A scalar subquery becomes one `Constant` per output column, each
    /// carrying its `ScalarQueryCol` id; a multi-column one is wrapped in Go's
    /// `ast.RowFunc`. `EXISTS` becomes the plain 1/0 Go computes from whether
    /// the row exists, with no `SubqueryRefID`.
    ///
    /// Under plain `EXPLAIN` with `tidb_opt_enable_non_eval_scalar_subquery`
    /// (`expression_rewriter.go:1204` / `:1567`) the child is registered but
    /// not run, and [`ScalarSubQueryExpr`](tidb_expr::expression::ScalarSubQueryExpr)
    /// placeholders take the constants' place.
    fn evaluate_subquery(
        &self,
        inner: &LogicalPlan,
        kind: SubqueryKind,
        negated: bool,
    ) -> Result<Expression, PlanError> {
        let Some(evaluator) = self.subquery_evaluator else {
            if self.resolve_names_only {
                return Ok(match (kind, inner.schema()) {
                    (SubqueryKind::Scalar, Some(schema)) if schema.len() == 1 => {
                        Expression::Constant(Constant::new(
                            tidb_datatype::Datum::Null,
                            (schema.columns[0].ret_type.clone().unwrap_or_else(|| {
                                tidb_datatype::SharedFieldType::new(tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Null))
                            })).into_inner(),
                        ))
                    }
                    _ => Expression::Constant(Constant::new(
                        tidb_datatype::Datum::Int(0),
                        tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
                    )),
                });
            }
            return Err(PlanError::internal(
                "uncorrelated subquery evaluation requires the executor hook",
            ));
        };
        // Go `popExistsSubPlan` replaces an EXISTS over an ungrouped
        // aggregate with `LogicalTableDual{RowCount: 1}`, which carries no
        // schema at all; only the row's existence is read from it.
        let schema = match (inner.schema(), kind) {
            (Some(schema), _) => schema.clone(),
            (None, SubqueryKind::Exists) => Schema::default(),
            (None, _) => {
                return Err(PlanError::internal("uncorrelated subquery has no schema"));
            }
        };
        let non_evaled = self.in_explain_stmt
            && !self.in_explain_analyze_stmt
            && self.explain_non_evaled_sub_query;
        let evaluated = evaluator(inner, kind, self.get_opt_flag(), !non_evaled)?;
        if non_evaled {
            return self.non_evaled_subquery(&schema, kind, negated, evaluated);
        }
        // EXISTS only consumes has_row. Optimization can prune the child’s
        // output columns before the evaluator allocates their IDs.
        if kind == SubqueryKind::Scalar && evaluated.column_ids.len() != schema.len() {
            return Err(PlanError::internal(
                "uncorrelated subquery allocated the wrong number of output columns",
            ));
        }
        match kind {
            SubqueryKind::Exists => {
                // Go `(row != nil && !v.Not) || (row == nil && v.Not)`.
                let value = i64::from(evaluated.has_row != negated);
                Ok(Expression::Constant(Constant::new(
                    tidb_datatype::Datum::Int(value),
                    tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
                )))
            }
            SubqueryKind::Scalar => {
                if evaluated.row.len() != evaluated.column_ids.len() {
                    return Err(PlanError::internal(
                        "uncorrelated scalar subquery returned the wrong column count",
                    ));
                }
                let mut constants = Vec::with_capacity(evaluated.row.len());
                for ((id, value), column) in evaluated
                    .column_ids
                    .into_iter()
                    .zip(evaluated.row)
                    .zip(schema.columns.iter())
                {
                    let mut constant = Constant::new(
                        value,
                        (column.ret_type.clone().unwrap_or_else(|| {
                            tidb_datatype::SharedFieldType::new(tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong))
                        })).into_inner(),
                    );
                    constant.subquery_ref_id = id;
                    // Go `constant.SetCoercibility(np.Schema().Columns[i].Coercibility())`:
                    // `t.a = (SELECT a COLLATE utf8mb4_general_ci ...)` keeps
                    // the subquery column's EXPLICIT collation.
                    constant.collation.set_coercibility(
                        tidb_expr::collation_derive::coercibility_of(&Expression::Column(
                            column.clone(),
                        )),
                    );
                    constants.push(Expression::Constant(constant));
                }
                if constants.len() == 1 {
                    return Ok(constants.pop().expect("one scalar constant"));
                }
                let ret_type = constants
                    .first()
                    .and_then(|constant| constant.static_type().cloned())
                    .unwrap_or_else(|| {
                        tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Tiny)
                    });
                let rewriter = self.expression_rewriter();
                rewriter
                    .new_function("row", ret_type, constants)
                    .map_err(Into::into)
            }
        }
    }

    /// Go's non-eval tails of `handleExistSubquery` / `handleScalarSubquery`:
    /// a `ScalarSubQueryExpr` per output column, typed and collated like the
    /// child's column. `EXISTS` reads the child's FIRST column's type, `NOT
    /// EXISTS` wraps it in `UnaryNot`; several scalar columns become a
    /// `RowFunc`.
    fn non_evaled_subquery(
        &self,
        schema: &Schema,
        kind: SubqueryKind,
        negated: bool,
        evaluated: EvaluatedSubquery,
    ) -> Result<Expression, PlanError> {
        let placeholder = |id: i64, column: &tidb_expr::column::Column| {
            let subquery = tidb_expr::expression::ScalarSubQueryExpr::new(
                id,
                std::sync::Arc::clone(&evaluated.eval_ctx),
                (column.ret_type.clone().unwrap_or_else(|| {
                    tidb_datatype::SharedFieldType::new(tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong))
                })).into_inner(),
            );
            subquery.constant.collation.set_coercibility(
                tidb_expr::collation_derive::coercibility_of(&Expression::Column(column.clone())),
            );
            Expression::ScalarSubQuery(Box::new(subquery))
        };
        match kind {
            SubqueryKind::Exists => {
                // Go reads `np.Schema().Columns[0]`, which panics on the
                // schema-less dual `popExistsSubPlan` leaves.
                let (Some(column), [id]) = (schema.columns.first(), evaluated.column_ids.as_slice())
                else {
                    return Err(PlanError::internal(format!(
                        "runtime error: index out of range [0] with length {}",
                        schema.len()
                    )));
                };
                let subquery = placeholder(*id, column);
                if !negated {
                    return Ok(subquery);
                }
                self.expression_rewriter()
                    .new_function_internal(
                        "not",
                        tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Tiny),
                        vec![subquery],
                    )
                    .map_err(Into::into)
            }
            SubqueryKind::Scalar => {
                if evaluated.column_ids.len() != schema.len() {
                    return Err(PlanError::internal(
                        "uncorrelated subquery allocated the wrong number of output columns",
                    ));
                }
                let mut placeholders = evaluated
                    .column_ids
                    .iter()
                    .zip(schema.columns.iter())
                    .map(|(id, column)| placeholder(*id, column))
                    .collect::<Vec<_>>();
                if placeholders.len() == 1 {
                    return Ok(placeholders.pop().expect("one placeholder"));
                }
                let ret_type = placeholders
                    .first()
                    .and_then(|placeholder| placeholder.static_type().cloned())
                    .unwrap_or_else(|| {
                        tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Tiny)
                    });
                self.expression_rewriter()
                    .new_function("row", ret_type, placeholders)
                    .map_err(Into::into)
            }
        }
    }

    /// Go `expressionRewriter.buildSubquery` plus
    /// `handleScalarSubquery`, integrated into the SELECT builder. Each
    /// scalar subquery is planned with the current plan as its enclosing
    /// scope, replaced by the Apply output column, and the resulting logical
    /// Apply becomes the next expression sibling's input.
    fn lower_scalar_subqueries(
        &mut self,
        plan: LogicalPlan,
        expr: &mut Expr,
    ) -> Result<(LogicalPlan, bool), PlanError> {
        struct Lowerer<'builder, 'plan, S: TableSource, C: Columns> {
            builder: &'builder mut PlanBuilder<'plan, S, C>,
            plan: Option<LogicalPlan>,
            error: Option<PlanError>,
            changed: bool,
            /// Go `er.astNodeStack`, reduced to whether each expression on
            /// the way down is a parenthesis or an `AND`/`OR` (`.0`), and
            /// whether it keeps its argument in observable state (`.1`, Go
            /// `enterMaskingStateWrite`).
            connectives: Vec<(bool, bool)>,
        }

        impl<S: TableSource, C: Columns> tidb_ast::Visitor for Lowerer<'_, '_, S, C> {
            fn enter(&mut self, node: &mut dyn std::any::Any) -> bool {
                if self.error.is_some() {
                    return true;
                }
                let Some(expr) = node.downcast_mut::<Expr>() else {
                    return false;
                };
                let connective = matches!(
                    expr,
                    Expr::Paren(_) | Expr::Binary(tidb_ast::BinaryOp::LogicAnd | tidb_ast::BinaryOp::LogicOr, ..)
                );
                // Go `enterMaskingStateWrite`: "A scalar subquery in the
                // argument is a stored value and masks its own result, as in
                // SET and DO."
                let state_write = match expr {
                    Expr::Assign { .. } => true,
                    Expr::Func { name, args, .. } => {
                        !args.is_empty()
                            && crate::expression_rewriter::leave::masking_state_write_func_args(name).is_some()
                    }
                    _ => false,
                };
                if state_write {
                    self.builder.mask_scalar_subquery_value += 1;
                }
                self.connectives.push((connective, state_write));
                // Go's `expressionRewriter` lowers a direct subquery, a
                // quantified comparison, an IN, and an EXISTS into an Apply or
                // semi-join. A SELECT field reaches all four here; the filter
                // clauses use [`PlanBuilder::lower_filter_subquery`].
                enum Form {
                    Scalar,
                    Compare {
                        op: tidb_ast::BinaryOp,
                        left: Box<Expr>,
                        all: bool,
                    },
                    In {
                        left: Box<Expr>,
                        not: bool,
                    },
                    Exists {
                        not: bool,
                    },
                }
                // Go's two outcomes for a handled subquery: the Apply-bearing
                // plan with its result column on `ctxStack`, or the folded
                // constant Go pushes instead when it evaluates the child
                // itself. The outer plan is carried in both.
                enum Lowered {
                    Applied(LogicalPlan),
                    Evaluated {
                        outer: LogicalPlan,
                        value: Expression,
                    },
                }
                let (query, form) = match expr {
                    Expr::Subquery(query) => ((**query).clone(), Form::Scalar),
                    Expr::CompareSubquery {
                        op,
                        left,
                        all,
                        subquery,
                    } => (
                        (**subquery).clone(),
                        Form::Compare {
                            op: *op,
                            left: left.clone(),
                            all: *all,
                        },
                    ),
                    Expr::InSubquery {
                        expr,
                        subquery,
                        not,
                    } => (
                        (**subquery).clone(),
                        Form::In {
                            left: expr.clone(),
                            not: *not,
                        },
                    ),
                    Expr::Exists { subquery, not } => {
                        ((**subquery).clone(), Form::Exists { not: *not })
                    }
                    _ => return false,
                };
                let Some(mut outer) = self.plan.take() else {
                    self.error = Some(PlanError::internal("subquery lowering lost its outer plan"));
                    return true;
                };
                // The comparison/IN handlers take their left operand already
                // rewritten, so build it before the rewriter borrows the
                // builder. Go visits that operand with the same rewriter
                // first, so a subquery inside it is lowered against the
                // enclosing plan before the quantified one
                // (`(select c1 from t2 limit 1) = any (select c1 from t1)`).
                let rewritten_left = match &form {
                    Form::Compare { left, .. } | Form::In { left, .. } => {
                        let mut left = (**left).clone();
                        match self.builder.lower_scalar_subqueries(outer, &mut left) {
                            Ok((lowered, _)) => outer = lowered,
                            Err(error) => {
                                self.error = Some(error);
                                return true;
                            }
                        }
                        let (schema, names) = snapshot_schema_and_names(&outer);
                        let mut markers = BTreeMap::new();
                        markers.insert(MarkerKind::Column, schema.columns.clone());
                        match self
                            .builder
                            .rewrite_scalar(&left, &schema, &names, &markers)
                        {
                            Ok(left) => Some(left),
                            Err(error) => {
                                self.error = Some(error);
                                return true;
                            }
                        }
                    }
                    Form::Scalar | Form::Exists { .. } => None,
                };
                let subquery_ctx = match &form {
                    Form::Scalar => SubQueryCtx::Scalar,
                    Form::Compare { .. } => SubQueryCtx::Compare,
                    Form::In { .. } => SubQueryCtx::In,
                    Form::Exists { .. } => SubQueryCtx::Exists,
                };
                let (inner, hint_flags) =
                    match self
                        .builder
                        .build_expression_subquery(&outer, &query, subquery_ctx)
                    {
                        Ok((inner, hint_flags)) => (inner, hint_flags),
                        Err(error) => {
                            self.error = Some(error);
                            return true;
                        }
                    };
                // Go `handleScalarSubquery` / `maskSubqueryResult`.
                let masked = match &form {
                    Form::Scalar => self.builder.mask_scalar_subquery(inner, &outer),
                    Form::Compare { .. } | Form::In { .. } => self.builder.mask_subquery_result(inner, &outer),
                    Form::Exists { .. } => Ok(inner),
                };
                let inner = match masked {
                    Ok(inner) => inner,
                    Err(error) => {
                        self.error = Some(error);
                        return true;
                    }
                };
                let mut rewriter = self.builder.expression_rewriter();
                rewriter.as_scalar = true;
                let lowered = match form {
                    Form::Scalar => {
                        match rewriter.handle_scalar_subquery(outer, inner, hint_flags) {
                            Ok(ScalarSubqueryOutcome::Applied(plan)) => Lowered::Applied(plan),
                            Ok(ScalarSubqueryOutcome::EvaluateSeparately { outer, inner }) => {
                                match self.builder.evaluate_subquery(
                                    &inner,
                                    SubqueryKind::Scalar,
                                    false,
                                ) {
                                    Ok(value) => Lowered::Evaluated { outer, value },
                                    Err(error) => {
                                        self.error = Some(error);
                                        return true;
                                    }
                                }
                            }
                            Err(error) => {
                                self.error = Some(error.into());
                                return true;
                            }
                        }
                    }
                    Form::Compare { op, all, .. } => {
                        let left = rewritten_left.expect("comparison left rewritten");
                        let Some(op) = compare_op_from_binary(op) else {
                            self.error = Some(PlanError::internal(
                                "invalid quantified comparison operator",
                            ));
                            return true;
                        };
                        rewriter.ctx_stack_append(left.clone(), FieldName::default());
                        match rewriter
                            .handle_compare_subquery(outer, &left, inner, op, all, hint_flags)
                        {
                            Ok(plan) => Lowered::Applied(plan),
                            Err(error) => {
                                self.error = Some(error.into());
                                return true;
                            }
                        }
                    }
                    Form::In { not, .. } => {
                        let left = rewritten_left.expect("IN left rewritten");
                        rewriter.ctx_stack_append(left.clone(), FieldName::default());
                        // Go `canTreatInSubqueryAsExistsForFilter`: in a
                        // WHERE/HAVING chain of only `AND`/`OR`/parentheses the
                        // `IN` behaves like `EXISTS` for the filter.
                        let treat_as_exists = matches!(
                            self.builder.cur_clause,
                            ClauseCode::Where | ClauseCode::Having
                        ) && self
                            .connectives
                            .split_last()
                            .is_some_and(|(_, ancestors)| ancestors.iter().all(|c| c.0));
                        match rewriter.handle_in_subquery(
                            outer,
                            &left,
                            inner,
                            not,
                            true,
                            hint_flags,
                            treat_as_exists,
                        ) {
                            Ok(plan) => Lowered::Applied(plan),
                            Err(error) => {
                                self.error = Some(error.into());
                                return true;
                            }
                        }
                    }
                    Form::Exists { not } => {
                        match rewriter.handle_exist_subquery(outer, inner, not, hint_flags) {
                            Ok(ScalarSubqueryOutcome::Applied(plan)) => Lowered::Applied(plan),
                            Ok(ScalarSubqueryOutcome::EvaluateSeparately { outer, inner }) => {
                                match self.builder.evaluate_subquery(
                                    &inner,
                                    SubqueryKind::Exists,
                                    not,
                                ) {
                                    Ok(value) => Lowered::Evaluated { outer, value },
                                    Err(error) => {
                                        self.error = Some(error);
                                        return true;
                                    }
                                }
                            }
                            Err(error) => {
                                self.error = Some(error.into());
                                return true;
                            }
                        }
                    }
                };
                let (applied, evaluated) = match lowered {
                    Lowered::Applied(plan) => (plan, None),
                    Lowered::Evaluated { outer, value } => (outer, Some(value)),
                };
                if let Some(value) = evaluated {
                    // Go `er.ctxStackAppend(newCols[0], types.EmptyName)`: the
                    // folded constant IS the expression. Publish it under a
                    // `#const#N` marker so the enclosing predicate's rewrite
                    // resolves it through [`PlanScopeResolver`] exactly like a
                    // column marker resolves to the Apply output.
                    // The rewriter's hint warnings flush on drop, before the
                    // builder is written.
                    drop(rewriter);
                    let index = self.builder.subquery_constants.len();
                    self.builder.subquery_constants.push(value);
                    *expr = PlanMarker::new(MarkerKind::Constant, index).as_expr();
                    self.plan = Some(applied);
                    self.changed = true;
                    return true;
                }
                // Go `handleScalarSubquery` publishes the Apply's last column,
                // or -- for a subquery of several columns -- `row(...)` over
                // the inner columns, which the enclosing predicate compares
                // as a row.
                let columns = match rewriter.ctx_stack.pop() {
                    Some(Expression::Column(column)) => vec![column],
                    Some(Expression::ScalarFunction(row))
                        if row.func_name.lowercase() == "row"
                            && row
                                .args
                                .iter()
                                .all(|arg| matches!(arg, Expression::Column(_))) =>
                    {
                        row.into_inner()
                            .args
                            .into_iter()
                            .filter_map(|arg| match arg {
                                Expression::Column(column) => Some(column),
                                _ => None,
                            })
                            .collect()
                    }
                    _ => {
                        self.error = Some(PlanError::internal(
                            "subquery lowering did not publish its result column",
                        ));
                        return true;
                    }
                };
                let mut markers = Vec::with_capacity(columns.len());
                for column in &columns {
                    let Some(index) = applied.schema().and_then(|schema| {
                        schema
                            .columns
                            .iter()
                            .position(|candidate| candidate.unique_id == column.unique_id)
                    }) else {
                        self.error = Some(PlanError::internal(
                            "subquery result is absent from its schema",
                        ));
                        return true;
                    };
                    markers.push(PlanMarker::new(MarkerKind::Column, index).as_expr());
                }
                *expr = if markers.len() == 1 {
                    markers.pop().expect("one marker")
                } else {
                    tidb_ast::Expr::Row(markers)
                };
                self.plan = Some(applied);
                self.changed = true;
                true
            }

            fn leave(&mut self, node: &mut dyn std::any::Any) -> bool {
                if node.is::<Expr>() {
                    if self.connectives.pop().is_some_and(|(_, state_write)| state_write) {
                        self.builder.mask_scalar_subquery_value -= 1;
                    }
                }
                true
            }
        }

        let mut lowerer = Lowerer {
            builder: self,
            plan: Some(plan),
            error: None,
            changed: false,
            connectives: Vec::with_capacity(16),
        };
        let value_ctx = lowerer.builder.mask_scalar_subquery_value;
        use tidb_ast::Visitable as _;
        expr.accept(&mut lowerer);
        // A failed lowering stops entering expressions it still leaves.
        lowerer.builder.mask_scalar_subquery_value = value_ctx;
        if let Some(error) = lowerer.error {
            return Err(error);
        }
        Ok((
            lowerer
                .plan
                .expect("scalar-subquery lowering retains an outer plan"),
            lowerer.changed,
        ))
    }

    /// Go `getInsertColExpr`'s default arm (`planbuilder.go:4307`): an
    /// INSERT value rewritten over Go's `mockTablePlan`, a dual carrying the
    /// target table's `schema` and `names` -- or over a fresh, column-less
    /// dual when the value IS a subquery ("subquery in insert values should
    /// not reference upper scope").
    ///
    /// The rewrite evaluates every uncorrelated scalar subquery here, while
    /// the INSERT is planned (`handleScalarSubquery`'s
    /// `EvalSubqueryFirstRow`), and leaves a `#const#N` marker over
    /// [`Self::subquery_constants`] in its place. Answers `false` when the
    /// rewrite built an Apply instead -- a correlated subquery, or an
    /// IN/ANY/EXISTS lowered to a semi join -- which is Go's
    /// `np.(*LogicalTableDual)` check failing.
    pub fn lower_insert_value_subqueries(
        &mut self,
        expr: &mut Expr,
        mock: Option<(Schema, Vec<FieldName>)>,
    ) -> Result<bool, PlanError> {
        let mut dual = LogicalTableDual::new(self.base(LogicalTableDual::TYPE), 0);
        let (schema, names) = mock.unwrap_or_default();
        dual.base.base.set_schema(Some(schema));
        dual.base.base.set_output_names(names);
        let saved_clause = self.cur_clause;
        self.cur_clause = ClauseCode::FieldList;
        let lowered = self.lower_scalar_subqueries(LogicalPlan::TableDual(Box::new(dual)), expr);
        self.cur_clause = saved_clause;
        let (plan, _) = lowered?;
        Ok(matches!(plan, LogicalPlan::TableDual(_)))
    }

    /// Go `rewriteAstExprWithPlanCtx(sctx, expr, nil, nil, false)`: `expr`
    /// rewritten in `expressionClause` over a fake, column-less
    /// `LogicalTableDual`, so an uncorrelated subquery in it is planned and
    /// evaluated (`handleScalarSubquery`) rather than refused.
    pub fn rewrite_ast_expr_with_plan_ctx(&mut self, expr: &Expr) -> Result<Expression, PlanError> {
        let dual = LogicalTableDual::new(self.base(LogicalTableDual::TYPE), 0);
        let saved_clause = self.cur_clause;
        self.cur_clause = ClauseCode::Expression;
        let mut expr = expr.clone();
        let rewritten = self
            .lower_scalar_subqueries(LogicalPlan::TableDual(Box::new(dual)), &mut expr)
            .and_then(|(plan, _)| self.rewrite_scalar_with_plan(&expr, &plan, &BTreeMap::new()));
        self.cur_clause = saved_clause;
        rewritten
    }

    /// Go `buildSelection`'s "If there is condition which is always false,
    /// return dual plan directly." The dual carries the plan's own schema,
    /// except over a plain `LogicalJoin`, whose `FullSchema` and `FullNames`
    /// it takes instead: for `a LEFT JOIN b RIGHT JOIN c` that is the OUTER
    /// side first, so a select list in written order keeps its Projection.
    fn always_false_dual(&self, plan: &LogicalPlan) -> LogicalTableDual {
        let mut dual = LogicalTableDual::new(self.base(LogicalTableDual::TYPE), 0);
        match plan {
            LogicalPlan::Join(join) if join.full_schema.is_some() => {
                dual.base.base.set_schema(join.full_schema.clone());
                dual.base.base.set_output_names(join.full_names.clone());
            }
            _ => {
                dual.base.base.set_schema_shared(plan.schema_shared().cloned());
                dual.base.base.set_output_names_shared(plan.output_names_shared().cloned());
            }
        }
        dual
    }

    fn build_expression_subquery(
        &mut self,
        outer: &LogicalPlan,
        query: &tidb_ast::QueryStmt,
        subquery_ctx: SubQueryCtx,
    ) -> Result<(LogicalPlan, u64), PlanError> {
        let (outer_schema, outer_names) = snapshot_schema_and_names(outer);
        self.outer_schemas.push(outer_schema);
        self.outer_names.push(outer_names);
        // Go `buildSubquery`: "set it to nil, otherwise, inner qb will use
        // outer expand meta to rewrite expressions." The outer block's
        // rollup Expand is restored when the subquery is built.
        let outer_block_expand = self.current_block_expand.take();
        let parent_clause = self.cur_clause;
        let modified_ctes = self.prepare_cte_check_for_sub_query();
        // Go `buildSubquery` (`expression_rewriter.go:498-507`): enter the
        // subquery's own ctx and CLEAR the accumulated hint flags, so the
        // inner block's `NO_DECORRELATE`/`SEMI_JOIN_REWRITE` parse against
        // THIS form; the handler then receives exactly the inner block's
        // accumulation.
        let old_sub_query_ctx = self.sub_query_ctx;
        self.sub_query_ctx = subquery_ctx;
        let old_hint_flags = self.sub_query_hint_flags;
        self.sub_query_hint_flags = 0;
        // Go `buildSubquery`: "The inner query block is not a value context
        // of the outer statement" and "UPDATE and DELETE only compare or sort
        // by the subqueries outside their assignments".
        let saved_value_ctx = std::mem::replace(&mut self.mask_scalar_subquery_value, 0);
        // Go: `useClause` is `scalarSubqueryClause` when set; the inner
        // block classifies its own subqueries (`enterScalarSubqueryClause(
        // unknowClause)`).
        let use_clause = self.scalar_subquery_clause.unwrap_or(parent_clause);
        let saved_scalar_clause = self.scalar_subquery_clause.take();
        let saved_compared_subquery = self.compared_subquery;
        self.compared_subquery = self.in_update_or_delete_stmt
            && saved_value_ctx == 0
            && (use_clause != ClauseCode::FieldList || saved_compared_subquery);
        // Go `buildSubquery` builds the query through `buildResultSetNode`.
        let saved_building_result_set_node = std::mem::replace(&mut self.building_result_set_node, true);
        // The subquery's blocks check their own state writes; what they
        // leave (reads of this query's columns) joins this block's.
        let outer_state_writes = std::mem::take(&mut *self.pending_state_writes.borrow_mut());
        // Go `buildSubquery`: `b.maskingOuterPlans = append(...,
        // planCtx.plan)`.
        let inner = self
            .push_masking_outer_plan(outer)
            .and_then(|()| {
                let inner = self.build_query_stmt(query, false);
                self.masking_outer_plans.pop();
                inner
            });
        {
            let mut pending = self.pending_state_writes.borrow_mut();
            if pending.is_empty() {
                *pending = outer_state_writes;
            } else {
                pending.splice(0..0, outer_state_writes);
            }
        }
        self.building_result_set_node = saved_building_result_set_node;
        let hint_flags = self.sub_query_hint_flags;
        self.sub_query_hint_flags = old_hint_flags;
        self.sub_query_ctx = old_sub_query_ctx;
        self.mask_scalar_subquery_value = saved_value_ctx;
        self.scalar_subquery_clause = saved_scalar_clause;
        self.compared_subquery = saved_compared_subquery;
        self.reset_cte_check_for_subquery(&modified_ctes);
        self.outer_schemas.pop();
        self.outer_names.pop();
        self.current_block_expand = outer_block_expand;
        self.cur_clause = parent_clause;
        let inner = inner?;
        // Go `buildSubquery`: "Every subquery of an UPDATE or DELETE statement
        // is a SELECT source of the write, whichever clause holds it."
        if self.in_update_or_delete_stmt {
            let op = if self.in_delete_stmt {
                tidb_ast::MaskingPolicyRestrictOps::OP_DELETE_SELECT
            } else {
                tidb_ast::MaskingPolicyRestrictOps::OP_UPDATE_SELECT
            };
            self.check_masking_policy_restrict_on_select_plan(&inner, op)?;
        }
        // Go: "Pop the handle map generated by the subquery." Left on the
        // stack, the subquery's empty map is what the enclosing SELECT's
        // `buildSelectLock` read, and its FOR UPDATE locked no row.
        self.handle_helper.pop_map();
        Ok((inner, hint_flags))
    }

    /// The left operand of a filter-context quantified comparison or IN, as
    /// Go's rewriter visits it before the subquery: a subquery inside it is
    /// lowered against `outer` first, and the operand is rewritten over the
    /// plan that lowering leaves.
    fn rewrite_quantified_left(
        &mut self,
        outer: LogicalPlan,
        left: &Expr,
        markers: &BTreeMap<MarkerKind, Vec<Column>>,
    ) -> Result<(LogicalPlan, Expression), PlanError> {
        let mut left = left.clone();
        let (outer, lowered) = self.lower_scalar_subqueries(outer, &mut left)?;
        let (schema, names) = snapshot_schema_and_names(&outer);
        let rewritten = if lowered {
            let mut markers = markers.clone();
            markers.insert(MarkerKind::Column, schema.columns.clone());
            self.rewrite_scalar(&left, &schema, &names, &markers)?
        } else {
            self.rewrite_scalar(&left, &schema, &names, markers)?
        };
        Ok((outer, rewritten))
    }

    /// Go's filter-context arms of `expressionRewriter.Enter`: a direct
    /// quantified, IN, or EXISTS predicate replaces the outer plan with the
    /// semi-apply/join produced by the corresponding handler.
    fn lower_filter_subquery(
        &mut self,
        outer: LogicalPlan,
        expression: &Expr,
        markers: &BTreeMap<MarkerKind, Vec<Column>>,
        conditions: &mut Vec<Expression>,
    ) -> Result<(LogicalPlan, bool), PlanError> {
        match expression {
            Expr::CompareSubquery {
                op,
                left,
                all,
                subquery,
            } => {
                let (outer, left) = self.rewrite_quantified_left(outer, left, markers)?;
                let (inner, hint_flags) =
                    self.build_expression_subquery(&outer, subquery, SubQueryCtx::Compare)?;
                let inner = self.mask_subquery_result(inner, &outer)?;
                let op = match op {
                    tidb_ast::BinaryOp::Eq => CompareOp::Eq,
                    tidb_ast::BinaryOp::NullEq => CompareOp::NullEq,
                    tidb_ast::BinaryOp::Ge => CompareOp::Ge,
                    tidb_ast::BinaryOp::Gt => CompareOp::Gt,
                    tidb_ast::BinaryOp::Le => CompareOp::Le,
                    tidb_ast::BinaryOp::Lt => CompareOp::Lt,
                    tidb_ast::BinaryOp::Ne => CompareOp::Ne,
                    _ => {
                        return Err(PlanError::internal(
                            "invalid quantified comparison operator",
                        ))
                    }
                };
                let mut rewriter = self.expression_rewriter();
                rewriter.as_scalar = false;
                rewriter.ctx_stack_append(left.clone(), FieldName::default());
                let plan =
                    rewriter.handle_compare_subquery(outer, &left, inner, op, *all, hint_flags)?;
                // Go's = ANY / != ALL handlers force scalar mode and publish
                // an auxiliary boolean. buildSelection must still filter it.
                if rewriter.as_scalar {
                    let condition = rewriter.ctx_stack.pop().ok_or_else(|| {
                        PlanError::internal("quantified subquery did not publish its predicate")
                    })?;
                    conditions.push(condition);
                }
                Ok((plan, true))
            }
            Expr::InSubquery {
                expr,
                subquery,
                not,
            } => {
                let (outer, left) = self.rewrite_quantified_left(outer, expr, markers)?;
                let (inner, hint_flags) =
                    self.build_expression_subquery(&outer, subquery, SubQueryCtx::In)?;
                let inner = self.mask_subquery_result(inner, &outer)?;
                let mut rewriter = self.expression_rewriter();
                rewriter.ctx_stack_append(left.clone(), FieldName::default());
                let plan = rewriter
                    .handle_in_subquery(outer, &left, inner, *not, false, hint_flags, true)?;
                Ok((plan, true))
            }
            Expr::Exists { subquery, not } => {
                let (inner, hint_flags) =
                    self.build_expression_subquery(&outer, subquery, SubQueryCtx::Exists)?;
                let mut rewriter = self.expression_rewriter();
                rewriter.as_scalar = false;
                match rewriter.handle_exist_subquery(outer, inner, *not, hint_flags)? {
                    ScalarSubqueryOutcome::Applied(plan) => Ok((plan, true)),
                    ScalarSubqueryOutcome::EvaluateSeparately { outer, inner } => {
                        // Go pushes the evaluated 1/0 (or, under non-eval
                        // EXPLAIN, the `ScalarSubQueryExpr`) onto `ctxStack`;
                        // `buildSelection` folds a constant only after every
                        // conjunct is rewritten (`logical_plan_builder.go:1386`).
                        conditions.push(self.evaluate_subquery(&inner, SubqueryKind::Exists, *not)?);
                        Ok((outer, true))
                    }
                }
            }
            _ => Ok((outer, false)),
        }
    }
}

// ***** the SELECT spine *****

impl<S: TableSource, C: Columns> PlanBuilder<'_, S, C> {
    /// Go `buildTableDual()` (`logical_plan_builder.go:4658`).
    pub fn build_table_dual(&mut self) -> LogicalPlan {
        self.handle_helper.push_empty();
        let mut dual = LogicalTableDual::new(self.base(LogicalTableDual::TYPE), 1);
        // Go's LogicalSchemaProducer.Schema initializes an empty leaf schema.
        dual.base.base.set_schema(Some(Schema::new(Vec::new())));
        LogicalPlan::TableDual(Box::new(dual))
    }

    /// Go `buildDataSource`'s `tableInfo.IsSequence()` arm: "When the source
    /// is a Sequence, we convert it to a TableDual, as what most databases
    /// do." The checks Go makes before it still apply: a partition clause on
    /// the unpartitioned sequence, and `getPossibleAccessPaths` failing on an
    /// SQL index hint (a sequence has no index).
    fn build_sequence_data_source(
        &mut self,
        table_ref: &TableRef,
        sequence_name: String,
    ) -> Result<LogicalPlan, PlanError> {
        if !table_ref.partitions.is_empty() {
            return Err(PlanError::from(
                tidb_plannererrors::ERR_PARTITION_CLAUSE_ON_NONPARTITIONED
                    .gen_with_stack_by_args(&[]),
            ));
        }
        if let Some(index) = table_ref.hints.iter().flat_map(|hint| &hint.indexes).next() {
            return Err(PlanError::from(
                tidb_plannererrors::ERR_KEY_DOES_NOT_EXIST
                    .gen_with_stack_by_args(&[(index.clone()).into(), sequence_name.into()]),
            ));
        }
        if table_ref.sample.is_some() {
            return Err(PlanError::from(
                tidb_expr::expression_errors::ERR_INVALID_TABLE_SAMPLE
                    .gen_with_stack_by_args(&["Unsupported TABLESAMPLE in sequences".into()]),
            ));
        }
        Ok(self.build_table_dual())
    }

    /// Go `buildDataSource(ctx, tn, asName)`
    /// (`logical_plan_builder.go:4927`), over [`TableSource`].
    ///
    /// Ported: the catalogue lookup and its two errors, the column/schema/name
    /// loop (`:5195-5220`), the handle-column decision and the extra handle
    /// (`:5221-5241`), the extra commit-ts column (`:5244-5256`), the
    /// `handleHelper` push (`:5258-5260`), the `FlagGcSubstitute` and
    /// `FlagPartitionProcessor` decisions, and the access-path seeding.
    ///
    /// Marked boundaries in the body: views, sequences, table sampling and the
    /// dirty-content `UnionScan`.
    ///
    /// # Errors
    ///
    /// `ErrBadDB` for an unknown database, `ErrNoSuchTable` for an unknown
    /// table.
    /// The session's hypothetical indexes on `table` and whether it uses a
    /// hypothetical TiFlash replica (Go `UsedHypoTiFlashReplicas`); both are
    /// empty outside an EXPLAIN.
    fn hypo_access_paths(
        &self,
        db_name: &str,
        table: &tidb_infoschema::table_source::SourceTable,
    ) -> (Vec<tidb_model::GoShared<tidb_model::IndexInfo>>, bool) {
        (
            self.source.hypo_indexes(db_name, &table.table_name()),
            self.source
                .uses_hypo_tiflash_replicas(db_name, &table.table_name()),
        )
    }

    /// Go `b.visitInfo = appendVisitInfo(b.visitInfo, mysql.SelectPriv, dbName.L,
    /// tableInfo.Name.L, "", authErr)` (`buildDataSource`), with the
    /// `ErrTableaccessDenied` error Go attaches when the session has a user.
    fn append_select_visit(&mut self, db_name: &str, table_name: &str) {
        let table = tidb_mysql::to_lowercase(table_name);
        self.visit_info.push(visit_info::VisitInfo {
            privilege: tidb_mysql::SelectPriv,
            database: tidb_mysql::to_lowercase(db_name),
            table: table.clone(),
            column: String::new(),
            error: visit_info::VisitAuthError::TableAccessDenied {
                command: "SELECT",
                table,
            },
            dynamic_privs: Vec::new(),
            dynamic_with_grant: false,
            alter_writable: false,
        });
    }

    /// Go's locking-read visit (`buildSelect`): `DELETE|UPDATE|LOCK TABLES` on
    /// each locked table, whichever one the account holds being enough, with
    /// the `SELECT with locking clause` denial.
    fn append_lock_visit(&mut self, database: &str, table: &str) {
        self.visit_info.push(visit_info::VisitInfo {
            privilege: tidb_mysql::DeletePriv | tidb_mysql::UpdatePriv | tidb_mysql::LockTablesPriv,
            database: database.to_owned(),
            table: table.to_owned(),
            column: String::new(),
            error: visit_info::VisitAuthError::TableAccessDenied {
                command: "SELECT with locking clause",
                table: table.to_owned(),
            },
            dynamic_privs: Vec::new(),
            dynamic_with_grant: false,
            alter_writable: false,
        });
    }

    /// Go `ExtractTableList(sel.From, false)` for a locking read without `OF`:
    /// every table name in the FROM clause, derived tables' inner ones
    /// included, in source order. A name that resolved to no stored table (a
    /// CTE reference) has no entry in the resolve context and is skipped, as
    /// Go skips `tNameW == nil`.
    fn append_lock_visits_for_from(&mut self, from: &tidb_ast::Join) {
        struct Collector(Vec<TableRef>);
        impl tidb_ast::VisitorRef for Collector {
            fn enter(&mut self, node: &dyn std::any::Any) -> bool {
                if let Some(table) = node.downcast_ref::<TableRef>() {
                    self.0.push(table.clone());
                }
                false
            }
            fn leave(&mut self, _node: &dyn std::any::Any) -> bool {
                true
            }
        }
        let mut collector = Collector(Vec::new());
        
        tidb_ast::Visitable::accept_ref(from, &mut collector);
        for table in collector.0 {
            let resolved = {
                let context = self.resolve_ctx.read();
                context.table_name(&table).and_then(|named| {
                    let database = named.db_info.as_ref()?.read().name.lowercase().to_owned();
                    let table = named.table_info.as_ref()?.read().name.lowercase().to_owned();
                    Some((database, table))
                })
            };
            if let Some((database, table)) = resolved {
                self.append_lock_visit(&database, &table);
            }
        }
    }

    /// Go master `checkLockClauseTables`' `checkMViewLockTarget`: a locking
    /// SELECT refuses a materialized view, its log or its shadow table among
    /// its lock targets -- the `OF` targets it resolves, else every table
    /// the SELECT itself reads (not a derived table's or a CTE body's).
    /// An `OF` target that names no table is left to the lock build's
    /// unknown-table error, which Go raises first.
    fn check_lock_clause_mview_targets(&self, select: &SelectStmt) -> Result<(), PlanError> {
        let (Some(_), Some(from)) = (&select.lock, &select.from) else {
            return Ok(());
        };
        let mut refs = Vec::new();
        update_targets::collect_tables(&from.left, &mut refs);
        if let Some(right) = &from.right {
            update_targets::collect_tables(right, &mut refs);
        }
        // Each reference with its table (none for a CTE), base name and alias.
        let resolved: Vec<(Option<tidb_model::GoShared<tidb_model::TableInfo>>, &TableRef)> = refs
            .into_iter()
            .map(|table| (self.resolve_ctx.read().table_name(table).and_then(|named| named.table_info.clone()), table))
            .collect();
        let check = |info: &Option<tidb_model::GoShared<tidb_model::TableInfo>>, name: &str| match info {
            Some(info) => crate::util::check_mview_updatable(&crate::util::MViewSessionVars::of(self.ctx), &info.read(), name, "SELECT"),
            None => Ok(()),
        };
        let check_all = || {
            resolved
                .iter()
                .try_for_each(|(info, table)| check(info, table.name.last().map_or("", |part| part.as_str())))
        };
        let of = &select.lock.as_ref().expect("a locking SELECT").of;
        if of.is_empty() {
            return check_all();
        }
        let base_matches = |table: &TableRef, name: &str| table.name.last().is_some_and(|base| tidb_hack::go_to_lower(base) == name);
        let mut targets = Vec::with_capacity(of.len());
        for target in of {
            let (schema, name) = match target.as_slice() {
                [name] => (None, tidb_hack::go_to_lower(name)),
                [schema, name] => (Some(tidb_hack::go_to_lower(schema)), tidb_hack::go_to_lower(name)),
                _ => return Ok(()),
            };
            let matched = match &schema {
                Some(schema) => resolved.iter().find(|(_, table)| {
                    let database = match table.name.as_slice() {
                        [database, _] => tidb_hack::go_to_lower(database),
                        _ => tidb_hack::go_to_lower(self.source.current_database()),
                    };
                    database == *schema
                        && table.alias.as_deref().map_or_else(|| base_matches(table, &name), |alias| tidb_hack::go_to_lower(alias) == name)
                }),
                None => resolved
                    .iter()
                    .find(|(_, table)| table.alias.as_deref().is_some_and(|alias| tidb_hack::go_to_lower(alias) == name))
                    .or_else(|| resolved.iter().find(|(_, table)| table.alias.is_none() && base_matches(table, &name)))
                    .or_else(|| resolved.iter().find(|(_, table)| table.alias.is_some() && base_matches(table, &name))),
            };
            let Some((info, _)) = matched else {
                return Ok(());
            };
            targets.push((info, target.last().map_or("", |part| part.as_str())));
        }
        targets.iter().try_for_each(|(info, name)| check(info, name))?;
        if targets.iter().all(|(info, _)| info.is_none()) {
            return check_all();
        }
        Ok(())
    }

    /// Go `buildDataSource`.
    pub fn build_data_source(&mut self, table_ref: &TableRef) -> Result<LogicalPlan, PlanError> {
        // Go `preprocessor.Enter`'s TableSource arm.
        if let Some(sample) = &table_ref.sample {
            let refusal = match sample.method {
                Some(tidb_ast::SampleMethod::Region) => (sample.expr.is_some() || sample.repeatable.is_some())
                    .then_some("REGIONS sampling does not support sample size or REPEATABLE"),
                _ => Some("Only supports REGIONS sampling method"),
            };
            if let Some(message) = refusal {
                return Err(PlanError::from(
                    tidb_expr::expression_errors::ERR_INVALID_TABLE_SAMPLE
                        .gen_with_stack_by_args(&[message.into()]),
                ));
            }
        }
        // `:4932` "Try CTE." An UNQUALIFIED name may name a CTE in scope, and
        // a CTE shadows a real table of the same name.
        if let [name] = table_ref.name.as_slice() {
            if let Some(plan) = self.try_build_cte(name, table_ref.alias.as_deref())? {
                return Ok(plan);
            }
        }
        let (db_name, table_name) = match table_ref.name.as_slice() {
            // Go `preprocessor.handleTableName`: an unqualified name that is
            // not a usable CTE takes the current database, and with none
            // selected the statement fails with `ErrNoDB` before it is
            // planned -- never as an unknown database named ''.
            [_] if self.source.current_database().is_empty() => {
                return Err(PlanError::from(
                    tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[]),
                ));
            }
            [table] => (self.source.current_database().to_owned(), table.to_string()),
            [db, table] => (db.to_string(), table.to_string()),
            _ => {
                return Err(PlanError::internal(format!(
                    "Unknown table '{}'",
                    table_ref.name.join(".")
                )))
            }
        };
        // Go `is.TableByName` answers `ErrTableNotExists` for a schema that
        // does not exist too: the lookups below raise it.
        // `:4945` "For tables in view, always ignore local temporary table":
        // a view keeps reading the permanent table a temporary one shadows.
        let in_view = !self.building_view_stack.is_empty();
        let found_view = if in_view {
            self.source
                .try_find_view_ignoring_local_temporary(&db_name, &table_name)?
        } else {
            self.source.try_find_view(&db_name, &table_name)?
        };
        if let Some(view) = found_view.cloned() {
            // Go `tryLockMDLAndUpdateSchemaIfNecessary` locks the view's own
            // id before it looks at what kind of object the name is.
            if view.table_id != 0 {
                self.source.record_related_table_for_mdl(view.table_id);
                self.source.record_related_table(view.table_id);
            }
            // Go `buildDataSource` appends the SELECT visit before it looks at
            // what kind of object the name is.
            self.append_select_visit(&db_name, &view.view_name);
            // Go `getPossibleAccessPaths` runs before the view branch, and a
            // view has no index: an SQL index hint naming one is an error.
            if let Some(index) = table_ref.hints.iter().flat_map(|hint| &hint.indexes).next() {
                return Err(PlanError::from(
                    tidb_plannererrors::ERR_KEY_DOES_NOT_EXIST.gen_with_stack_by_args(
                        &[(index.clone()).into(), (view.view_name.clone()).into()],
                    ),
                ));
            }
            if table_ref.sample.is_some() {
                return Err(PlanError::from(
                    tidb_expr::expression_errors::ERR_INVALID_TABLE_SAMPLE
                        .gen_with_stack_by_args(&["Unsupported TABLESAMPLE in views".into()]),
                ));
            }
            let visible_name = table_ref.alias.as_deref().unwrap_or(&view.view_name);
            let current_offset = self.select_offset();
            let inherited = match (self.qb_hint_handler.as_ref(), self.qb_hint_state.as_mut()) {
                (Some(handler), Some(state)) => {
                    handler.matching_view_hints(visible_name, current_offset, state)
                }
                _ => tidb_hint::ViewHintContext::default(),
            };
            return self.build_data_source_from_view_with_hints(
                &view,
                table_ref.alias.as_deref(),
                inherited,
            );
        }
        let found = if in_view {
            self.source
                .try_find_table_ignoring_local_temporary(&db_name, &table_name)?
        } else {
            self.source.try_find_table(&db_name, &table_name)?
        };
        let Some(table) = found else {
            if let Some(sequence_name) = self.source.find_sequence(&db_name, &table_name) {
                let sequence_name = sequence_name.to_owned();
                // Go `tryLockMDLAndUpdateSchemaIfNecessary`'s deferred
                // `RelatedTableIDs` record runs for a sequence too.
                if let Some(id) = self.source.sequence_id(&db_name, &table_name) {
                    self.source.record_related_table(id);
                }
                self.append_select_visit(&db_name, &sequence_name);
                return self.build_sequence_data_source(table_ref, sequence_name);
            }
            // Go `ErrTableNotExists.FastGenByArgs(schema, table)` names the
            // schema in lower case and the table as written (captured on the
            // oracle: `ACC2.NonExistent` answers `acc2.NonExistent`).
            return Err(PlanError::from(
                tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS.fast_gen_by_args(&[
                    (tidb_hack::go_to_lower(&db_name)).into(),
                    table_name.into(),
                ]),
            ));
        };
        // Go `buildDataSource` (c09f6278deb): under EXPLAIN the table is
        // `TableFromMeta` of `GetHypoIndexTableInfo`, which carries the hidden
        // columns of the session's hypothetical expression indexes.
        let hypo_table = self.source.hypo_source_table(&db_name, table);
        let table = hypo_table.as_ref().unwrap_or(table);
        // `:4957` `tryLockMDLAndUpdateSchemaIfNecessary`: a stored table joins
        // the transaction's metadata-lock map. A temporary table is never
        // locked (a LOCAL one is not attached, a GLOBAL one skips the lock),
        // and a virtual table has no schema version to hold.
        if !table.is_temporary() && !table.is_memory_table {
            self.source.record_related_table_for_mdl(table.table_id());
        }
        // Its deferred `StmtCtx.RelatedTableIDs` record takes every resolved
        // table, a temporary or virtual one included.
        self.source.record_related_table(table.table_id());
        // `:4967` a view definition is shared by every session, while a LOCAL
        // temporary table belongs to one connection and dies with it.
        if self.is_create_view && table.is_local_temporary() {
            return Err(PlanError::from(
                tidb_plannererrors::ERR_VIEW_SELECT_TEMPORARY_TABLE
                    .gen_with_stack_by_args(&[(&table_name).into()]),
            ));
        }
        // Go master 53dfbb9d6d: a table a view expands to is outside the
        // statement's resolve context; `CheckTableMode` checks it after the
        // build.
        if !self.building_view_stack.is_empty() && !self.is_create_view {
            if let Some(info) = &table.table_info {
                let info = info.read();
                self.table_mode_check_tables.push((info.name.original().to_owned(), info.mode));
            }
        }
        self.append_select_visit(&db_name, &table.table_name());

        if self.resolve_ctx.read().table_name(table_ref).is_none() {
            self.resolve_ctx
                .write()
                .add_table_name(tidb_resolve::TableNameW {
                    table_name: table_ref.clone(),
                    db_info: table.db_info.clone(),
                    table_info: table.table_info.clone(),
                });
        }

        // Go `buildDataSource` routes every virtual table through the same
        // `LogicalMemTable` path before ordinary access-path construction.
        // The alias reaches the output names exactly as it does for a stored
        // table (`buildResultSetNode` renames to the visible name), so a
        // qualified `alias.column` over a memory table resolves.
        if table.is_memory_table {
            if table_ref.sample.is_some() {
                return Err(PlanError::from(
                    tidb_expr::expression_errors::ERR_INVALID_TABLE_SAMPLE
                        .gen_with_stack_by_args(&[
                            "Unsupported TABLESAMPLE in virtual tables".into(),
                        ]),
                ));
            }
            return Ok(self.build_mem_table(&db_name, &table, table_ref.alias.as_deref()));
        }
        // Go master `buildDataSource`: `CheckMViewReadable` under the
        // table's visible name.
        if let Some(info) = &table.table_info {
            crate::util::check_mview_readable(&crate::util::MViewSessionVars::of(self.ctx), &info.read(), table_ref.alias.as_deref().unwrap_or(&table_name))?;
        }

        // Go: under dynamic pruning, a partitioned table without global
        // statistics turns the statement's pruning static (unless missing
        // partition statistics are skipped), and every later table follows.
        if table.is_partitioned() && !self.partition_processor_enabled {
            if let Some(fallback) = self.dynamic_prune_fallback {
                if fallback(table.table_id(), &table.table_name()) {
                    self.partition_processor_enabled = true;
                }
            }
        }
        // `b.optFlag |= rule.FlagPartitionProcessor` is enabled only for
        // static pruning. Dynamic pruning must retain global-index paths.
        if table.is_partitioned() && self.partition_processor_enabled {
            self.opt_flag |= flags::PARTITION_PROCESSOR;
        }
        if table.is_partitioned() {
            for partition in &table_ref.partitions {
                if !table
                    .partition_definition_names()
                    .iter()
                    .any(|name| partition_name_matches(name, partition))
                {
                    return Err(PlanError::from(
                        tidb_table::table_errors::ERR_UNKNOWN_PARTITION
                            .gen_with_stack_by_args(&[
                                tidb_mysql::to_lowercase(&(partition)).into(),
                                table.table_name().as_str().into(),
                            ]),
                    ));
                }
            }
        } else if !table_ref.partitions.is_empty() {
            return Err(PlanError::from(
                tidb_plannererrors::ERR_PARTITION_CLAUSE_ON_NONPARTITIONED
                    .gen_with_stack_by_args(&[]),
            ));
        }
        // Go `getPossibleAccessPaths` (`planbuilder.go:1332`, `:1419`): an
        // EXPLAIN also plans the session's hypothetical TiFlash replica and
        // hypothetical indexes, as public paths after the real ones.
        let (hypo_indexes, hypo_tiflash_replica) = self.hypo_access_paths(&db_name, table);
        // `:5102` "Try to substitute generate column only if there is an index
        // on generate column." Go master walks the possible paths, so a
        // hypothetical expression index counts (c09f6278deb).
        if table.table_indices().iter().chain(&hypo_indexes).any(|index| {
            index.read().is_public()
                && index.read().columns.iter_deref().any(|index_column| {
                    table
                        .column_at(index_column.read().offset as usize)
                        .is_some_and(|column| column.read().is_virtual_generated())
                })
        }) {
            self.opt_flag |= flags::GC_SUBSTITUTE;
        }
        let as_name = table_ref.alias.clone();
        let visible_table = as_name.as_deref().map(str::to_owned).unwrap_or_else(|| table.table_name().to_string());
        let mut force_no_index_lookup_push_down = false;
        for hint in &mut self.no_index_lookup_push_down_hints {
            let hint_db = hint
                .db_name
                .as_deref()
                .unwrap_or_else(|| self.source.current_database());
            if lower_name_matches(&hint.table_name, &visible_table)
                && (lower_name_matches(hint_db, &db_name) || hint_db == "*")
            {
                hint.matched = true;
                force_no_index_lookup_push_down = true;
                break;
            }
        }
        let mut index_hints = Vec::new();
        for hint in &mut self.index_hints {
            let hint_db = hint
                .db_name
                .as_deref()
                .unwrap_or_else(|| self.source.current_database());
            if !lower_name_matches(&hint.table_name, &visible_table)
                || !(lower_name_matches(hint_db, &db_name) || hint_db == "*")
            {
                continue;
            }
            hint.matched = true;
            index_hints.push(DataSourceIndexHint {
                kind: hint.kind,
                index_names: hint.index_names.clone(),
                partitions: hint.partitions.clone(),
                push_down_lookup: hint.push_down_lookup,
                force_keep_order: hint.force_keep_order,
                force_no_keep_order: hint.force_no_keep_order,
                restored: hint.restored.clone(),
            });
        }
        let mut index_merge_hints = Vec::new();
        // Go `HintedIndex.IndexString` of each matched hint, for the
        // inapplicable-index warning below.
        let mut index_merge_hint_strings = Vec::new();
        for hint in &mut self.index_merge_hints {
            let hint_db = hint
                .db_name
                .as_deref()
                .unwrap_or_else(|| self.source.current_database());
            if lower_name_matches(&hint.table_name, &visible_table)
                && (lower_name_matches(hint_db, &db_name) || hint_db == "*")
            {
                hint.matched = true;
                let mut index_string = format!("{hint_db}.{}", hint.table_name);
                if !hint.index_names.is_empty() {
                    index_string.push_str(", ");
                    index_string.push_str(
                        &hint
                            .index_names
                            .iter()
                            .map(|name| tidb_mysql::to_lowercase(name))
                            .collect::<Vec<_>>()
                            .join(", "),
                    );
                }
                index_merge_hint_strings.push(index_string);
                index_merge_hints.push(DataSourceIndexMergeHint {
                    index_names: hint.index_names.clone(),
                    partitions: hint.partitions.clone(),
                    restored: hint.restored.clone(),
                });
            }
        }

        let mut columns = Vec::with_capacity(table.columns.len() + 2);
        let mut schema_columns = Vec::with_capacity(table.columns.len() + 2);
        let mut names = Vec::with_capacity(table.columns.len() + 2);
        let handle_cols: Vec<Column>;
        let handle_is_int: bool;

        // The qualifiers every column's `FieldName` shares, built once: Go
        // copies the same `CIStr` headers into each name.
        let table_name = table.table_name();
        let database_ident = IdentifierMetadata::new(&db_name);
        let original_table_ident = IdentifierMetadata::new(&table_name);
        let visible_table_ident = IdentifierMetadata::new(&visible_table);
        // The loaded table's shared column types, when this source lists
        // exactly its public columns (Go's columns point at them).
        let shared_types = table
            .table
            .as_ref()
            .filter(|loaded| std::sync::Arc::ptr_eq(&loaded.shared_columns(), &table.columns))
            .map(|loaded| loaded.public_column_types());
        for (position, source_column) in table.columns.iter().enumerate() {
            let info = source_column.read();
            // Go `ColName: col.Name, OrigColName: col.Name`: the model's own
            // `CIStr`, shared rather than lowered again.
            let column_ident = IdentifierMetadata::from_names(
                info.name.original_name(),
                info.name.lowercase_name().clone(),
            );
            let name = FieldName {
                names: FieldNameMetadata {
                    database: database_ident.clone(),
                    table: visible_table_ident.clone(),
                    original_table: original_table_ident.clone(),
                    column: column_ident.clone(),
                    original_column: column_ident,
                },
                hidden: info.hidden,
                not_explicit_usable: info.state != tidb_model::SchemaState::PUBLIC,
                redundant: false,
            };
            let mut column = match shared_types.as_ref().and_then(|types| types.get(position)) {
                Some(shared) => Column::new_shared(self.column_ids.alloc(), shared.clone()),
                None => Column::new(self.column_ids.alloc(), info.field_type.clone()),
            };
            column.id = info.id;
            // Go `buildDataSource` sets `Column.OrigName` from the PRE-alias
            // `FieldName` (`logical_plan_builder.go:5259`) and
            // `buildResultSetNode` renames only the OUTPUT `FieldName` to the
            // table alias (`:518-522`). A base-table column therefore keeps
            // `db.table.column` with the ORIGINAL table name, which is what
            // expression text and explain render.
            column.orig_name = name.original_display_name();
            column.is_hidden = info.hidden;
            drop(info);
            // Go `ds.Columns = append(ds.Columns, col.ToInfo())`.
            columns.push(source_column.info.clone());
            schema_columns.push(column);
            names.push(name);
        }

        // Go rewrites every virtual generated expression after the complete
        // DataSource schema exists, in the reading statement's expression
        // context. Keeping the AST in catalog metadata preserves that same
        // per-statement binding instead of reusing the DDL-time expression.
        let generated_expressions = table
            .columns
            .iter()
            .enumerate()
            .filter_map(|(offset, column)| {
                if !column.read().is_virtual_generated() {
                    return None;
                }
                column
                    .generated_expr()
                    .map(|expression| (offset, expression.clone()))
            })
            .collect::<Vec<_>>();
        if !generated_expressions.is_empty() {
            // Go rewrites against `ds.schema`'s own columns, so a generated
            // column read by a later one carries its `VirtualExpr` there
            // (`ExtractDependentColumns` follows it); a generated column
            // reads only earlier ones, so rewriting in offset order over the
            // schema built so far gives every reference its expression.
            let mut generated_schema = Schema::new(schema_columns.clone());
            let no_markers = BTreeMap::new();
            for (offset, expression) in generated_expressions {
                let original = self.allow_build_cast_array.replace(true);
                let expression =
                    self.rewrite_scalar(&expression, &generated_schema, &names, &no_markers);
                self.allow_build_cast_array.set(original);
                let expression = Some(Box::new(expression?));
                generated_schema.columns[offset].virtual_expr.clone_from(&expression);
                schema_columns[offset].virtual_expr = expression;
            }
        }

        // `:5221` "We append an extra handle column to the schema when the
        // handle column is not the primary key."
        if table.handle_col_offsets().is_empty() && table.is_cluster_table {
            // "Cluster tables are memory tables that don't support
            // ExtraHandleID": `ds.HandleCols` stays nil.
            handle_cols = Vec::new();
            handle_is_int = true;
        } else if table.handle_col_offsets().is_empty() {
            let mut ret_type = FieldType::new(FieldTypeCode::LongLong);
            ret_type
                .set_flag(ret_type.flags() | FieldTypeFlags::NOT_NULL | FieldTypeFlags::PRI_KEY);
            let mut extra = Column::new(self.column_ids.alloc(), ret_type);
            extra.id = EXTRA_HANDLE_ID;
            let name = self.table_field_name(
                &db_name,
                &table_name,
                &visible_table,
                EXTRA_HANDLE_NAME,
                false,
                false,
            );
            // Go `NewExtraHandleSchemaCol`: `OrigName` is `db.table.col` with
            // the ORIGINAL table name, as for every other base-table column.
            extra.orig_name = name.original_display_name();
            // Go's `types.FieldName` for the extra handle names no
            // `OrigTblName`.
            let mut name = name;
            name.names.original_table = IdentifierMetadata::default();
            handle_cols = vec![extra.clone()];
            handle_is_int = true;
            columns.push(tidb_model::GoShared::new(
                tidb_model::ColumnInfo::new_extra_handle_col_info(),
            ));
            schema_columns.push(extra);
            names.push(name);
        } else {
            handle_cols = table
                .handle_col_offsets()
                .iter()
                .filter_map(|offset| schema_columns.get(*offset).cloned())
                .collect();
            handle_is_int = table.handle_is_int();
        }

        // `:5244` the extra commit-ts column, appended for every non-cluster
        // table. `unfoldWildStar` (`:4115`) excludes it by column ID, which
        // [`Self::unfold_wild_star`] reproduces.
        if !table.is_cluster_table {
            let mut commit_ts_type = FieldType::new(FieldTypeCode::LongLong);
            commit_ts_type.set_flag(commit_ts_type.flags() | FieldTypeFlags::UNSIGNED);
            let mut commit_ts = Column::new(self.column_ids.alloc(), commit_ts_type);
            commit_ts.id = EXTRA_COMMIT_TS_ID;
            let commit_ts_name = self.table_field_name(
                &db_name,
                &table_name,
                &visible_table,
                EXTRA_COMMIT_TS_NAME,
                false,
                false,
            );
            commit_ts.orig_name = commit_ts_name.original_display_name();
            // Go's `types.FieldName` for the commit ts names no
            // `OrigTblName`.
            let mut commit_ts_name = commit_ts_name;
            commit_ts_name.names.original_table = IdentifierMetadata::default();
            columns.push(tidb_model::GoShared::new(
                tidb_model::ColumnInfo::new_extra_commit_ts_col_info(),
            ));
            schema_columns.push(commit_ts);
            names.push(commit_ts_name);
        }

        // Go keeps `DataSource.TblCols` unchanged when `PruneColumns`
        // narrows `Schema`/`Columns`; physical table-scan cost is based on
        // the complete stored row, not only the requested projection.
        let table_columns = schema_columns.clone();

        let common_handle_cols: Vec<Column> = table
            .common_handle_col_offsets()
            .iter()
            .filter_map(|offset| schema_columns.get(*offset).cloned())
            .collect();

        // `:5258` the handle map push, keyed by the LOGICAL table id.
        let mut handle_map = HandleColMap::new();
        handle_map.insert(
            table.table_id(),
            self.plan_handle_cols(table, &handle_cols, handle_is_int).into_iter().collect(),
        );
        self.handle_helper.push_map(handle_map);

        // Only a `TABLESAMPLE` read keeps the full schema.
        let sample_info = table_ref.sample.as_ref().and_then(|sample| tidb_planner_tablesampler::new_table_sample_info(
            Some(sample),
            &Schema::new(schema_columns.clone()),
            if table_ref.partitions.is_empty() {
                table.partition_definition_ids()
            } else {
                table_ref
                    .partitions
                    .iter()
                    .filter_map(|name| {
                        table
                            .partition_definition_names()
                            .iter()
                            .position(|partition| partition_name_matches(partition, name))
                            .and_then(|index| table.partition_definition_ids().get(index).copied())
                    })
                    .collect()
            },
        ));
        // Go `b.isSampling = ds.SampleInfo != nil`: the data source built
        // last decides.
        self.is_sampling = sample_info.is_some();

        // Go `buildDataSource` reads `WritableCols()` for an UPDATE source and
        // `DeletableCols()` (then pruned) for a DELETE one; this read carries
        // the public columns only, so whether Go's `Columns` would hold a
        // column a running DDL has not published is kept for
        // `isPointGetConvertableSchema`.
        let dml_reads_non_public_columns = self.in_update_or_delete_stmt
            && if self.in_delete_stmt {
                delete_pruning::delete_read_keeps_non_public_column(table, self.delete_prune_has_fk.unwrap_or(false))
            } else {
                table
                    .table
                    .as_ref()
                    .is_some_and(|stored| stored.writable_columns().len() != table.columns.len())
            };
        let mut data_source = DataSource {
            base: self.base(DataSource::TYPE),
            table_info: table.table_info.clone(),
            table: table.table.clone(),
            table_as_name: as_name.as_deref().map(tidb_ast::Name::from),
            db_name: db_name.into(),
            physical_table_id: table.physical_table_id,
            sample_info,
            partition_def_idx: table.partition_def_idx,
            partition_names: table_ref.partitions.clone(),
            columns,
            table_columns: std::sync::Arc::new(table_columns),
            is_cluster_table: table.is_cluster_table,
            handle_cols,
            handle_is_int,
            common_handle_cols,
            common_handle_lens: table.common_handle_lens().clone(),
            used_hypo_tiflash_replica: hypo_tiflash_replica,
            is_for_update_read: self.is_for_update_read,
            dml_reads_non_public_columns,
            ast_index_hints: table_ref.hints.clone(),
            index_hints,
            index_merge_hints,
            force_no_index_lookup_push_down,
            ..DataSource::default()
        };
        // Go `getPossibleAccessPaths` (`:5042`): the ENUMERATION runs here,
        // filling the newborn path list — the table path plus one per public
        // index. Statistics derivation grows them later, as Go's
        // `deriveStatsByFilter` does.
        // Go `getPossibleAccessPaths`: a table without an available TiFlash
        // replica (a hypothetical one is available) blocks enforced MPP.
        match &table.tiflash_replica() {
            _ if hypo_tiflash_replica => {}
            None => self.raise_mpp_warning(&format!(
                "MPP mode may be blocked because there aren't tiflash replicas of table `{}`.",
                table.table_name()
            )),
            Some(replica) if !replica.available => self.raise_mpp_warning(&format!(
                "MPP mode may be blocked because tiflash replicas of table `{}` not ready.",
                table.table_name()
            )),
            Some(_) => {}
        }
        let public_paths = crate::access_path::get_possible_access_paths(
            table,
            self.ctx.optimizer_use_invisible_indexes(),
            self.source.latest_index_schema(),
            self.ctx.connection_id(),
            self.index_lookup_push_down_session.repeatable_read,
            self.is_for_update_read,
            &hypo_indexes,
            hypo_tiflash_replica,
        )?;
        let check_fd_latest_indexes = (!self.index_lookup_push_down_session.repeatable_read
            || self.is_for_update_read)
            && self.ctx.connection_id().is_some_and(|id| id > 0);
        if check_fd_latest_indexes {
            match tidb_planner_util_domainmisc::get_latest_index_info(
                self.source.latest_index_schema(),
                table.table_id(),
                0,
            ) {
                Ok((latest_indexes, true)) if self.is_for_update_read => {
                    data_source.fd_latest_public_index_ids = Some(
                        latest_indexes
                            .into_iter()
                            .flatten()
                            .filter_map(|(id, index)| index.read().is_public().then_some(id))
                            .collect(),
                    );
                }
                Ok(_) => {}
                Err(_) => data_source.fd_latest_index_lookup_failed = true,
            }
        }
        let ctx = self.ctx;
        let mut paths = crate::access_path::apply_table_index_hints(
            table,
            &public_paths,
            &table_ref.hints,
            &data_source.index_hints,
            table.is_partitioned() && self.partition_processor_enabled,
            data_source.force_no_index_lookup_push_down,
            self.index_lookup_push_down_session,
            self.tikv_in_isolation_read,
            &self.isolation_read_engines_value,
            &mut |code, message| ctx.append_warning(code, &message),
        )?;
        // Go `buildDataSource`: an index merge hint naming an index the
        // hinted paths no longer hold is dropped with a warning.
        let mut kept_index_merge_hints = Vec::new();
        for (hint, index_string) in std::mem::take(&mut data_source.index_merge_hints)
            .into_iter()
            .zip(index_merge_hint_strings)
        {
            let invalid = hint
                .index_names
                .iter()
                .filter(|name| {
                    !paths.iter().any(|path| match path.index_info() {
                        None => lower_name_matches(name, "primary"),
                        Some(index) => lower_name_matches(index.read().name.original(), name),
                    })
                })
                .cloned()
                .collect::<Vec<_>>();
            if invalid.is_empty() {
                kept_index_merge_hints.push(hint);
            } else {
                self.ctx.append_warning(
                    1815,
                    &format!(
                        "use_index_merge({index_string}) is inapplicable, check whether the \
                         indexes ({}) exist, or the indexes are conflicted with \
                         use_index/ignore_index/force_index hints.",
                        invalid.join(", ")
                    ),
                );
            }
        }
        data_source.index_merge_hints = kept_index_merge_hints;
        // "remain tikv access path to generate point get acceess path if
        // existed", Go issue 39543.
        let is_for_update_read_in_explicit_txn = self.is_for_update_read && self.ctx.txn_is_explicit();
        // "Skip storage engine check for CreateView."
        if !is_for_update_read_in_explicit_txn && !self.can_expand_ast {
            let isolation_read = crate::access_path::IsolationRead {
                tikv: self.tikv_in_isolation_read,
                tiflash: self.tiflash_in_isolation_read,
                value: self.isolation_read_engines_value.clone(),
                tiflash_engine_removed_due_to_strict_sql_mode: self.tiflash_engine_removed_due_to_strict_sql_mode,
            };
            crate::access_path::filter_path_by_isolation_read(
                &mut paths,
                &table.table_name(),
                &data_source.db_name,
                &isolation_read,
                self.mpp_warning_sink,
            )?;
        }
        // "FOR UPDATE reads in explicit transactions drop their TiFlash
        // paths later during physical optimization, so treat them as
        // missing one too."
        if self.ctx.enable_alternative_logical_plans()
            && (is_for_update_read_in_explicit_txn
                || !paths.iter().any(tidb_planner_util::path::AccessPath::is_tiflash_path))
        {
            if let Some(signals) = self.ctx.alternative_logical_plan_signals() {
                signals.missing_tiflash_path.store(true, std::sync::atomic::Ordering::Release);
            }
        }
        data_source.public_enumerated_paths = public_paths;
        data_source.all_possible_access_paths = paths;
        self.set_preferred_store_type(&mut data_source);
        if data_source.prefer_store_type != 0 {
            if let Some(signals) = self.ctx.alternative_logical_plan_signals() {
                signals.has_store_type_hint.store(true, std::sync::atomic::Ordering::Release);
            }
        }

        data_source
            .base
            .base
            .set_schema(Some(Schema::new(schema_columns)));
        data_source.base.base.set_output_names(names);
        data_source.initialize_index_columns();

        // boundary: `tableInfo.IsView()` / `IsSequence()` (`:5047`, `:5081`)
        // needs a handle this crate does not hold; see the module boundaries.

        // `:5335` "dirty := tableHasDirtyContent(...)": a table the open
        // transaction wrote, a local temporary table and a cached table are
        // read through a `LogicalUnionScan`. A partitioned table is dirty when
        // any partition is (Go checks each definition's id).
        // The logical id is asked too: a store that stages writes under the
        // logical table (this engine's `TxnStaging`) records a partition row
        // there, where Go's membuffer keys carry the partition's own id.
        let mut table_ids = vec![table.table_id()];
        table_ids.extend(table.partition_definition_ids().iter().copied());
        let dirty = self.source.table_has_dirty_content(&table_ids);
        if !(dirty || table.is_local_temporary() || table.is_cache_enabled()) {
            return Ok(LogicalPlan::DataSource(Box::new(data_source)));
        }
        let handle_cols = data_source.handle_cols.clone();
        let mut child = LogicalPlan::DataSource(Box::new(data_source));
        // Go `buildDataSource`: "Adding ExtraPhysTblIDCol for UnionScan
        // (transaction buffer handling)" -- one TableReader serves every
        // partition, so the rows carry the partition id the buffer is keyed by.
        // The union scan is built after the column, so its schema includes it.
        if !table.partition_definition_ids().is_empty()
            && self.opt_flag & flags::PARTITION_PROCESSOR == 0
        {
            self.set_extra_phys_tbl_id_cols(&mut child, &mut BTreeMap::new());
        }
        let mut union_scan = tidb_planner_core_operator_logicalop::LogicalUnionScan::new(
            self.base(tidb_planner_core_operator_logicalop::LogicalUnionScan::TYPE),
            handle_cols,
        );
        union_scan
            .base
            .base
            .set_schema_shared(child.schema_shared().cloned());
        union_scan.base.set_children(vec![child]);
        Ok(LogicalPlan::UnionScan(Box::new(union_scan)))
    }

    /// Go `setPreferredStoreType(ds, b.TableHints())`.
    fn set_preferred_store_type(&self, data_source: &mut DataSource) {
        let Some(plan_hints) = &self.plan_hints else {
            return;
        };
        // No READ_FROM_STORAGE hint: nothing below can match.
        {
            let hints = plan_hints.read().unwrap();
            if hints.tikv_tables.is_empty() && hints.tiflash_tables.is_empty() {
                return;
            }
        }
        let visible_table = data_source
            .table_as_name
            .clone()
            .unwrap_or_else(|| data_source.table_name());
        let table = tidb_hint::HintedTable {
            database_name: data_source.db_name.to_string(),
            table_name: visible_table.to_string(),
            select_offset: data_source.base.base.query_block_offset(),
            ..tidb_hint::HintedTable::default()
        };
        let isolation_engines = self.isolation_read_engines_display();
        let mut plan_hints = plan_hints.write().unwrap();

        if let Some(hinted) = plan_hints.prefer_tikv(Some(&table)) {
            if data_source.all_possible_access_paths.iter().any(|path| !path.is_tiflash_path()) {
                data_source.prefer_store_type |= PREFER_TIKV;
                self.raise_mpp_warning(&format!(
                    "MPP mode may be blocked because you have set a hint to read table `{}` from TiKV.",
                    hinted.table_name
                ));
                data_source
                    .prefer_partitions
                    .insert(PREFER_TIKV, hinted.partitions);
            } else {
                self.ctx.append_warning(
                    1815,
                    &format!(
                        "No available path for table {}.{} with the store type tikv of the hint /*+ read_from_storage */, please check the status of the table replica and variable value of tidb_isolation_read_engines({isolation_engines})",
                        data_source.db_name, data_source.table_name()
                    ),
                );
            }
        }

        if let Some(hinted) = plan_hints.if_prefer_tiflash(Some(&table)) {
            if data_source.prefer_store_type != 0 {
                self.ctx.append_warning(
                    1815,
                    &format!(
                        "Storage hints are conflict, you can only specify one storage type of table {}.{}",
                        tidb_mysql::to_lowercase(&table.database_name),
                        tidb_mysql::to_lowercase(&table.table_name)
                    ),
                );
                data_source.prefer_store_type = 0;
                return;
            }
            if data_source
                .all_possible_access_paths
                .iter()
                .any(|path| path.is_tiflash_path())
            {
                data_source.prefer_store_type |= PREFER_TIFLASH;
                data_source
                    .prefer_partitions
                    .insert(PREFER_TIFLASH, hinted.partitions);
            } else {
                self.ctx.append_warning(
                    1815,
                    &format!(
                        "No available path for table {}.{} with the store type tiflash of the hint /*+ read_from_storage */, please check the status of the table replica and variable value of tidb_isolation_read_engines({isolation_engines})",
                        data_source.db_name, data_source.table_name()
                    ),
                );
            }
        }
    }

    fn isolation_read_engines_display(&self) -> String {
        let mut engines = Vec::new();
        if self.tikv_in_isolation_read {
            engines.push("0:{}");
        }
        if self.tiflash_in_isolation_read {
            engines.push("1:{}");
        }
        if self.tidb_in_isolation_read {
            engines.push("2:{}");
        }
        format!("map[{}]", engines.join(" "))
    }

    /// Go `buildDataSource`'s `handleCols`: `NewIntHandleCols` over the
    /// integer handle's column, or `NewCommonHandleCols(tableInfo,
    /// primaryIdx, ...)` over the clustered key's columns; none for a table
    /// without one (a cluster table).
    fn plan_handle_cols(
        &self,
        table: &tidb_infoschema::table_source::SourceTable,
        handle_cols: &[Column],
        handle_is_int: bool,
    ) -> Option<HandleCols> {
        use tidb_planner_util::handle_cols::{CommonHandleCols, IntHandleCols};
        if handle_is_int {
            return handle_cols.first().map(|col| HandleCols::Int(IntHandleCols { col: col.clone() }));
        }
        let tbl_info = table.table_info.clone()?;
        let idx_info = tidb_table::tables::scan_from_infos::find_primary_index(&tbl_info.read())?;
        Some(HandleCols::Common(CommonHandleCols { tbl_info, idx_info, columns: handle_cols.to_vec() }))
    }

    fn table_field_name(
        &self,
        db_name: &str,
        original_table: &str,
        visible_table: &str,
        column_name: &str,
        not_explicit_usable: bool,
        hidden: bool,
    ) -> FieldName {
        FieldName {
            names: FieldNameMetadata {
                database: IdentifierMetadata::new(db_name),
                table: IdentifierMetadata::new(visible_table),
                original_table: IdentifierMetadata::new(original_table),
                column: IdentifierMetadata::new(column_name),
                original_column: IdentifierMetadata::new(column_name),
            },
            hidden,
            not_explicit_usable,
            redundant: false,
        }
    }

    /// Go `buildResultSetNode(ctx, node, isCTE)`
    /// (`logical_plan_builder.go:434`).
    ///
    /// Ported: the single-table arm and the join-wrapper unwrap. The DERIVED
    /// table arm (`:441-500`) pushes `outerSchemas`, hides
    /// `lateralOuterCount` entries and recurses into `buildSelect`; it is
    /// reachable here only when the subquery is a plain `SELECT`, which is
    /// what this batch builds.
    ///
    /// # Errors
    ///
    /// Any error from the arm that applies, or an unported `FROM` shape.
    pub fn build_result_set_node(&mut self, node: &JoinNode) -> Result<LogicalPlan, PlanError> {
        // Go `b.isCTE = isCTE` with `isCTE = false`: every FROM-clause node is
        // outside the CTE body proper, so a derived table's `MERGE()` there is
        // inapplicable.
        self.is_cte = false;
        // Go: "Mark that we are inside a result-set node so that derived-table
        // subqueries do not apply AT RESULT masking (the outer query needs
        // original values)."
        let saved_building_result_set_node = std::mem::replace(&mut self.building_result_set_node, true);
        let built = self.build_result_set_node_inner(node);
        self.building_result_set_node = saved_building_result_set_node;
        built
    }

    fn build_result_set_node_inner(&mut self, node: &JoinNode) -> Result<LogicalPlan, PlanError> {
        let (plan, is_table_name) = match node {
            JoinNode::Table(table_ref) => (self.build_data_source(table_ref)?, true),
            // Both the single-table wrapper (`Join{Right: nil}`) and a real
            // join go to `buildJoin` (`:736`), which unwraps the former
            // itself.
            JoinNode::Join(join) => return self.build_join(join),
            JoinNode::Derived {
                subquery,
                alias,
                lateral,
                column_names,
            } => (
                self.build_derived_source(subquery.as_ref(), alias.as_deref(), *lateral, column_names)?,
                false,
            ),
        };
        self.check_masking_policy_restrict_on_write_source(&plan, is_table_name)?;
        Ok(plan)
    }

    /// Go `buildResultSetNode`'s `*ast.TableSource` arm: "Derived tables,
    /// views and CTEs are SELECT sources of write statements. Plain
    /// target-table reads keep their ordinary write semantics. A table that
    /// is dirty in the transaction, or a cached table, is read through a
    /// LogicalUnionScan over its DataSource: still a base table."
    fn check_masking_policy_restrict_on_write_source(
        &mut self,
        plan: &LogicalPlan,
        is_table_name: bool,
    ) -> Result<(), PlanError> {
        if !self.in_update_or_delete_stmt {
            return Ok(());
        }
        let source = match plan {
            LogicalPlan::UnionScan(union_scan) if union_scan.base.children().len() == 1 => &union_scan.base.children()[0],
            other => other,
        };
        if is_table_name && matches!(source, LogicalPlan::DataSource(_)) {
            return Ok(());
        }
        let op = if self.in_delete_stmt {
            tidb_ast::MaskingPolicyRestrictOps::OP_DELETE_SELECT
        } else {
            tidb_ast::MaskingPolicyRestrictOps::OP_UPDATE_SELECT
        };
        self.check_masking_policy_restrict_on_select_plan(plan, op)
    }

    /// Go `buildSelection(ctx, p, where, aggMapper)`
    /// (`logical_plan_builder.go:1343`).
    ///
    /// # Errors
    ///
    /// The expression build error for any conjunct.
    pub fn build_selection(
        &mut self,
        plan: LogicalPlan,
        where_clause: &Expr,
        markers: &BTreeMap<MarkerKind, Vec<Column>>,
    ) -> Result<LogicalPlan, PlanError> {
        self.opt_flag |= flags::PREDICATE_PUSH_DOWN
            | flags::DERIVE_TOPN_FROM_WINDOW
            | flags::PREDICATE_SIMPLIFICATION;
        if self.cur_clause != ClauseCode::Having {
            self.cur_clause = ClauseCode::Where;
        }
        // Go allocates Selection before rewriting, even when constant
        // folding later returns TableDual or removes every condition.
        let selection_base = self.base(LogicalSelection::TYPE);
        let mut conditions = Vec::new();
        // Go's `splitWhere` decomposes the top-level AND chain before
        // expression rewriting. A filter subquery is itself lowered into a
        // semi-apply, so it must be recognized as an individual conjunct;
        // looking only at the complete AND expression sends
        // `a IN (SELECT ...) AND b = 1` through the scalar rewriter, which
        // deliberately refuses `Expr::InSubquery`.
        let conjuncts = {
            let mut out = Vec::new();
            let mut stack = vec![where_clause];
            while let Some(expr) = stack.pop() {
                match expr {
                    Expr::Paren(inner) => stack.push(inner),
                    Expr::Binary(tidb_ast::BinaryOp::LogicAnd, left, right) => {
                        stack.push(right);
                        stack.push(left);
                    }
                    other => out.push(other),
                }
            }
            out
        };
        let mut plan = plan;
        // Go rewrites the conjuncts IN ORDER (`buildSelection`'s
        // `for _, cond := range conditions`), and each rewrite may both
        // evaluate a subquery and grow the plan with an apply. Interleaving
        // the two lowering passes here keeps the statement-wide plan-column
        // allocator in Go's order: splitting them (every filter subquery
        // first) allocated a later `EXISTS` child's columns before an earlier
        // scalar child's.
        for conjunct in conjuncts {
            let len_before = plan.schema().map_or(0, Schema::len);
            let (next, lowered_filter) =
                self.lower_filter_subquery(plan, conjunct, markers, &mut conditions)?;
            plan = next;
            if lowered_filter {
                // A semi-join filters directly. A scalar semi-apply publishes
                // its predicate into conditions for the Selection below.
                hide_rewrite_columns(&mut plan, len_before);
                continue;
            }
            // Go `splitWhere(where)` splits the AST's top-level `AND` first,
            // then `SplitCNFItems` splits the built expression; the second
            // subsumes the first once every conjunct is built.
            let mut scratch = Self::clause_scratch(conjunct);
            let (next, lowered_scalar) = self.lower_scalar_subqueries(plan, &mut scratch)?;
            plan = next;
            hide_rewrite_columns(&mut plan, len_before);
            // Rule 3: both snapshots are taken before `plan` moves anywhere.
            let mut lowered_markers;
            let (schema, _) = snapshot_schema_and_names(&plan);
            let markers = if lowered_scalar {
                lowered_markers = markers.clone();
                lowered_markers.insert(MarkerKind::Column, schema.columns.clone());
                &lowered_markers
            } else {
                markers
            };
            let built = self.rewrite_scalar_with_plan(&scratch, &plan, markers)?;
            conditions.extend(into_cnf_items(built));
        }
        // Go folds the constants only after EVERY conjunct is rewritten, so
        // `WHERE 0 AND c = 10` still reports the unknown column.
        let mut kept = Vec::with_capacity(conditions.len());
        for item in conditions {
            if let Expression::Constant(constant) = &item {
                match constant_is_always_false(
                    constant,
                    self.ctx,
                    self.ignore_truncate_err_for_view_predicate_folding,
                )? {
                    // "If there is condition which is always false, return
                    // dual plan directly." (`:1381`)
                    Some(true) => {
                        return Ok(LogicalPlan::TableDual(Box::new(self.always_false_dual(&plan))));
                    }
                    // An always-true conjunct is dropped.
                    Some(false) => continue,
                    // Not decidable at plan time: keep it. Go's `useCache` arm.
                    None => {}
                }
            }
            kept.push(item);
        }
        if kept.is_empty() {
            return Ok(plan);
        }
        // Go `buildSelection` "check expr field types": a string-typed
        // conjunct whose IF/CASE/ELT returns an ENUM/SET branch is rebuilt
        // over DOUBLE-cast branches, so `WHERE elt(1, e)` tests the ENUM's
        // ordinal rather than its name.
        let build = tidb_expr::wrap_cast::ColumnsBuildContext(self.ctx);
        let kept = kept
            .into_iter()
            .map(|item| {
                let Some(item_type) = item
                    .static_type()
                    .filter(|ft| ft.eval_type() == tidb_datatype::EvalType::String)
                else {
                    return item;
                };
                let mut target = FieldType::new(FieldTypeCode::Double);
                target.add_flags(item_type.flags());
                target.set_flen(23); // Go `mysql.MaxRealWidth`
                target.set_decimal(tidb_datatype::UNSPECIFIED_LENGTH);
                // Go `types.SetBinChsClnFlag`.
                target.set_charset_name("binary");
                target.set_collation_name("binary");
                target.add_flags(tidb_datatype::FieldTypeFlags::BINARY);
                tidb_expr::wrap_cast::try_push_cast_into_control_function_for_hybrid_type(
                    &build, item, &target,
                )
            })
            .collect::<Vec<_>>();
        let mut selection = LogicalSelection::new(selection_base, kept);
        selection.base.set_children(vec![plan]);
        Ok(LogicalPlan::Selection(Box::new(selection)))
    }

    /// Go `unfoldWildStar(field, outputName, column)`
    /// (`logical_plan_builder.go:4115`), harvested from `tidb-executor`'s
    /// `driver.rs:2023-2050`.
    ///
    /// A hidden column, and any of the three EXTRA columns, is skipped by ID —
    /// which is why [`Self::build_data_source`] may append them without
    /// widening `SELECT *`.
    #[must_use]
    pub fn unfold_wild_star(
        wildcard: &[String],
        schema: &Schema,
        names: &[FieldName],
    ) -> Vec<ProjectionField> {
        let (db, table) = match wildcard {
            [table] => (None, Some(table.as_str())),
            [db, table] => (Some(db.as_str()), Some(table.as_str())),
            _ => (None, None),
        };
        let mut fields = Vec::new();
        for (index, name) in names.iter().enumerate() {
            let Some(column) = schema.columns.get(index) else {
                continue;
            };
            if column.is_hidden
                || column.id == EXTRA_HANDLE_ID
                || column.id == EXTRA_PHYS_TBL_ID
                || column.id == EXTRA_COMMIT_TS_ID
            {
                continue;
            }
            if db.is_some_and(|d| !lower_name_matches(&name.names.database.lower, d))
                || table.is_some_and(|t| !lower_name_matches(&name.names.table.lower, t))
            {
                continue;
            }
            let mut path = tidb_ast::NamePath::new();
            if !name.names.table.original.is_empty() {
                if !name.names.database.original.is_empty() {
                    path.push(name.names.database.original.as_str());
                }
                path.push(name.names.table.original.as_str());
            }
            path.push(name.names.column.original.as_str());
            fields.push(ProjectionField {
                default_name: None,
                window_spec_column: false,
                expr: Expr::Column(path),
                column_reference: true,
                alias: None,
                text: Some(name.names.column.original.to_string()),
                hidden: false,
            });
        }
        fields
    }

    /// Go `buildProjectionField(ctx, p, field, expr)`
    /// (`logical_plan_builder.go:1535`): the output NAME one select field
    /// produces.
    fn projection_field_name(
        field: &ProjectionField,
        names: &[FieldName],
        resolved_index: Option<usize>,
        correlated: bool,
    ) -> FieldName {
        if field.column_reference && correlated {
            if let Expr::Column(path) = &field.expr {
                let mut name =
                    FieldName::new(FieldNameMetadata {
                        column: IdentifierMetadata::new(field.alias.as_deref().unwrap_or_else(
                            || path.last().map(|part| part.as_str()).unwrap_or_default(),
                        )),
                        ..FieldNameMetadata::default()
                    });
                name.hidden = field.hidden;
                return name;
            }
        }
        // `:1537` "Field is a column reference": the origin names survive, and
        // only `ColName` takes the alias. Go tests the field's AST node
        // (`innerNode.(*ast.ColumnNameExpr)`), not the rewritten expression:
        // an aggregate field's rewritten `expr` is an `Expr::Column` marker
        // too, but Go names it from the field text.
        if let (true, Some(index)) = (field.column_reference, resolved_index) {
            if let Expr::Column(path) = &field.expr {
                let matches_path = |name: &FieldName| {
                    let column = lower_name_matches(
                        &name.names.column.lower,
                        path.last().map(|part| part.as_str()).unwrap_or_default(),
                    );
                    let table = path.len() < 2
                        || lower_name_matches(&name.names.table.lower, &path[path.len() - 2]);
                    let database = path.len() < 3
                        || lower_name_matches(&name.names.database.lower, &path[path.len() - 3]);
                    column && table && database
                };
                if let Some(origin) = names.iter().find(|name| matches_path(name)) {
                    let mut name = origin.clone();
                    // Go `buildProjectionFieldNameFromColumns`: `ColName` is
                    // the alias, else the column AS WRITTEN
                    // (`colNameField.Name.Name`), not the declared spelling.
                    name.names.column = IdentifierMetadata::new(
                        field
                            .alias
                            .as_deref()
                            .or_else(|| path.last().map(|part| part.as_str()))
                            .unwrap_or_default(),
                    );
                    name.redundant = false;
                    name.hidden = field.hidden;
                    return name;
                }
                if path.len() >= 2 {
                    let table = &path[path.len() - 2];
                    let column = path.last().expect("column path is non-empty");
                    let mut metadata = FieldNameMetadata {
                        column: IdentifierMetadata::new(column.as_str()),
                        table: IdentifierMetadata::new(table.as_str()),
                        original_table: IdentifierMetadata::new(table.as_str()),
                        original_column: IdentifierMetadata::new(column.as_str()),
                        ..FieldNameMetadata::default()
                    };
                    if path.len() >= 3 {
                        metadata.database = IdentifierMetadata::new(path[path.len() - 3].as_str());
                    }
                    let mut name = FieldName {
                        names: metadata,
                        ..FieldName::default()
                    };
                    if let Some(alias) = &field.alias {
                        name.names.column = IdentifierMetadata::new(alias);
                    }
                    name.hidden = field.hidden;
                    return name;
                }
            }
            if let Some(origin) = names.get(index) {
                let mut name = origin.clone();
                if let Some(alias) = &field.alias {
                    name.names.column = IdentifierMetadata::new(alias);
                } else if let Expr::Column(path) = &field.expr {
                    if let Some(written) = path.last() {
                        name.names.column = IdentifierMetadata::new(written.as_str());
                    }
                }
                name.redundant = false;
                name.hidden = field.hidden;
                return name;
            }
        }
        // `:1560` otherwise the name is the alias, else the field's own SOURCE
        // TEXT (Go `field.Text()`), else the restored expression
        // (`buildProjectionFieldNameFromExpressions`, `:1445`).
        let column_name = field
            .alias
            .clone()
            .or_else(|| field.default_name.clone())
            .or_else(|| field.text.clone())
            .unwrap_or_else(|| field.expr.restore());
        let mut name = FieldName::new(FieldNameMetadata {
            column: IdentifierMetadata::new(&column_name),
            ..FieldNameMetadata::default()
        });
        name.hidden = field.hidden;
        name
    }

    /// Go `buildProjection`'s wildcard pass (`:1790`), plus the per-field
    /// source text `buildProjectionFieldNameFromExpressions` reads.
    #[must_use]
    pub fn expand_fields(
        fields: &tidb_ast::SelectFieldList,
        schema: &Schema,
        names: &[FieldName],
    ) -> Vec<ProjectionField> {
        let mut expanded = Vec::with_capacity(fields.fields().len());
        for (index, field) in fields.fields().iter().enumerate() {
            match field {
                SelectField::Wildcard(path) => {
                    expanded.extend(Self::unfold_wild_star(path, schema, names));
                }
                SelectField::Expr { expr, alias } => expanded.push(ProjectionField {
                    default_name: Some(field_name::default_field_display_name(
                        fields, index, expr,
                    )),
                    window_spec_column: false,
                    expr: expr.clone(),
                    column_reference: matches!(
                        inner_from_parentheses_and_unary_plus(expr),
                        Expr::Column(_)
                    ),
                    alias: alias.as_deref().map(str::to_owned),
                    text: fields
                        .text(index)
                        .map(|bytes| tidb_hack::raw_bytes::bytes_to_str(bytes).into_owned())
                        .filter(|text| !text.is_empty()),
                    hidden: false,
                }),
            }
        }
        expanded
    }

    /// Wildcard expansion with the direct join node's `FullSchema` rule.
    /// Go's `unfoldWildStar` reads redundant qualified columns only when the
    /// current FROM plan is itself a `LogicalJoin`/`LogicalApply`; an inner
    /// join with an `ON` clause is wrapped in a `LogicalSelection`, which is a
    /// deliberate boundary and therefore exposes only the visible schema.
    ///
    /// Go `unfoldWildStar`'s error half: a wildcard that expands to no
    /// column is `ErrBadTable` (1051) naming the wildcard's table portion
    /// (`SELECT * FROM DUAL` answers "Unknown table ''").
    pub fn expand_fields_for_plan_checked(
        fields: &tidb_ast::SelectFieldList,
        plan: &LogicalPlan,
    ) -> Result<Vec<ProjectionField>, PlanError> {
        let (schema, names) = snapshot_schema_and_names(plan);
        let full = match plan {
            LogicalPlan::Join(join) => join
                .full_schema
                .as_ref()
                .map(|schema| (schema, join.full_names.as_slice())),
            LogicalPlan::Apply(apply) => apply
                .join
                .full_schema
                .as_ref()
                .map(|schema| (schema, apply.join.full_names.as_slice())),
            _ => None,
        };
        let mut expanded = Vec::with_capacity(fields.fields().len());
        for (index, field) in fields.fields().iter().enumerate() {
            match field {
                SelectField::Wildcard(path) => {
                    let (wildcard_schema, wildcard_names) = if !path.is_empty() {
                        full.map_or((&*schema, names.as_slice()), |(schema, names)| {
                            (schema, names)
                        })
                    } else {
                        (&*schema, names.as_slice())
                    };
                    let list = Self::unfold_wild_star(path, wildcard_schema, wildcard_names);
                    if list.is_empty() {
                        return Err(PlanError::from(
                            tidb_plannererrors::ERR_BAD_TABLE.gen_with_stack_by_args(
                                &[(path.last().map(String::as_str).unwrap_or("")).into()],
                            ),
                        ));
                    }
                    expanded.extend(list);
                }
                SelectField::Expr { expr, alias } => expanded.push(ProjectionField {
                    default_name: Some(field_name::default_field_display_name(
                        fields, index, expr,
                    )),
                    window_spec_column: false,
                    expr: expr.clone(),
                    column_reference: matches!(
                        inner_from_parentheses_and_unary_plus(expr),
                        Expr::Column(_)
                    ),
                    alias: alias.as_deref().map(str::to_owned),
                    text: fields
                        .text(index)
                        .map(|bytes| tidb_hack::raw_bytes::bytes_to_str(bytes).into_owned())
                        .filter(|text| !text.is_empty()),
                    hidden: false,
                }),
            }
        }
        Ok(expanded)
    }

    /// Go `resolveHavingAndOrderBy`'s ORDER BY half
    /// (`logical_plan_builder.go:2913`, over
    /// `havingWindowAndOrderbyExprResolver` at `:2723`), narrowed to the
    /// clauses this batch builds: no aggregate, no window, no HAVING.
    ///
    /// Harvested from `tidb-executor`'s `driver/clause_resolve.rs`, whose
    /// `resolveFromSelectFields` port already gets the PRECEDENCE right:
    ///
    /// 1. an unqualified name matching a select-list ALIAS wins;
    /// 2. then a select-list field that IS that column;
    /// 3. then the source scope — and a source column ORDER BY names but the
    ///    select list does not project becomes a HIDDEN extra projection
    ///    column, which `buildSelect`'s `:4640` trailing projection trims off.
    ///
    /// Each resolved item is rewritten to a [`marker`] in place of the
    /// resolved node: [`MarkerKind::Column`] for cases 1 and 2 (Go's
    /// `colMapper`), [`MarkerKind::OrderBy`] for case 3 (Go's `orderMap`).
    /// Both index the PROJECTION's schema, so [`Self::build_sort`] binds them
    /// with one map.
    #[must_use]
    pub fn resolve_order_by(
        items: &[tidb_ast::OrderItem],
        fields: &mut Vec<ProjectionField>,
        source_names: &[FieldName],
        source_full_names: Option<&[FieldName]>,
    ) -> Result<Vec<Expr>, PlanError> {
        let old_len = fields.len();
        let mut resolved = Vec::with_capacity(items.len());
        for item in items {
            let mut expr = item.expr.clone();
            // A bare integer is a POSITION, handled by `build_sort` against
            // the projection's own schema; leave it alone here.
            if Self::order_by_position(&expr).is_some() {
                resolved.push(expr);
                continue;
            }
            // GO never resolves an aggregate order-by term against the select
            // list (resolveFromSelectFields only takes a ColumnNameExpr), so
            // the term must not reuse a select field here either: the
            // Aggregate case of resolveHavingAndOrderBy (:2789) appends its
            // own hidden auxiliary field, and that widening is what fires the
            // :4620 trim (q42's `Column#77->Column#81`).
            // Go's `resolveFieldsFirst` for a top-level ORDER BY name:
            // `resolveFromSelectFields`, where a non-column alias wins at
            // once and two different columns sharing the name are ambiguous.
            if let Expr::Column(path) = &expr {
                if let Some(index) =
                    aggregation::resolve_from_select_fields(path, &fields[..old_len], false)?
                {
                    marker::substitute(&mut expr, PlanMarker::new(MarkerKind::Column, index));
                    resolved.push(expr);
                    continue;
                }
            }
            // Go's resolver prefers the source inside an expression, then
            // falls back to SELECT fields. Bind those fields to projection
            // columns so an alias's expression is not evaluated a second time.
            aggregation::visit_exprs(&mut expr, &mut |node| {
                if let Expr::Column(path) = node {
                    // GO resolves an order-by expression's columns from the
                    // SOURCE plan first (`resolveFieldsFirst` is false inside
                    // an order-by expression); a source column that is also a
                    // select field passes through the projection identically,
                    // so binding the field's marker is equivalent. A source
                    // column the select list does not project becomes an
                    // auxiliary field (GO :2841 resolveFromPlan) -- that is
                    // what widens the schema for q99's order-by substr.
                    // Go `resolveFromPlan` (`:2689`): a name the source's
                    // own output lacks may be the redundant side of a
                    // USING/NATURAL join, which only `FullNames` carries.
                    let Some(source) = find_field_name(source_names, path)
                        .map(|index| &source_names[index])
                        .or_else(|| {
                            let full = source_full_names?;
                            find_field_name(full, path).map(|index| &full[index])
                        })
                    else {
                        return true;
                    };
                    // Go `resolveFromPlan`: reuse a select field only when its
                    // column `colMatch`es the RESOLVED source name -- never an
                    // alias spelled like it (`select b as a ... order by a+0`
                    // sorts by the source `a`), and never a same-named column
                    // of another table (`order by r.id` over `select l.id,
                    // r.id` is `r.id`).
                    if let Some(index) = Self::find_column_field(source, &fields[..old_len]) {
                        marker::substitute(node, PlanMarker::new(MarkerKind::Column, index));
                        return true;
                    }
                    let index = fields.len();
                    fields.push(ProjectionField {
                        default_name: None,
                        window_spec_column: false,
                        expr: node.clone(),
                        column_reference: true,
                        alias: None,
                        text: None,
                        hidden: true,
                    });
                    marker::substitute(node, PlanMarker::new(MarkerKind::OrderBy, index));
                    return true;
                }
                if !aggregation::is_aggregate_call(node)
                    && !matches!(
                        node,
                        Expr::Window { .. } | Expr::Subquery(_) | Expr::Exists { .. }
                    )
                {
                    // GO's buildSort keeps a plain-function order-by term as an
                    // EXPRESSION over the projection's columns (q89's
                    // `sum_sales - avg_monthly_sales` sorts bare): it never
                    // widens the field list with the expression itself.
                    return false;
                }
                // Go `resolveHavingAndOrderBy`'s AggregateFuncExpr case
                // (`logical_plan_builder.go:2789`) appends EVERY aggregate
                // order-by term as a hidden auxiliary field without consulting
                // the select list; the aggregate itself is deduplicated later
                // (Go's aggIndexMap), so the extra field re-exports the same
                // agg output column. Reusing the select field here would keep
                // the schema 4-wide and the :4620 trim would never fire --
                // that trim is what renders q42's `Column#77->Column#81`.
                let index = if aggregation::is_aggregate_call(node) {
                    fields.push(ProjectionField {
                        default_name: None,
                        window_spec_column: false,
                        expr: node.clone(),
                        column_reference: matches!(node, Expr::Column(_)),
                        alias: None,
                        text: None,
                        hidden: true,
                    });
                    fields.len() - 1
                } else {
                    match fields.iter().position(|field| field.expr == *node) {
                        Some(index) => index,
                        None => {
                            fields.push(ProjectionField {
                                default_name: None,
                                window_spec_column: false,
                                expr: node.clone(),
                                column_reference: matches!(node, Expr::Column(_)),
                                alias: None,
                                text: None,
                                hidden: true,
                            });
                            fields.len() - 1
                        }
                    }
                };
                marker::substitute(node, PlanMarker::new(MarkerKind::OrderBy, index));
                true
            });
            resolved.push(expr);
        }
        Ok(resolved)
    }

    /// Go `resolveFromPlan`'s select-field reuse: a field whose expression is
    /// a column that `colMatch`es the resolved source name -- each qualifier
    /// the field spells must equal the source's, and the names must agree. A
    /// pass-through field keeps its alias (`select i_brand_id brand_id ...
    /// order by i_brand_id`, q19/q71) and is still reused rather than
    /// duplicated by an auxiliary column.
    fn find_column_field(source: &FieldName, fields: &[ProjectionField]) -> Option<usize> {
        fields.iter().position(|field| {
            let Expr::Column(path) = &field.expr else {
                return false;
            };
            let (database, table, column) = match path.as_slice() {
                [column] => (None, None, column),
                [table, column] => (None, Some(table), column),
                [database, table, column] => (Some(database), Some(table), column),
                _ => return false,
            };
            lower_name_matches(&source.names.column.lower, column)
                && table.is_none_or(|table| lower_name_matches(&source.names.table.lower, table))
                && database.is_none_or(|database| {
                    lower_name_matches(&source.names.database.lower, database)
                })
        })
    }

    /// Go `buildProjection(ctx, p, fields, mapper, windowMapper, ...)`
    /// (`logical_plan_builder.go:1767`), returning the projection and the
    /// expressions Go's second result carries.
    ///
    /// Go's `considerWindow` form is [`Self::build_projection_consider_window`]
    /// and its `expandGenerateColumn` form is the main SELECT's call of
    /// [`Self::build_projection_with_order_by`]. Go's third result `oldLen` is
    /// the caller's here, because it is the caller ([`Self::resolve_order_by`])
    /// that appends the hidden fields past it.
    ///
    /// # Errors
    ///
    /// The expression build error for any field.
    pub fn build_projection(
        &mut self,
        plan: LogicalPlan,
        fields: &[ProjectionField],
        markers: &BTreeMap<MarkerKind, Vec<Column>>,
    ) -> Result<(LogicalPlan, Vec<Expression>), PlanError> {
        self.build_projection_with_order_by(plan, fields, markers, None, false)
    }

    /// [`Self::build_projection`] with the `[from, to)` slice of fields
    /// [`Self::resolve_order_by`] appended. Go resolves those with its
    /// dedicated `orderByResolver` (`curClause = orderByClause`), so an
    /// unknown name there is reported `in 'order clause'` rather than
    /// `in 'field list'`.
    ///
    /// `expand_generate_column` is Go's flag of that name, set when the
    /// SELECT has an ORDER BY.
    fn build_projection_with_order_by(
        &mut self,
        plan: LogicalPlan,
        fields: &[ProjectionField],
        markers: &BTreeMap<MarkerKind, Vec<Column>>,
        order_by_range: Option<(usize, usize)>,
        expand_generate_column: bool,
    ) -> Result<(LogicalPlan, Vec<Expression>), PlanError> {
        // Go: index the names the field rewriters resolve against once,
        // instead of scanning them for every column reference in the fields
        // (`defer` restores the enclosing projection's index).
        let input_names = rewriter_names(&plan);
        let index = (fields.len() >= PROJ_NAME_INDEX_THRESHOLD && input_names.len() >= PROJ_NAME_INDEX_THRESHOLD)
            .then(|| tidb_expr::FieldNameIndex::new(input_names));
        let old_proj_name_index = std::mem::replace(&mut self.proj_name_index, index);
        let result =
            self.build_projection_fields(plan, fields, markers, order_by_range, expand_generate_column);
        self.proj_name_index = old_proj_name_index;
        result
    }

    /// The body of Go `buildProjection` the name index's `defer` wraps.
    fn build_projection_fields(
        &mut self,
        plan: LogicalPlan,
        fields: &[ProjectionField],
        markers: &BTreeMap<MarkerKind, Vec<Column>>,
        order_by_range: Option<(usize, usize)>,
        expand_generate_column: bool,
    ) -> Result<(LogicalPlan, Vec<Expression>), PlanError> {
        self.opt_flag |= flags::ELIMINATE_PROJECTION;
        let mut plan = plan;
        let (_, initial_names) = snapshot_schema_and_names(&plan);
        // Go `b.allNames = append(b.allNames, p.OutputNames())` (`:1782`),
        // which `evalDefaultExpr` later searches.
        self.all_names.push(initial_names);

        // Go `buildProjection` creates `proj := LogicalProjection{...}.Init(...)`
        // BEFORE it rewrites the select fields, so the projection's plan id
        // precedes every id a scalar subquery in the list allocates.
        let projection_base = self.base(LogicalProjection::TYPE);
        let mut exprs = Vec::with_capacity(fields.len());
        let mut projection_columns = Vec::with_capacity(fields.len());
        let mut projection_names = Vec::with_capacity(fields.len());
        for (field_index, field) in fields.iter().enumerate() {
            self.cur_clause = match order_by_range {
                Some((from, to)) if (from..to).contains(&field_index) => ClauseCode::OrderBy,
                _ => ClauseCode::FieldList,
            };
            let mut scratch = Self::clause_scratch(&field.expr);
            // `:1786` "when we build the projection for select fields, we need
            // to skip the window function ... we add fake placeholders for
            // window functions. These fake placeholders will be erased in
            // column pruning." This is Go's `!considerWindow &&
            // isWindowFuncField` arm; the real column arrives in
            // [`Self::build_projection_consider_window`].
            let built = if aggregation::has_window_flag(&scratch) {
                Expression::Constant(Constant::new_zero())
            } else {
                // Go `rewriteWithPreprocess` returns both the rewritten
                // expression and `np`, because a scalar subquery inserts an
                // Apply into the projection's child. Each later field is
                // rewritten against that updated child.
                let plan_len = plan.schema().map_or(0, Schema::len);
                let (mut next_plan, _) = self.lower_scalar_subqueries(plan, &mut scratch)?;
                hide_rewrite_columns(&mut next_plan, plan_len);
                plan = next_plan;
                // Only a field carrying a column marker (an ORDER BY / HAVING
                // auxiliary field) reads the plan's columns through the map;
                // the others rewrite against `markers` as they are.
                let mut has_column_marker = false;
                aggregation::visit_exprs(&mut scratch, &mut |node| {
                    has_column_marker |= PlanMarker::index_of_kind(node, MarkerKind::Column).is_some();
                    has_column_marker
                });
                let column_markers;
                let current_markers = if has_column_marker {
                    let mut with_columns = markers.clone();
                    with_columns.insert(
                        MarkerKind::Column,
                        plan.schema().map(|schema| schema.columns.clone()).unwrap_or_default(),
                    );
                    column_markers = with_columns;
                    &column_markers
                } else {
                    markers
                };
                // Go `rewriteWithPreprocess`: a field-list expression over a
                // plan that reads a masked table keeps its column
                // dependencies (`preserveMaskingDependencies`, built under
                // `maskingProjectionBuildContext`), since a policy can make a
                // NOT NULL column NULL.
                let preserve = self.cur_clause == ClauseCode::FieldList && self.masking_enabled(&[&plan])?;
                if preserve && self.masking_sources.is_none() {
                    self.masking_sources = Some(tidb_expr::substitute_source::SubstituteSources::default());
                }
                let _skip_not_null = tidb_expr::constant_fold::skip_not_null_folding_scope(preserve);
                let saved_preserve = self.preserve_masking_dependencies.replace(preserve);
                let rewritten = self.rewrite_scalar_with_plan(&scratch, &plan, current_markers);
                self.preserve_masking_dependencies.set(saved_preserve);
                rewritten?
            };
            let built = self.replace_grouping_func(built);
            let (_, names) = snapshot_schema_and_names(&plan);
            let resolved_index = match &built {
                Expression::Column(column) => usize::try_from(column.index).ok(),
                _ => None,
            };
            let name = Self::projection_field_name(
                field,
                &names,
                resolved_index,
                matches!(&built, Expression::CorrelatedColumn(_)),
            );
            // Go `buildProjectionField`: a rewritten Column is the projection
            // output column itself. Only a computed expression allocates a
            // fresh UniqueID. Preserving this identity is also what lets an
            // IndexJoinRuntimeProp pass through a derived-table projection
            // and still match the underlying data-source key.
            let mut output = match &built {
                Expression::Column(column) => column.clone(),
                _ => {
                    let ret_type = built
                        .static_type()
                        .cloned()
                        .unwrap_or_else(|| FieldType::new(FieldTypeCode::LongLong));
                    let mut column = Column::new(self.column_ids.alloc(), ret_type);
                    // Go `buildProjectionField`:
                    // `newCol.SetCoercibility(expr.Coercibility())`, so a
                    // `COLLATE`d field stays EXPLICIT for a UNION above.
                    column
                        .collation
                        .set_coercibility(tidb_expr::collation_derive::coercibility_of(&built));
                    // Go `buildProjectionField`'s `CorrelatedColUniqueID`: a
                    // projected outer column remembers which one it is, so the
                    // Apply above can equate the two for functional
                    // dependencies (`select (select t1.a from t2) from t1`).
                    if let Expression::CorrelatedColumn(correlated) = &built {
                        column.correlated_col_unique_id = correlated.column.unique_id;
                    }
                    column
                }
            };
            output.index = projection_columns.len() as i64;
            // Go `buildProjectionField`: a column reference is returned
            // UNCHANGED (keeping its own `OrigName`), and a computed
            // expression's fresh `Column` is built with NO `OrigName`. The
            // alias lives on the `FieldName`, never on the column, which is
            // why EXPLAIN prints `expr->Column#N` rather than the alias.
            output.is_hidden = field.hidden;
            projection_columns.push(output);
            projection_names.push(name);
            exprs.push(built);
        }

        self.implicit_project_grouping_set_cols(
            &mut projection_columns,
            &mut projection_names,
            &mut exprs,
        );
        if expand_generate_column {
            // Go `buildProjection` (`:1843`): "add c into the projection so
            // that we can replace a+1 with c" -- each indexed virtual
            // generated column the child produces, as its own expression, so
            // `GcSubstituter` can substitute an ORDER BY expression above.
            let mut candidates = Vec::new();
            crate::rule::rule_generate_column_substitute::collect_generate_column(
                &plan,
                &mut candidates,
                self.enable_unsafe_substitute,
            );
            let (child_schema, child_names) = snapshot_schema_and_names(&plan);
            for (expr, column) in candidates {
                let Ok(child_index) = usize::try_from(child_schema.column_index(&column)) else {
                    continue;
                };
                if projection_columns
                    .iter()
                    .any(|projected| projected.unique_id == column.unique_id)
                {
                    continue;
                }
                let mut output = column;
                output.index = projection_columns.len() as i64;
                projection_columns.push(output);
                projection_names.push(child_names[child_index].clone());
                exprs.push(expr);
            }
        }
        let mut projection = LogicalProjection::new(projection_base, exprs.clone());
        projection.fd_expression_ids_registered = self.new_only_full_group_by_check;
        projection.base.set_children(vec![plan]);
        projection
            .base
            .base
            .set_schema(Some(Schema::new(projection_columns)));
        projection.base.base.set_output_names(projection_names);
        // "delay the only-full-group-by-check in create view statement to
        // later query."
        if !self.is_create_view && self.new_only_full_group_by_check && self.only_full_group_by {
            projection_group_check::check(&mut projection, fields, order_by_range)?;
        }
        Ok((LogicalPlan::Projection(Box::new(projection)), exprs))
    }

    /// Go `buildProjection(..., considerWindow = true)`
    /// (`logical_plan_builder.go:1767`, the `:1791` arm): the projection
    /// `buildSelect` builds a SECOND time, once the window operators exist.
    ///
    /// Go's rule, quoted at `:1786`: "When `considerWindow` is true, all the
    /// non-window fields have been built, so we just use the schema columns."
    /// A field that carries no window call therefore becomes the child's
    /// column at the SAME index — never a re-rewrite, which would fail because
    /// the first projection already renamed it. Only a field carrying a
    /// [`marker::MarkerKind::Window`] marker is rewritten, and that marker
    /// resolves to the `LogicalWindow`'s own output column.
    ///
    /// # Errors
    ///
    /// The expression build error for any window-carrying field.
    fn build_projection_consider_window(
        &mut self,
        plan: LogicalPlan,
        fields: &[ProjectionField],
        markers: &BTreeMap<MarkerKind, Vec<Column>>,
    ) -> Result<LogicalPlan, PlanError> {
        self.opt_flag |= flags::ELIMINATE_PROJECTION;
        self.cur_clause = ClauseCode::FieldList;
        let (schema, names) = snapshot_schema_and_names(&plan);

        let mut exprs = Vec::with_capacity(fields.len());
        let mut projection_columns = Vec::with_capacity(fields.len());
        let mut projection_names = Vec::with_capacity(fields.len());
        for (index, field) in fields.iter().enumerate() {
            // A window SPEC (partition/order) column duplicate exists only to
            // bind the spec's reference; the window reads it from its own
            // child. Go master never appends such a field, so its
            // window-stage projection does not emit one either.
            if field.window_spec_column {
                continue;
            }
            // Go `ast.HasWindowFlag(field.Expr)`: the field CONTAINS a window
            // call, at any depth. After [`window::extract_window_funcs`] the
            // call is a marker, so the test is over markers.
            if !window::expr_carries_window_marker(&field.expr) {
                let Some(column) = schema.columns.get(index) else {
                    return Err(PlanError::internal(
                        "the window stage's child lost a select-list column",
                    ));
                };
                let mut column = column.clone();
                column.index = index as i64;
                exprs.push(Expression::Column(column.clone()));
                projection_columns.push(column);
                projection_names.push(names.get(index).cloned().unwrap_or_default());
                continue;
            }
            // Go `rewriteWithPreprocess`'s `preserveMaskingDependencies`.
            let preserve = self.masking_enabled(&[&plan])?;
            if preserve && self.masking_sources.is_none() {
                self.masking_sources = Some(tidb_expr::substitute_source::SubstituteSources::default());
            }
            let skip_not_null = tidb_expr::constant_fold::skip_not_null_folding_scope(preserve);
            let saved_preserve = self.preserve_masking_dependencies.replace(preserve);
            let built = self.rewrite_scalar_with_plan(&field.expr, &plan, markers);
            self.preserve_masking_dependencies.set(saved_preserve);
            drop(skip_not_null);
            let built = built?;
            let built = self.replace_grouping_func(built);
            let resolved_index = match &built {
                Expression::Column(column) => usize::try_from(column.index).ok(),
                _ => None,
            };
            let name = Self::projection_field_name(
                field,
                &names,
                resolved_index,
                matches!(&built, Expression::CorrelatedColumn(_)),
            );
            // Go `buildProjectionField` (`logical_plan_builder.go:1591`): a
            // rewritten Column -- here the window operator's own output --
            // is the projection column itself and draws no id.
            let mut output = if let Expression::Column(column) = &built {
                column.clone()
            } else {
                let ret_type = built
                    .static_type()
                    .cloned()
                    .unwrap_or_else(|| FieldType::new(FieldTypeCode::LongLong));
                // Go `buildProjectionField` (`logical_plan_builder.go:1601`): a
                // computed expression's fresh column carries NO `OrigName` — the
                // alias lives on the `FieldName` only, so `EXPLAIN` renders
                // `expr->Column#N` instead of the user alias.
                let mut column = Column::new(self.column_ids.alloc(), ret_type);
                if let Expression::CorrelatedColumn(correlated) = &built {
                    column.correlated_col_unique_id = correlated.column.unique_id;
                }
                column
            };
            output.index = projection_columns.len() as i64;
            output.is_hidden = field.hidden;
            projection_columns.push(output);
            projection_names.push(name);
            exprs.push(built);
        }

        self.implicit_project_grouping_set_cols(
            &mut projection_columns,
            &mut projection_names,
            &mut exprs,
        );
        let mut projection = LogicalProjection::new(self.base(LogicalProjection::TYPE), exprs);
        projection.fd_expression_ids_registered = self.new_only_full_group_by_check;
        projection.base.set_children(vec![plan]);
        projection
            .base
            .base
            .set_schema(Some(Schema::new(projection_columns)));
        projection.base.base.set_output_names(projection_names);
        if !self.is_create_view && self.new_only_full_group_by_check && self.only_full_group_by {
            projection_group_check::check(&mut projection, fields, None)?;
        }
        Ok(LogicalPlan::Projection(Box::new(projection)))
    }

    /// Go `buildSelect`'s trailing projection (`logical_plan_builder.go:4640`):
    /// "if oldLen != p.Schema().Len()", trim the hidden ORDER BY / HAVING
    /// columns back off the output.
    fn build_trim_projection(&mut self, plan: LogicalPlan, old_len: usize) -> LogicalPlan {
        let (schema, names) = snapshot_schema_and_names(&plan);
        let exprs: Vec<Expression> = schema
            .columns
            .iter()
            .take(old_len)
            .enumerate()
            .map(|(index, column)| {
                let mut column = column.clone();
                column.index = index as i64;
                Expression::Column(column)
            })
            .collect();
        // Go `:4614`: "for _, col := range schema.Columns { col.UniqueID =
        // AllocPlanColumnID() }". The trimmed output columns are FRESH plan
        // columns carrying the kept names, which is what makes EXPLAIN print
        // `Column#14->Column#27` for an aggregate output that this projection
        // re-exports. Like Go's `Schema.Clone`, the column keeps a populated
        // `hashcode` cache under its new id, which the projection eliminator
        // later resolves through (see `replace_grouping_expr`).
        let mut kept_columns: Vec<Column> = schema.columns.iter().take(old_len).cloned().collect();
        for column in &mut kept_columns {
            column.unique_id = self.column_ids.alloc();
        }
        let kept_names: Vec<FieldName> = names.iter().take(old_len).cloned().collect();
        let mut projection = LogicalProjection::new(self.base(LogicalProjection::TYPE), exprs);
        projection.base.set_children(vec![plan]);
        projection
            .base
            .base
            .set_schema(Some(Schema::new(kept_columns)));
        projection.base.base.set_output_names(kept_names);
        LogicalPlan::Projection(Box::new(projection))
    }

    /// Go `buildSort(ctx, p, byItems, aggMapper, windowMapper)`
    /// (`logical_plan_builder.go:2399`).
    ///
    /// `itemTransformer` (`:2380`) turns a bare integer into a select-list
    /// POSITION; that is ported here as [`Self::order_by_position`], since a
    /// positional ORDER BY is otherwise silently a constant.
    ///
    /// # Errors
    ///
    /// The expression build error for any item, or an out-of-range position.
    pub fn build_sort(
        &mut self,
        mut plan: LogicalPlan,
        items: &[tidb_ast::OrderItem],
        markers: &BTreeMap<MarkerKind, Vec<Column>>,
    ) -> Result<LogicalPlan, PlanError> {
        // Go `buildSortWithCheck`: a sort over a UNION ALL resolves its items
        // in the global ORDER clause.
        self.cur_clause = if matches!(plan, LogicalPlan::UnionAll(_)) {
            ClauseCode::GlobalOrderBy
        } else {
            ClauseCode::OrderBy
        };
        let (schema, _) = snapshot_schema_and_names(&plan);

        let mut by_items = Vec::with_capacity(items.len());
        for item in items {
            let scratch = Self::clause_scratch(&item.expr);
            let mut built = match Self::order_by_position(&scratch) {
                Some(position) => {
                    // Go `positionToScalarFunc`: a position naming a hidden
                    // column -- an expression index's, which
                    // `expandGenerateColumn` may have projected -- is unknown.
                    // (This tier also marks auxiliary fields hidden; Go does
                    // not, and they stay addressable.)
                    let column = position
                        .checked_sub(1)
                        .and_then(|index| schema.columns.get(index))
                        .filter(|column| !(column.is_hidden && column.virtual_expr.is_some()))
                        .ok_or_else(|| {
                            PlanError::from(
                                tidb_plannererrors::ERR_UNKNOWN_COLUMN
                                    .gen_with_stack_by_args(&[
                                        tidb_hack::go_to_lower(position.to_string()).into(),
                                        "order clause".into(),
                                    ]),
                            )
                        })?;
                    let mut column = column.clone();
                    column.index = position as i64 - 1;
                    Expression::Column(column)
                }
                None => {
                    // Go `buildSort`: `newExpr, np, err := b.rewrite(ctx,
                    // item.Expr, p, aggMapper, true); p = np` -- a subquery
                    // in the by-item becomes an Apply below the sort (the
                    // set operation's ORDER BY; a SELECT's ORDER BY already
                    // moved its subqueries into auxiliary fields).
                    let mut scratch = scratch;
                    let (next, lowered) = self.lower_scalar_subqueries(plan, &mut scratch)?;
                    plan = next;
                    if lowered {
                        let mut lowered_markers = markers.clone();
                        let (grown, _) = snapshot_schema_and_names(&plan);
                        lowered_markers.insert(MarkerKind::Column, grown.columns.clone());
                        self.rewrite_scalar_with_plan(&scratch, &plan, &lowered_markers)?
                    } else {
                        self.rewrite_scalar_with_plan(&scratch, &plan, markers)?
                    }
                }
            };
            // go's ORDER BY rewrite keeps the explicit COLLATE on the by-item's
            // RetType: the sort compares the key under the item's own
            // collation, which the COLLATE wrote (oracle g-collation: ORDER
            // BY a COLLATE utf8mb4_general_ci over a utf8mb4_bin column
            // orders 'Ä' with the a-group weights). The rewrite's marker
            // substitution can replace the by-item with a schema-column
            // reference whose RetType is the column's own (binary) — re-apply
            // the item's explicit collation on the built expression.
            let mut unwrapped = &item.expr;
            while let Expr::Paren(inner) = unwrapped {
                unwrapped = inner;
            }
            if let Expr::Collate { collation, .. } = unwrapped {
                if let Some(collation) =
                    tidb_charset::Collation::from_name(&collation.to_ascii_lowercase())
                {
                    // go's `SetCollationExpr` (`expression_rewriter.go:1311`):
                    // a COLUMN (or JSON) arg wraps a CAST so the original
                    // FieldType stays untouched; constants and scalar
                    // functions mutate in place. The cast matters for
                    // PLANNING, not just evaluation: the by-item becomes a
                    // non-column expression, which is what stops go's
                    // `getPhysLimits` (`GetPropByOrderByItems`) from offering
                    // a plain Sort+Limit — the ORDER BY rides a TopN and its
                    // cop heap instead (oracle g-collation: ORDER BY a
                    // COLLATE utf8mb4_general_ci over a utf8mb4_bin column
                    // draws Ä,A,a from the push-built heap; a full stable
                    // sort draws scan-order a,A,Ä).
                    let is_json = built
                        .static_type()
                        .is_some_and(|ft| ft.code() == tidb_datatype::FieldTypeCode::Json);
                    let is_enum_set = built.static_type().is_some_and(|ft| {
                        matches!(
                            ft.code(),
                            tidb_datatype::FieldTypeCode::Enum
                                | tidb_datatype::FieldTypeCode::Set
                        )
                    });
                    if is_enum_set {
                        return Err(PlanError::from(EvalError::Unsupported(
                            "use collate clause for enum or set",
                        )));
                    }
                    if matches!(built, Expression::Column(_)) || is_json {
                        let mut expr_type = built.static_type().cloned().unwrap_or_else(|| {
                            tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::VarString)
                        });
                        if is_json {
                            // go: a JSON arg casts to LongBlob under utf8mb4.
                            expr_type = tidb_datatype::FieldType::new(
                                tidb_datatype::FieldTypeCode::LongBlob,
                            );
                        }
                        expr_type.set_charset_name(
                            tidb_expr::collation_derive::charset_of_collation(collation),
                        );
                        expr_type.set_collation_name(collation.name());
                        built = tidb_expr::wrap_cast::build_cast_function(
                            &tidb_expr::wrap_cast::ColumnsBuildContext(self.ctx),
                            built,
                            expr_type,
                        )?;
                        // go sets CoercibilityExplicit plus the cast's own
                        // charset/collation on the casted node.
                        tidb_expr::collation_derive::set_explicit_collation(
                            &mut built,
                            collation,
                        );
                    } else {
                        // For constants and scalar functions the collation
                        // sets in place (go mutates the arg's FieldType).
                        tidb_expr::collation_derive::set_explicit_collation(
                            &mut built,
                            collation,
                        );
                    }
                }
            }
            by_items.push(ByItems::new(built, item.desc));
        }

        let mut sort = LogicalSort::new(self.base(LogicalSort::TYPE), by_items);
        sort.base.set_children(vec![plan]);
        Ok(LogicalPlan::Sort(Box::new(sort)))
    }

    /// Go `itemTransformer.Leave` (`logical_plan_builder.go:2380`): a bare
    /// integer literal in ORDER BY is a 1-based select-list position. The
    /// parser's `parseByItems` makes a position of every `ValueExpr` whose
    /// value is an int64, which `TRUE`/`FALSE` are (1/0).
    #[must_use]
    pub fn order_by_position(expr: &Expr) -> Option<usize> {
        match expr {
            Expr::Int(digits) => digits.parse().ok(),
            Expr::Bool(value) => Some(usize::from(*value)),
            _ => None,
        }
    }

    /// Go `buildLimit(src, limit)` (`logical_plan_builder.go:2569`).
    ///
    /// # Errors
    ///
    /// A `LIMIT` whose operand is not a non-negative integer literal — Go's
    /// `extractLimitCountOffset` raises `ErrWrongArguments` there, and a
    /// parameter marker needs the execute-time binding this crate has no
    /// access to.
    /// Whether a `FOR UPDATE OF` target names a CTE reference in this
    /// SELECT's FROM clause, by its alias or, unaliased, its name: Go's
    /// `lockSelectCtx.collect` records each FROM `TableName`, and a derived
    /// table is not one.
    fn from_names_cte_reference(&self, from: Option<&tidb_ast::Join>, target: &[tidb_ast::Name]) -> bool {
        fn table_refs<'a>(join: &'a tidb_ast::Join, out: &mut Vec<&'a tidb_ast::TableRef>) {
            for node in std::iter::once(&join.left).chain(join.right.as_ref()) {
                match node {
                    tidb_ast::JoinNode::Table(table) => out.push(table),
                    tidb_ast::JoinNode::Join(join) => table_refs(join, out),
                    tidb_ast::JoinNode::Derived { .. } => {}
                }
            }
        }
        let ([target], Some(from)) = (target, from) else {
            return false;
        };
        let mut refs = Vec::new();
        table_refs(from, &mut refs);
        refs.iter().any(|table| {
            let [name] = table.name.as_slice() else {
                return false;
            };
            let is_cte = self
                .outer_ctes
                .iter()
                .any(|cte| lower_name_matches(&cte.name, name));
            is_cte && lower_name_matches(table.alias.as_deref().unwrap_or(name), target)
        })
    }

    /// Go's `if b.buildingCTE { b.outerCTEs[len(b.outerCTEs)-1]
    /// .containRecursiveForbiddenOperator = true }`, which aggregation,
    /// DISTINCT, ORDER BY, LIMIT and window functions each run: a CTE whose
    /// body has one is never inlined into a recursive part
    /// (`computeCTEInlineFlag`).
    pub(crate) fn mark_cte_recursive_forbidden_operator(&mut self) {
        if self.building_cte {
            if let Some(cte) = self.outer_ctes.last_mut() {
                cte.contain_recursive_forbidden_operator = true;
            }
        }
    }

    /// Go `buildLimit`.
    pub fn build_limit(
        &mut self,
        plan: LogicalPlan,
        limit: &Limit,
    ) -> Result<LogicalPlan, PlanError> {
        // Go `buildLimit`: "flag it if cte contain limit".
        self.mark_cte_recursive_forbidden_operator();
        // go pushes the TopN down and the coprocessor sorts each by-item
        // under the by-item's OWN RetType collation -- the explicit COLLATE
        // rides. The in-process cop sort reads the scan column's collation
        // instead, so an ORDER BY whose by-item collation differs from the
        // scan column's keeps the sort at the root, whose comparator is
        // collation-aware (oracle g-collation: ORDER BY a COLLATE
        // utf8mb4_general_ci LIMIT 3 over a utf8mb4_bin column orders 'Ä'
        // with the a-group weights, not the raw-byte order that puts it
        // after 'b').
        let collate_blocked = match &plan {
            tidb_planner_core_operator_logicalop::LogicalPlan::Sort(sort) => {
                let Some(child) = sort.base.children().first() else {
                    return Err(PlanError::internal("a sort has no child"));
                };
                sort.by_items.iter().any(|item| match &item.expr {
                    tidb_expr::expression::Expression::Column(column) => {
                        let by_collation = column
                            .ret_type
                            .as_deref()
                            .map(|ft| ft.collation_name().to_ascii_lowercase());
                        let child_collation = child
                            .schema()
                            .and_then(|schema| {
                                schema
                                    .columns
                                    .iter()
                                    .find(|candidate| candidate.unique_id == column.unique_id)
                                    .cloned()
                            })
                            .and_then(|candidate| candidate.ret_type)
                            .map(|ft| ft.collation_name().to_ascii_lowercase());
                        by_collation.is_some() && by_collation != child_collation
                    }
                    _ => false,
                })
            }
            _ => false,
        };
        if !collate_blocked {
            self.opt_flag |= flags::PUSH_DOWN_TOPN;
        }
        let offset = match &limit.offset {
            Some(expr) => Self::limit_value(expr)?,
            None => 0,
        };
        let mut count = Self::limit_value(&limit.count)?;
        // `:2582` "If `offset+count` overflows uint64, we should use the max
        // value."
        if count > u64::MAX - offset {
            count = u64::MAX - offset;
        }
        if offset.saturating_add(count) == 0 {
            // `:2588` an empty limit becomes a zero-row dual carrying the
            // source's schema. Rule 3 applies.
            let (schema, names) = snapshot_schema_and_names(&plan);
            let mut dual = LogicalTableDual::new(self.base(LogicalTableDual::TYPE), 0);
            dual.base.base.set_schema_shared(Some(schema));
            dual.base.base.set_output_names_shared(Some(names));
            return Ok(LogicalPlan::TableDual(Box::new(dual)));
        }
        let mut logical_limit = LogicalLimit::new(self.base(LogicalLimit::TYPE), offset, count);
        // Go: `if hint := b.TableHints(); hint != nil { li.PreferLimitToCop = ... }`.
        logical_limit.prefer_limit_to_cop = self.hints.prefer_limit_to_cop;
        logical_limit.base.set_children(vec![plan]);
        Ok(LogicalPlan::Limit(Box::new(logical_limit)))
    }

    fn limit_value(expr: &Expr) -> Result<u64, PlanError> {
        match expr {
            Expr::Int(digits) => digits
                .parse()
                .map_err(|_| PlanError::internal("Incorrect arguments to LIMIT")),
            Expr::ParamMarker { state, .. } => state.read(|state| {
                // Go `getUintFromNode`'s `if !v.InExecute { return 0, false, true }`.
                if !state.in_execute {
                    return Ok(0);
                }
                match state.value.as_ref().and_then(|value| value.downcast_ref::<Datum>()) {
                    Some(Datum::Int(value)) if *value >= 0 => Ok(*value as u64),
                    Some(Datum::UInt(value)) => Ok(*value),
                    _ => Err(PlanError::internal("Incorrect arguments to LIMIT")),
                }
            }),
            _ => Err(PlanError::internal("Incorrect arguments to LIMIT")),
        }
    }

    /// Builds the logical child consumed by a single-table `UPDATE` or
    /// `DELETE`.
    ///
    /// Go does not turn this child into `SELECT *`. `buildUpdate` and
    /// `buildDelete` start from the complete `DataSource` schema, apply the
    /// write's WHERE / ORDER BY / LIMIT, then freeze the columns the DML
    /// executor needs in a projection. In particular, that schema retains
    /// hidden generated columns and the row handle while dropping the
    /// synthetic commit-ts column.
    ///
    /// `select` is the clause-only statement synthesized by the executor from
    /// the DML AST. Its field list is intentionally ignored.
    pub fn build_dml_source(
        &mut self,
        select: &SelectStmt,
        wrap_lock: bool,
    ) -> Result<(LogicalPlan, u64), PlanError> {
        self.with_dml_hints(select, |builder| {
            builder.with_dml_ctes(select, |builder| {
                builder.build_dml_source_in_block(select, wrap_lock)
            })
        })
    }

    /// Go `buildUpdate`/`buildDelete`'s `if stmt.With != nil {
    /// b.buildWith(ctx, stmt.With) }`, right after the hints are pushed. The
    /// CTEs stay visible through the whole statement build, SET lists
    /// included, until the deferred `b.outerCTEs = b.outerCTEs[:l]`; the
    /// built list is discarded, so a write builds no `Sequence`.
    fn with_dml_ctes<T>(
        &mut self,
        select: &SelectStmt,
        build: impl FnOnce(&mut Self) -> Result<T, PlanError>,
    ) -> Result<T, PlanError> {
        let outer_cte_depth = self.outer_ctes.len();
        let result = match &select.with {
            Some(with) => {
                let counts = cte::update_cte_consumer_count(
                    &tidb_ast::QueryStmt::Select(Box::new(select.clone())),
                    with,
                );
                self.build_with(with, &counts).and_then(|_| build(self))
            }
            None => build(self),
        };
        self.outer_ctes.truncate(outer_cte_depth);
        result
    }

    /// Go `buildUpdate`/`buildDelete`'s `pushSelectOffset(0)` and
    /// `pushTableHints(stmt.TableHints, 0)`, popped once the statement is
    /// built: the write's own hints (which `select` carries) apply to the
    /// tables it reads, in query block 0, and an unmatched one warns.
    fn with_dml_hints<T>(
        &mut self,
        select: &SelectStmt,
        build: impl FnOnce(&mut Self) -> Result<T, PlanError>,
    ) -> Result<T, PlanError> {
        let owns_hint_build = self.qb_hint_handler.is_none();
        if owns_hint_build {
            let mut source = select.clone();
            let mut handler = tidb_hint::QBHintHandler::build_dml_source(&mut source);
            for warning in handler.take_warnings() {
                self.ctx.append_sql_warn(tidb_context::SqlWarn::from_error(
            tidb_context::WarningLevel::Warning,
            warning.code,
            warning.message.clone(),
            warning.identity,
        ));
            }
            self.qb_hint_state = Some(handler.new_build_state());
            self.qb_hint_handler = Some(handler);
        }
        self.qb_offset.push(0);
        let hint_frame = self.push_query_block_hints(select);
        let result = build(self);
        self.pop_query_block_hints(hint_frame);
        self.qb_offset.pop();
        if owns_hint_build {
            self.end_hint_build();
        }
        result
    }

    fn build_dml_source_in_block(
        &mut self,
        select: &SelectStmt,
        wrap_lock: bool,
    ) -> Result<(LogicalPlan, u64), PlanError> {
        self.is_for_update_read = true;
        self.in_update_or_delete_stmt = true;
        let mut plan = self.build_table_refs(select.from.as_ref())?;
        // Go buildUpdate.oldSchemaLen / buildDelete.oldSchema: WHERE may
        // append an Apply result, which is not a column of a target table.
        let (source_schema, source_names) = snapshot_schema_and_names(&plan);
        let markers = BTreeMap::new();
        if let Some(where_clause) = &select.where_clause {
            plan = self.build_selection(plan, where_clause, &markers)?;
        }
        if wrap_lock {
            // Go `buildUpdate`/`buildDelete`: a single-table DML source locks
            // its rows pessimistically right after the WHERE clause
            // (`logical_plan_builder.go:6117` / `:6552`) — before ORDER BY,
            // LIMIT, and the trailing projection, which is what puts the
            // physical `SelectLock` between the reader and the projection in
            // the optimized tree.
            plan = self.build_select_lock(
                plan,
                tidb_planner_core_operator_logicalop::lock::SelectLockInfo {
                    lock_type: tidb_planner_core_operator_logicalop::SelectLockType::ForUpdate,
                    ..Default::default()
                },
            )?;
        }
        if !select.order_by.is_empty() {
            // Go `buildSelect`: "flag it if cte contain order by".
            self.mark_cte_recursive_forbidden_operator();
            plan = self.build_sort(plan, &select.order_by, &markers)?;
        }
        if let Some(limit) = &select.limit {
            plan = self.build_limit(plan, limit)?;
        }
        // Go's `checkMaskingStateWrite` of the WHERE and ORDER BY rewrites.
        self.check_masking_state_writes(&plan, None)?;

        if self.allocate_delete_root {
            self.dml_root = Some(tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(self.plan_ids, "Delete", 0));
            if let Some(on_delete_root) = self.on_delete_root {
                on_delete_root();
            }
        }
        // Go's write prunes ExtraCommitTS (DELETE's column-position
        // projection, UPDATE's `used` set) unless an UPDATE's SET
        // expressions read it ("The commit timestamp is outside the writable
        // row, but assignments may read it"). Keep the original column
        // identities so handle metadata and physical access paths resolve
        // against the same DataSource columns.
        self.opt_flag |= flags::ELIMINATE_PROJECTION;
        // Go prunes what the write does not need: a DELETE's target tables
        // keep the handle's and the indexes' columns
        // (`pruneAndBuildColPositionInfoForDelete`), a multi-table UPDATE
        // keeps the updated aliases and what its SET expressions read.
        if let Some(has_fk) = self.delete_prune_has_fk.take() {
            if let Some((position, pairs)) = self.single_table_delete_pruning(select, has_fk) {
                self.delete_col_pos = Some(position);
                self.dml_keep = Some(pairs);
            }
        }
        let (keep_mask, drafts) = match self
            .delete_multi
            .take()
            .and_then(|input| self.prune_and_build_col_position_info_for_delete(&input, &source_schema, &source_names))
        {
            Some((mask, drafts)) => (Some(mask), drafts),
            None => (None, Vec::new()),
        };
        let keep = self.dml_keep.take();
        let kept = source_schema
            .columns
            .iter()
            .enumerate()
            .filter(|(position, column)| {
                (column.id != EXTRA_COMMIT_TS_ID
                    || source_names.get(*position).is_some_and(|name| {
                        self.update_commit_ts_refs.contains("")
                            || self.update_commit_ts_refs.contains(name.names.table.lower.as_str())
                    }))
                    && keep_mask.as_ref().is_none_or(|mask| mask[*position])
                    && keep.as_ref().is_none_or(|keep| {
                        source_names.get(*position).is_some_and(|name| {
                            keep.contains(&(
                                name.names.table.lower.clone(),
                                name.names.column.lower.clone(),
                            ))
                        })
                    })
            })
            .collect::<Vec<_>>();
        let kept_positions: Vec<usize> = kept.iter().map(|(position, _)| *position).collect();
        self.delete_tables = drafts
            .into_iter()
            .filter_map(|draft| draft.finish(&kept_positions))
            .collect();
        let expressions = kept
            .iter()
            .map(|(_, column)| Expression::Column((*column).clone()))
            .collect::<Vec<_>>();
        let mut output_columns = kept
            .iter()
            .map(|(_, column)| (*column).clone())
            .collect::<Vec<_>>();
        for (index, column) in output_columns.iter_mut().enumerate() {
            column.index = index as i64;
        }
        let output_names = kept
            .iter()
            .filter_map(|(index, _)| source_names.get(*index).cloned())
            .collect::<Vec<_>>();
        let mut projection =
            LogicalProjection::new(self.base(LogicalProjection::TYPE), expressions);
        projection.base.set_children(vec![plan]);
        projection
            .base
            .base
            .set_schema(Some(Schema::new(output_columns)));
        projection.base.base.set_output_names(output_names);
        Ok((LogicalPlan::Projection(Box::new(projection)), self.get_opt_flag()))
    }

    /// Go `buildUpdateLists`: rewrite every SET expression against the
    /// frozen UPDATE input, carrying every inserted Apply into the source
    /// plan. An entry the caller leaves `None` (a generated column's own
    /// DEFAULT) has no expression.
    pub fn build_update_dml_source(
        &mut self,
        select: &SelectStmt,
        update: &tidb_ast::UpdateStmt,
        allow_write_row_id: bool,
        wrap_lock: bool,
    ) -> Result<
        (
            LogicalPlan,
            Vec<Option<Expression>>,
            Vec<single_update::SingleUpdateAssignment>,
            u64,
        ),
        PlanError,
    > {
        self.with_dml_hints(select, |builder| {
            builder.with_dml_ctes(select, |builder| {
                // Go `buildUpdate`: the read first, then `buildUpdateLists`
                // over it.
                builder.update_commit_ts_refs = update_commit_ts_refs(update);
                let (mut plan, _) = builder.build_dml_source_in_block(select, wrap_lock)?;
                builder.cur_clause = ClauseCode::FieldList;
                let assignments = builder.resolve_single_update_assignments(update, allow_write_row_id)?;
                let mut expressions = Vec::with_capacity(assignments.len());
                for assignment in &assignments {
                    let Some(value) = assignment.value.as_ref() else {
                        expressions.push(None);
                        continue;
                    };
                    let mut scratch = Self::clause_scratch(value);
                    // Go `buildUpdateLists`' `enterMaskedValueContext`: an
                    // assignment stores its value.
                    builder.mask_scalar_subquery_value += 1;
                    let lowered = builder.lower_scalar_subqueries(plan, &mut scratch);
                    builder.mask_scalar_subquery_value -= 1;
                    let (next_plan, _) = lowered?;
                    plan = next_plan;
                    let (schema, names) = snapshot_schema_and_names(&plan);
                    let mut markers = BTreeMap::new();
                    markers.insert(MarkerKind::Column, schema.columns.clone());
                    let rewritten = builder.rewrite_scalar(&scratch, &schema, &names, &markers)?;
                    builder.check_masking_state_writes(&plan, None)?;
                    check_not_multi_column_row(&rewritten)?;
                    // The single target table is read once: its column id
                    // names the target's plan column.
                    let target_column_id = builder.single_update_target_column_id(update, assignment.column);
                    builder.check_masking_policy_restrict_on_assignment(
                        &plan,
                        &|col| Some(col.id) == target_column_id,
                        &rewritten,
                    )?;
                    expressions.push(Some(rewritten));
                }
                Ok((plan, expressions, assignments, builder.get_opt_flag()))
            })
        })
    }

    /// Go `PlannerSelectBlockAsName`: the alias each select block of the
    /// statement was given (empty for a block that is not a derived table),
    /// indexed by query block offset. Go sizes it by the largest select
    /// offset, so an offset beyond it is unknown rather than unnamed.
    #[must_use]
    pub fn statement_block_as_names(&self) -> Vec<(String, String)> {
        let names = self.select_block_as_names.read().unwrap();
        (0..=self.next_qb_offset)
            .map(|offset| (String::new(), names.get(&offset).cloned().unwrap_or_default()))
            .collect()
    }

    /// Go `buildSelect(ctx, sel)` (`logical_plan_builder.go:4254`), on the
    /// FROM / WHERE / SELECT / ORDER BY / LIMIT spine.
    ///
    /// Returns the plan and [`Self::get_opt_flag`], which is what
    /// `logicalOptimize` takes beside the plan; see this module's section 4.
    ///
    /// The clause ORDER is Go's, and is load-bearing: the projection is built
    /// BEFORE the sort, so `ORDER BY` sees the projection's output names — the
    /// three-clause precedence `tidb-executor`'s `driver/clause_resolve.rs`
    /// gets right and which 6c must port in full together with HAVING.
    ///
    /// # Errors
    ///
    /// Any clause's error, or an unported clause (`INTO OUTFILE`) or
    /// unported shape inside one, each naming its Go symbol.
    pub fn build_select(&mut self, select: &SelectStmt) -> Result<(LogicalPlan, u64), PlanError> {
        let stamped = self.begin_hint_build(|| tidb_ast::QueryStmt::Select(Box::new(select.clone())));
        let owns_hint_build = stamped.is_some();
        let select = match &stamped {
            Some(tidb_ast::QueryStmt::Select(stamped)) => stamped.as_ref(),
            _ => select,
        };
        // Go `b.pushSelectOffset(sel.QueryBlockOffset)`. A SELECT no walk
        // numbered (an UPDATE/DELETE source under its own handler) takes
        // the next offset in build order.
        let offset = if select.query_block_offset > 0 {
            self.next_qb_offset = self.next_qb_offset.max(select.query_block_offset);
            select.query_block_offset
        } else {
            self.next_qb_offset += 1;
            self.next_qb_offset
        };
        self.qb_offset.push(offset);
        let result = self.build_select_in_query_block(select);
        self.qb_offset.pop();
        if owns_hint_build {
            self.end_hint_build();
        }
        result
    }

    fn build_select_in_query_block(
        &mut self,
        select: &SelectStmt,
    ) -> Result<(LogicalPlan, u64), PlanError> {
        let hint_frame = self.push_query_block_hints(select);
        let result = self.build_select_after_hints(select);
        self.pop_query_block_hints(hint_frame);
        result
    }

    fn build_select_after_hints(
        &mut self,
        select: &SelectStmt,
    ) -> Result<(LogicalPlan, u64), PlanError> {
        // Go sets this before FROM so data sources and their access paths
        // use the statement's for-update snapshot.
        if select
            .lock
            .as_ref()
            .is_some_and(|lock| lock.kind == tidb_ast::LockKind::Update)
        {
            self.is_for_update_read = true;
        }
        // `:4264` the recursive-query-block guards. Each is a shape whose
        // fixpoint is not defined, and Go refuses all four before building
        // anything -- ORDER BY / LIMIT only outside a LATERAL body.
        if self.building_recursive_part_for_cte {
            if select.distinct {
                return Err(PlanError::from(
                    tidb_plannererrors::ERR_NOT_SUPPORTED_YET.gen_with_stack_by_args(
                        &[
                            "SELECT DISTINCT in recursive query block of Common Table Expression"
                                .into(),
                        ],
                    ),
                ));
            }
            if (!select.order_by.is_empty() || select.limit.is_some())
                && !self.building_lateral_subquery
            {
                return Err(PlanError::from(tidb_plannererrors::ERR_NOT_SUPPORTED_YET.gen_with_stack_by_args(&["ORDER BY / LIMIT in recursive query block of Common Table Expression (except within LATERAL subqueries)".into()])));
            }
            if !select.group_by.is_empty() {
                return Err(PlanError::from(
                    tidb_plannererrors::ERR_CTERECURSIVE_FORBIDS_AGGREGATION
                        .fast_gen_by_args(&[(self.gen_cte_table_name_for_error()).into()]),
                ));
            }
        }

        if self
            .plan_hints
            .as_ref()
            .is_some_and(|hints| hints.read().unwrap().cte_merge)
        {
            if self.building_cte {
                if self.is_cte {
                    if let Some(cte) = self.outer_ctes.last_mut() {
                        cte.force_inline_by_hint_or_var = true;
                    }
                } else if !self.building_recursive_part_for_cte {
                    self.ctx.append_warning(
                        1815,
                        "Hint merge() is inapplicable. Please check whether the hint is used in the right place, you should use this hint inside the CTE.",
                    );
                }
            } else if !self.is_cte {
                self.ctx.append_warning(
                    1815,
                    "Hint merge() is inapplicable. Please check whether the hint is used in the right place, you should use this hint inside the CTE.",
                );
            }
        }

        // `:4266` the WITH clause, whose scope is truncated on EVERY exit path
        // — Go's `defer func() { b.outerCTEs = b.outerCTEs[:l] }()`.
        let outer_cte_depth = self.outer_ctes.len();
        let current_layer_ctes = match &select.with {
            Some(with) => match self.build_with(
                with,
                &cte::update_cte_consumer_count(
                    &tidb_ast::QueryStmt::Select(Box::new(select.clone())),
                    with,
                ),
            ) {
                Ok(ctes) => ctes,
                Err(error) => {
                    self.outer_ctes.truncate(outer_cte_depth);
                    return Err(error);
                }
            },
            None => Vec::new(),
        };
        let built = self.build_select_body(select);
        let result = built.map(|(plan, flag)| {
            // `:4652` the trailing `return b.tryToBuildSequence(currentLayerCTEs, p)`,
            // which Go evaluates BEFORE the deferred truncation runs.
            (self.try_to_build_sequence(&current_layer_ctes, plan), flag)
        });
        self.outer_ctes.truncate(outer_cte_depth);
        result
    }

    /// [`Self::build_select`] past its `WITH` prologue: the FROM / WHERE /
    /// GROUP BY / SELECT / HAVING / ORDER BY / LIMIT spine itself.
    fn build_select_body(&mut self, select: &SelectStmt) -> Result<(LogicalPlan, u64), PlanError> {
        // `:4392` the recursive-CTE guard for the window stage, which Go makes
        // BEFORE `resolveWindowFunction` — see [`window`] for the rest.
        let has_window_func_field = window::detect_select_window(select);
        if (has_window_func_field || !select.windows.is_empty())
            && self.building_recursive_part_for_cte
        {
            return Err(PlanError::from(
                tidb_plannererrors::ERR_CTERECURSIVE_FORBIDS_AGGREGATION
                    .fast_gen_by_args(&[(self.gen_cte_table_name_for_error()).into()]),
            ));
        }

        // `:4342` FROM.
        // `buildTableRefs` (`:420`) is the FROM clause's own entry point; the
        // `None` arm is its `buildTableDual`.
        let mut plan = self.build_table_refs(select.from.as_ref())?;
        self.check_lock_clause_mview_targets(select)?;
        let (_, source_names) = snapshot_schema_and_names(&plan);

        // `:4348` `unfoldWildStar`, then `:4360` `resolveGbyExprs` — GROUP BY
        // is resolved against the SOURCE scope and the written select list,
        // both of which exist before any operator above the FROM.
        let mut fields = Self::expand_fields_for_plan_checked(&select.fields, &plan)?;
        // `:4358` "To be compatible with MySQL, we add alias name for each
        // select field when creating view."
        if self.can_expand_ast {
            self.add_alias_name(select, &mut fields);
        }
        // Go `buildSelect` calls `resolveGbyExprs` only under
        // `if sel.GroupBy != nil` (`logical_plan_builder.go:4361`). The call
        // sets `b.curClause = groupByClause`, so invoking it for a query with
        // no GROUP BY leaves that clause stamped on the builder; a subquery
        // built later in HAVING then names the GROUP BY clause (and its
        // `buildSelection` downgrades it to `where clause`) instead of Go's
        // enclosing `having clause`.
        let gby_exprs = if select.group_by.is_empty() {
            Vec::new()
        } else {
            self.resolve_gby_exprs(&select.group_by, &fields, &source_names)?
        };
        if self.can_expand_ast {
            self.record_expanded_select(select, &fields, &gby_exprs, &plan);
        }

        // `:4370` "checkOnlyFullGroupBy should be executed before rewrite
        // gbyExprs, because the field type of the fields may change."
        self.check_only_full_group_by(select, &fields, &gby_exprs, &source_names)?;

        let mut markers: BTreeMap<MarkerKind, Vec<Column>> = BTreeMap::new();
        let (gby_plan, group_by_items) =
            self.rewrite_gby_exprs_with_plan(&gby_exprs, plan, &markers)?;
        plan = gby_plan;

        // `:4405` resolveHavingAndOrderBy: HAVING first (it may append
        // auxiliary aggregate fields the ORDER BY half then sees), then
        // `:4414` resolveCorrelatedAggregates.
        let mut having = select.having.as_ref().map(Self::clause_scratch);
        let having_aggs = match having.as_mut() {
            Some(having) => {
                self.resolve_having_and_order_by(having, &mut fields, &source_names, &gby_exprs)?
            }
            None => Vec::new(),
        };
        let mut order_items: Vec<tidb_ast::OrderItem> = select.order_by.clone();
        // Go `correlatedAggMap`: each lifted aggregate's auxiliary field, by
        // its `correlatedAggMapper` slot.
        let correlated_agg_base = self.correlated_agg_columns.len();
        let correlated_agg_from = fields.len();
        self.resolve_correlated_aggregates(
            &mut fields,
            having.as_mut(),
            &mut order_items,
            &source_names,
            &plan.schema_shared().cloned().unwrap_or_default(),
        )?;
        let correlated_agg_fields = correlated_agg_from..fields.len();
        // 6a's ORDER BY half, which appends its own hidden fields past the
        // select list. Go resolves them with `orderByResolver`, so record the
        // slice they occupy and build it with the OrderBy clause.
        let order_by_from = fields.len();
        let source_full_names = from::find_join_full_schema(&plan).map(|(_, names)| names.to_vec());
        let order_by = Self::resolve_order_by(
            &order_items,
            &mut fields,
            &source_names,
            source_full_names.as_deref(),
        )?;
        let order_by_to = fields.len();
        // `:4397` `resolveWindowFunction`'s column half, which appends one
        // auxiliary field per column a window specification names; see
        // [`window::PlanBuilder::resolve_window_function`] for why it runs
        // here and not at Go's exact position.
        let mut windows = select.windows.clone();
        if has_window_func_field || !windows.is_empty() {
            self.resolve_window_function(&mut windows, &mut fields, &source_names)?;
        }
        // Go's `oldLen`, the third result of `buildProjection` (`:1767`): the
        // select list WITHOUT the auxiliary fields every resolver above
        // appended. `:4620`'s trailing projection trims back to it. Auxiliary
        // fields only ever go on the END, so the count is that prefix.
        let old_len = fields.iter().filter(|field| !field.hidden).count();

        // `:4434` WHERE.
        self.all_names.push(source_names.clone());
        if let Some(where_clause) = &select.where_clause {
            plan = self.build_selection(plan, where_clause, &markers)?;
        }

        if let Some(lock) = &select.lock {
            use tidb_planner_core_operator_logicalop::SelectLockType;
            use tidb_ast::{LockKind, LockWait};
            let lock_type = match (lock.kind, lock.wait) {
                (LockKind::Update, LockWait::Default) => SelectLockType::ForUpdate,
                (LockKind::Update, LockWait::NoWait) => SelectLockType::ForUpdateNoWait,
                (LockKind::Update, LockWait::Wait(_)) => SelectLockType::ForUpdateWaitN,
                // go `ast.SelectLockForUpdateSkipLocked`/`ForShareSkipLocked`
                // reach the same Lock operator; the skip-on-conflict is the
                // runtime locking behaviour, not a distinct plan node.
                (LockKind::Update, LockWait::SkipLocked) => SelectLockType::ForUpdate,
                (LockKind::Share, LockWait::Default) => SelectLockType::ForShare,
                (LockKind::Share, LockWait::NoWait) => SelectLockType::ForShareNoWait,
                (LockKind::Share, LockWait::Wait(_)) => SelectLockType::ForShareWaitN,
                (LockKind::Share, LockWait::SkipLocked) => SelectLockType::ForShare,
            };
            let wait_sec = match lock.wait {
                LockWait::Wait(seconds) => seconds,
                _ => 0,
            };
            let (schema, names) = snapshot_schema_and_names(&plan);
            plan = self.build_select_lock(
                plan,
                tidb_planner_core_operator_logicalop::lock::SelectLockInfo { lock_type, wait_sec, tables: lock.of.iter().map(|path| path.to_strings()).collect() },
            )?;
            if lock.of.is_empty() {
                if let Some(from) = &select.from {
                    self.append_lock_visits_for_from(from);
                }
            }
            if !lock.of.is_empty() {
                let LogicalPlan::Lock(operator) = &mut plan else {
                    unreachable!()
                };
                let mut table_ids = std::collections::BTreeSet::new();
                let mut warned = std::collections::BTreeSet::new();
                // Go `checkLockClauseTables` reads the FROM table's own name:
                // a column's original table, or for the extra handle (whose
                // field name carries none) its table's other columns'.
                let base_table_of = |name: &FieldName| -> IdentifierMetadata {
                    if !name.names.original_table.lower.is_empty() {
                        return name.names.original_table.clone();
                    }
                    names
                        .iter()
                        .find(|other| {
                            other.names.table.lower == name.names.table.lower
                                && other.names.database.lower == name.names.database.lower
                                && !other.names.original_table.lower.is_empty()
                        })
                        .map_or_else(|| name.names.original_table.clone(), |other| other.names.original_table.clone())
                };
                for target in &lock.of {
                    // Go checkLockClauseTables: alias, unaliased name, then
                    // compatible base-name lookup, in left-to-right FROM order.
                    let matched = schema
                        .columns
                        .iter()
                        .zip(names.iter())
                        .enumerate()
                        .filter_map(|(position, (column, name))| {
                            let (database, target) = match target.as_slice() {
                                [table] => (None, table),
                                [database, table] => (Some(database), table),
                                _ => return None,
                            };
                            if database.is_some_and(|database| {
                                !lower_name_matches(&name.names.database.lower, database)
                            }) {
                                return None;
                            }
                            let base_table = base_table_of(name);
                            let aliased = name.names.table.lower != base_table.lower;
                            let direct = lower_name_matches(&name.names.table.lower, target);
                            let rank = if direct && aliased {
                                0
                            } else if direct {
                                1
                            } else if lower_name_matches(&base_table.lower, target) {
                                2
                            } else {
                                return None;
                            };
                            let table_id = operator.tbl_id2_handle.iter().find_map(
                                |(id, handles)| {
                                    handles
                                        .iter()
                                        .any(|handle| {
                                            (0..handle.num_cols())
                                                .any(|i| handle.get_col(i).unique_id == column.unique_id)
                                        })
                                        .then_some(*id)
                                },
                            )?;
                            Some((rank, position, table_id, name, !direct && aliased))
                        })
                        .min_by_key(|(rank, position, ..)| (*rank, *position));
                    let Some((_, _, table_id, name, compatibility)) = matched else {
                        // Go's lock context collects every FROM table name,
                        // a CTE reference's included; a CTE target binds
                        // and locks nothing ("CTE has no *model.HintedTable,
                        // we need to skip it").
                        if self.from_names_cte_reference(select.from.as_ref(), target) {
                            continue;
                        }
                        return Err(PlanError::from(
                            tidb_plannererrors::ERR_UNKNOWN_TABLE
                                .gen_with_stack_by_args(&[
                                    (target.join(".")).into(),
                                    "locking clause".into(),
                                ]),
                        ));
                    };
                    table_ids.insert(table_id);
                    self.append_lock_visit(&name.names.database.lower, &base_table_of(name).lower);
                    if compatibility
                        && warned.insert((target.clone(), name.names.table.lower.clone()))
                    {
                        self.ctx.append_warning(1105, &format!(
                            "FOR UPDATE OF references the base table name while the table is aliased. Use the alias '{}' in OF to make the lock target explicit.",
                            name.names.table.original,
                        ));
                    }
                }
                operator
                    .tbl_id2_handle
                    .retain(|id, _| table_ids.contains(id));
            }
        }
        // A derived SELECT does not expose its base-table handles to its
        // enclosing block. Go clears this map after building SelectLock.
        self.handle_helper.pop_map();
        self.handle_helper.push_empty();

        // `:4487` the aggregation. Go's `detectSelectAgg` is "an aggregate
        // anywhere in the select list, HAVING or ORDER BY", which after the
        // resolutions above is exactly "some clause produced an aggregate or a
        // GROUP BY was written".
        let mut select_aggs = self.extract_agg_funcs_in_select_fields(&mut fields);
        // Each lifted aggregate's position in `aggFuncList`: its auxiliary
        // field now holds the `#agg#k` marker extraction bound.
        let correlated_agg_slots: Vec<(usize, usize)> = correlated_agg_fields
            .clone()
            .enumerate()
            .filter_map(|(slot, position)| {
                let tidb_ast::Expr::Column(path) = &fields[position].expr else {
                    return None;
                };
                let [name] = path.as_slice() else {
                    return None;
                };
                PlanMarker::decode(name)
                    .filter(|marker| marker.kind == MarkerKind::Agg)
                    .map(|marker| (correlated_agg_base + slot, marker.index))
            })
            .collect();
        let has_agg =
            !select_aggs.is_empty() || !having_aggs.is_empty() || !select.group_by.is_empty();
        if has_agg && self.building_recursive_part_for_cte {
            return Err(PlanError::from(
                tidb_plannererrors::ERR_CTERECURSIVE_FORBIDS_AGGREGATION
                    .fast_gen_by_args(&[(self.gen_cte_table_name_for_error()).into()]),
            ));
        }
        let mut having_field_base = fields.len();
        if has_agg {
            // `agg_funcs` is Go's `aggFuncList`, and the marker index of every
            // substitution above is a position in it: the select-list
            // extractor numbered from 0, and HAVING's aggregates follow.
            let having_offset = select_aggs.len();
            let agg_funcs: Vec<Expr> = {
                select_aggs.extend(having_aggs.iter().cloned());
                select_aggs
            };
            // Go `havingWindowAndOrderbyExprResolver.Leave` (`:2788`) appends
            // one AUXILIARY `sel_agg_<n>` field per HAVING aggregate, so that
            // the PROJECTION computes it and the Selection above can read it
            // as a column. The field's expression is the `#agg#k` marker the
            // aggregation just bound, which is the same node Go's `havingMap`
            // pointed at.
            having_field_base = fields.len();
            for (index, _) in having_aggs.iter().enumerate() {
                let position = fields.len();
                fields.push(ProjectionField {
                    default_name: None,
                    window_spec_column: false,
                    expr: PlanMarker::new(MarkerKind::Agg, having_offset + index).as_expr(),
                    column_reference: false,
                    alias: Some(format!("sel_agg_{position}")),
                    text: None,
                    hidden: true,
                });
            }

            let mut group_by_items = group_by_items;
            if select.rollup {
                // `:4494` "if rollup syntax is specified, Expand OP is required
                // to replicate the data to feed different grouping layout."
                let (expanded, new_items) = self.build_expand(plan, group_by_items)?;
                plan = expanded;
                group_by_items = new_items;
            }
            // Go `havingMap` / `orderMap`: an aggregate only HAVING uses, or
            // only an ORDER BY auxiliary field holds, takes its arguments as
            // that clause does; any other is a result. Only a scalar subquery
            // in an argument reads the clause, so a statement without one
            // computes none.
            let arg_clauses: Vec<ClauseCode> = if agg_funcs
                .iter()
                .any(|agg| agg.flags() & tidb_ast::FLAG_HAS_SUBQUERY != 0)
            {
                let mut seen = vec![(false, false); having_offset];
                for (position, field) in fields.iter_mut().enumerate().take(having_field_base) {
                    let in_order = (order_by_from..order_by_to).contains(&position);
                    aggregation::visit_exprs(&mut field.expr, &mut |node| {
                        if let Some(index) = PlanMarker::index_of_kind(node, MarkerKind::Agg) {
                            if let Some(seen) = seen.get_mut(index) {
                                if in_order {
                                    seen.0 = true;
                                } else {
                                    seen.1 = true;
                                }
                            }
                        }
                        false
                    });
                }
                seen.into_iter()
                    .map(|(in_order, elsewhere)| if in_order && !elsewhere { ClauseCode::OrderBy } else { ClauseCode::FieldList })
                    .chain(std::iter::repeat_n(ClauseCode::Having, agg_funcs.len() - having_offset))
                    .collect()
            } else {
                Vec::new()
            };
            let (aggregated, agg_index_map) =
                self.build_aggregation(plan, &agg_funcs, group_by_items, &markers, &arg_clauses)?;
            plan = aggregated;

            // `:4514` the remap, as [`aggregation::agg_marker_columns`]'s own
            // documentation sets out.
            let agg_schema = plan.schema().cloned().unwrap_or_default();
            let columns = aggregation::agg_marker_columns(&agg_index_map, &agg_schema);
            // Go `buildAggregation`: "b.correlatedAggMapper[aggFunc] =
            // &expression.CorrelatedColumn{Column: column}" for the
            // aggregate's output column, combined duplicates included.
            for (slot, agg_index) in &correlated_agg_slots {
                if let (Some(entry), Some(column)) = (
                    self.correlated_agg_columns.get_mut(*slot),
                    columns.get(*agg_index),
                ) {
                    *entry = tidb_expr::column::CorrelatedColumn::new(column.clone());
                }
            }
            // `Agg` is bound over the WHOLE list — the select list's markers
            // index its head, and the auxiliary `sel_agg_<n>` fields appended
            // above index its tail.
            markers.insert(MarkerKind::Agg, columns.clone());
            markers.insert(MarkerKind::Having, columns[having_offset..].to_vec());
        }

        // `:4523` the projection.
        let (projected, _) = self.build_projection_with_order_by(
            plan,
            &fields,
            &markers,
            Some((order_by_from, order_by_to)),
            !select.order_by.is_empty(),
        )?;
        plan = projected;

        // Every remaining marker kind indexes the PROJECTION's schema.
        let projection_columns = plan
            .schema()
            .map(|schema| schema.columns.clone())
            .unwrap_or_default();
        markers.insert(MarkerKind::Column, projection_columns.clone());
        markers.insert(MarkerKind::OrderBy, projection_columns.clone());
        if has_agg {
            // HAVING is built ABOVE the projection, so its aggregate markers
            // must now name the projection column that carries each one; the
            // auxiliary field the resolver appended IS that column.
            let having_columns: Vec<Column> = (0..having_aggs.len())
                .filter_map(|index| {
                    let mut column = projection_columns.get(having_field_base + index).cloned()?;
                    column.index = (having_field_base + index) as i64;
                    Some(column)
                })
                .collect();
            if having_columns.len() == having_aggs.len() {
                markers.insert(MarkerKind::Having, having_columns);
            }
        }

        // `:4533` HAVING, as a Selection ABOVE the Projection — see
        // [`aggregation`]'s section 2.
        if let Some(having) = &having {
            self.cur_clause = ClauseCode::Having;
            plan = self.build_selection(plan, having, &markers)?;
        }

        // `:4541` the named window specs, which Go builds AFTER HAVING — a
        // duplicate or circular WINDOW clause is reported even when no window
        // function uses it.
        self.build_window_specs(&windows)?;

        // `:4547` the window stage. Go's guard is
        // `hasWindowFuncField || sel.WindowSpecs != nil`: "Some SQL statements
        // define WINDOW but do not use them. But we also need to check the
        // window specification list."
        if has_window_func_field || !windows.is_empty() {
            let (windowed, window_columns) =
                self.build_window_stage(plan, &mut fields, &markers)?;
            plan = windowed;
            markers.insert(MarkerKind::Window, window_columns);
            // `:4564` "`hasWindowFuncField == false` means there's only unused
            // named window specs without window functions. In such case plan
            // `p` is not changed, so we don't have to build another
            // projection."
            if has_window_func_field {
                plan = self.build_projection_consider_window(plan, &fields, &markers)?;
                let projection_columns = plan
                    .schema()
                    .map(|schema| schema.columns.clone())
                    .unwrap_or_default();
                markers.insert(MarkerKind::Column, projection_columns.clone());
                markers.insert(MarkerKind::OrderBy, projection_columns);
            }
        }

        // `:4572` DISTINCT, then `:4579` ORDER BY, then `:4600` LIMIT.
        if select.distinct {
            plan = self.build_distinct(plan, old_len)?;
        }
        if !order_by.is_empty() {
            // Go `buildSelect`: "flag it if cte contain order by".
            self.mark_cte_recursive_forbidden_operator();
            // Go `buildSelect` (`logical_plan_builder.go:4583`): a derived
            // table's ORDER BY is kept only for the top-level query, when the
            // query has a LIMIT, or when `tidb_remove_orderby_in_subquery` is
            // off. Dropping it lets the aggregate above the join choose a
            // HashAgg instead of exploiting a meaningless input order.
            let keep_order_by = self.qb_offset.len() == 1
                || select.limit.is_some()
                || !self.remove_orderby_in_subquery;
            if keep_order_by {
                let items: Vec<tidb_ast::OrderItem> = order_by
                    .into_iter()
                    .zip(&order_items)
                    .map(|(expr, original)| tidb_ast::OrderItem {
                        expr,
                        desc: original.desc,
                    })
                    .collect();
                plan = if self.only_full_group_by {
                    self.build_sort_with_check(plan, &items, &markers, select, &source_names)?
                } else {
                    self.build_sort(plan, &items, &markers)?
                };
            }
        }
        if let Some(limit) = &select.limit {
            plan = self.build_limit(plan, limit)?;
        }
        // `:4620` trim the hidden ORDER BY / HAVING columns back off. A HAVING
        // scalar subquery is lowered into an Apply by `build_selection`, which
        // widens the plan schema WITHOUT appending a select field, so the
        // `fields` length alone is not enough: compare the plan width too.
        // Go's ONLY trim condition is `oldLen != p.Schema().Len()`
        // (`logical_plan_builder.go:4612`): aggregate queries with ORDER BY do
        // NOT trim unless an order-by term widened the schema. A plain
        // column/alias term resolves against the select fields (q7 keeps the
        // bare main projection), while an aggregate term is appended as a
        // hidden auxiliary field by resolveHavingAndOrderBy, which is what
        // fires the trim and renders q42's `Column#77->Column#81`.
        let plan_width = plan.schema().map_or(0, |schema| schema.columns.len());
        // The window stage's projection drops the spec columns its fields
        // carry, so a longer `fields` list alone does not widen the plan.
        let trim_needed = plan_width != old_len;
        if trim_needed {
            plan = self.build_trim_projection(plan, old_len);
        }
        self.all_names.pop();
        // Go's `checkMaskingStateWrite` of every rewrite of this block.
        self.check_masking_state_writes(&plan, None)?;
        // Go: "Apply masking at the final result stage (AT RESULT semantics).
        // This ensures HAVING, ORDER BY, set operators, etc. all used original
        // values. For CTEs, we skip masking here."
        if self.building_set_opr_operands == 0
            && !self.is_cte
            && !self.building_cte
            && !self.building_result_set_node
        {
            plan = self.build_final_projection_with_masking(plan, old_len, None)?;
        }
        Ok((plan, self.get_opt_flag()))
    }
}

/// The `CompareOp` a quantified comparison's `ast.BinaryOp` names, or `None`
/// for an operator Go refuses. Shared by the filter and projection subquery
/// lowering.
fn compare_op_from_binary(op: tidb_ast::BinaryOp) -> Option<CompareOp> {
    match op {
        tidb_ast::BinaryOp::Eq => Some(CompareOp::Eq),
        tidb_ast::BinaryOp::NullEq => Some(CompareOp::NullEq),
        tidb_ast::BinaryOp::Ge => Some(CompareOp::Ge),
        tidb_ast::BinaryOp::Gt => Some(CompareOp::Gt),
        tidb_ast::BinaryOp::Le => Some(CompareOp::Le),
        tidb_ast::BinaryOp::Lt => Some(CompareOp::Lt),
        tidb_ast::BinaryOp::Ne => Some(CompareOp::Ne),
        _ => None,
    }
}

/// Go `rewriteExprNode`'s last step, `expression.CheckArgsNotMultiColumnRow`:
/// a whole clause expression is one column, so a row (`(1, 2)`, or a scalar
/// subquery selecting several columns) is `ErrOperandColumns` (1241).
fn check_not_multi_column_row(expr: &Expression) -> Result<(), PlanError> {
    tidb_expr::expr_util::check_args_not_multi_column_row(std::slice::from_ref(expr))
        .map_err(|_| PlanError::from(EvalError::OperandColumns(1)))
}

impl<S: TableSource> PlanBuilder<'_, S, tidb_sessionctx::StmtContext> {
    /// Go `PlanBuilder.Init(sctx, is, processor)`'s reads of the session: the
    /// variables and statement state the build consults
    /// (`EnablePipelinedWindowExec`, `EnableFullOuterJoin`, the
    /// `ONLY_FULL_GROUP_BY` checks, the CTE switches, `IsolationReadEngines`,
    /// the subquery rewrite switches, `InExplainStmt`, ...).
    pub fn init_session_vars(&mut self) {
        self.enable_pipelined_window_exec = self.ctx.enable_pipelined_window_exec();
        self.enable_full_outer_join = self.ctx.enable_full_outer_join();
        self.enable_cascades_planner = self.ctx.enable_cascades_planner();
        self.new_only_full_group_by_check = self.ctx.new_only_full_group_by_check();
        self.only_full_group_by = self.ctx.only_full_group_by();
        self.enable_unsafe_substitute = self.ctx.enable_unsafe_substitute();
        self.enable_force_inline_cte = self.ctx.enable_force_inline_cte();
        self.enable_mpp_shared_cte_execution = self.ctx.enable_mpp_shared_cte_execution();
        self.skip_cte_consumer_counts = self.ctx.skip_cte_consumer_counts();
        self.oracle_mode = self.ctx.ddl_sql_mode() & tidb_mysql::consts::ModeOracle.0 != 0;
        self.remove_orderby_in_subquery = self.ctx.remove_orderby_in_subquery();
        self.set_isolation_read_engines(self.ctx.isolation_read_engines());
        self.set_tiflash_engine_removed_due_to_strict_sql_mode(
            self.ctx.tiflash_engine_removed_due_to_strict_sql_mode(),
        );
        self.advanced_join_hint = self.ctx.enable_advanced_join_hint();
        self.in_explain_stmt = self.ctx.in_explain_stmt();
        self.in_explain_analyze_stmt = self.ctx.in_explain_analyze_stmt();
        self.explain_non_evaled_sub_query = self.ctx.explain_non_evaled_sub_query();
        self.parser_config = self.ctx.parser_config();
        self.flags.allow_in_subq_to_join_and_agg = self.ctx.allow_in_subq_to_join_and_agg();
        self.flags.enable_semi_join_rewrite = self.ctx.enable_semi_join_rewrite();
        self.flags.enable_correlate_subquery = self.ctx.enable_correlate_subquery();
        self.flags.enable_no_decorrelate_in_select = self.ctx.enable_no_decorrelate_in_select();
        self.enable_skew_distinct_agg = self.ctx.enable_skew_distinct_agg();
        self.index_lookup_push_down_session = self.ctx.index_lookup_push_down_session();
    }
}
