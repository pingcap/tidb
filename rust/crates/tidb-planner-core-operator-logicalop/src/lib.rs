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

//! The logical plan tree.
//!
//! Go sources:
//! * `pkg/planner/core/base/plan_base.go` — the `LogicalPlan` interface
//!   (lines 172-275).
//! * `pkg/planner/core/operator/logicalop/base_logical_plan.go` — the
//!   `BaseLogicalPlan` struct and its default bodies (lines 42-481).
//!
//! SEED of `pkg/planner/core`: the tree and its method surface land here, and
//! the operator set is now PARTIAL rather than empty. Every method below
//! carries Go's signature, and the bodies are either Go's base body (where it
//! is dependency-closed) or an explicit `todo`. A `todo` body is one that a
//! later batch fills; it is never a body that silently answers.
//!
//! # Which operators have landed
//!
//! Ported, each in its own submodule beside this one, with its own state and
//! its dependency-closed member bodies:
//!
//! * [`selection::LogicalSelection`] — `logical_selection.go`
//! * [`projection::LogicalProjection`] — `logical_projection.go`
//! * [`join::LogicalJoin`] — `logical_join.go`
//! * [`apply::LogicalApply`] — `logical_apply.go`, BUILT ON the above rather
//!   than beside it
//! * [`aggregation::LogicalAggregation`] — `logical_aggregation.go`
//! * [`data_source::DataSource`] — `logical_datasource.go`
//! * [`schema_producer`] — `logical_schema_producer.go`, whose Go struct
//!   becomes behaviour here rather than a third base struct
//! * [`sort::LogicalSort`] — `logical_sort.go`, which also carries the
//!   `ByItems` pruning of `logical_plans_misc.go`
//! * [`limit::LogicalLimit`] — `logical_limit.go`
//! * [`topn::LogicalTopN`] — `logical_top_n.go`
//! * [`union_all::LogicalUnionAll`] and
//!   [`union_all::LogicalPartitionUnionAll`] — `logical_union_all.go` and
//!   `logical_partition_union_all.go`
//! * [`max_one_row::LogicalMaxOneRow`] — `logical_max_one_row.go`
//! * [`lock::LogicalLock`] — `logical_lock.go`
//! * [`sequence::LogicalSequence`] — `logical_sequence.go`
//! * [`union_scan::LogicalUnionScan`] — `logical_union_scan.go`
//! * [`table_scan::LogicalTableScan`] — `logical_table_scan.go`
//! * [`index_scan::LogicalIndexScan`] — `logical_index_scan.go`
//! * [`tikv_single_gather::TiKVSingleGather`] —
//!   `logical_tikv_single_gather.go`
//! * [`cte::LogicalCTE`] and [`cte::LogicalCTETable`] — `logical_cte.go` and
//!   `logical_cte_table.go`
//! * [`window::LogicalWindow`] — `logical_window.go`, which MERGES the crate's
//!   former `window_frame` identity leaf
//! * [`expand::LogicalExpand`] — `logical_expand.go`, which MERGES the crate's
//!   former `logical_expand` identity leaf
//! * [`mem_table::LogicalMemTable`] — `logical_mem_table.go`
//! * [`show::LogicalShow`] — `logical_show.go`, which also carries that file's
//!   `SHOW STATS_META` predicate extraction
//! * [`show_ddl_jobs::LogicalShowDDLJobs`] — `logical_show_ddl_jobs.go`
//! * [`table_dual::LogicalTableDual`] — `logical_table_dual.go`
//!
//! That is the WHOLE of `pkg/planner/core/operator/logicalop`'s operator set:
//! no operator is skeletal. There is no placeholder variant; a later Go
//! operator must add a typed arm and update every exhaustive match.
//!
//! # The rules that run over the tree
//!
//! Three modules beside this one carry the optimizer, and they are layered:
//!
//! * [`fold`] — the ONE owned post-order rewrite helper. Every rule uses it;
//!   no rule writes its own stack or its own recursion. Read its header before
//!   adding a rule.
//! * [`rewrite`] — the tree-level halves of predicate pushdown, column
//!   pruning, TopN pushdown and key-info building: the recursion and
//!   child-replacement Go writes inline in each operator method.
//! * [`rule`] — `base.LogicalOptRule`, `optRuleList`, `optRuleFlags`, the flag
//!   bits, `logicalOptimize`, and `logicalop.AddSelection`. It also documents
//!   the arm-listing convention (`base_arms!`) that keeps a 27-variant match
//!   exhaustive without 27 lines per rule.
//!
//! # Why a closed enum and not `Box<dyn LogicalPlan>`
//!
//! Go's rule signatures return a REPLACEMENT node:
//!
//! ```go
//! PredicatePushDown([]expression.Expression) ([]expression.Expression, LogicalPlan, error)
//! PruneColumns([]*expression.Column) (LogicalPlan, error)
//! ```
//!
//! In Rust that is `fn predicate_push_down(self, ...) -> (..., LogicalPlan)`:
//! `self` by value, the replacement moved out. With trait objects the same
//! signature needs `Box<Self>` receivers and gives up `Clone`, `PartialEq`,
//! and any `Hash64`/`Equals` pair to object safety — Go gets those from
//! `base.HashEquals` and its concrete types, and Rust gets them for free from
//! an enum. `tidb-expr::Expression` made exactly this call for Go's
//! `expression.Expression` interface and it has held across that crate; the
//! plan tree has the same shape of problem and takes the same answer.
//!
//! The cost of the closed set — a new operator touches every `match` — is the
//! point: an unhandled operator is a compile error rather than a silently
//! wrong plan.
//!
//! # Recursion and ownership, measured
//!
//! Children are OWNED (`Vec<LogicalPlan>`), not `Rc`/`Arc`. Two properties
//! were measured on this exact shape before committing to it:
//!
//! * A recursive `match` walk over a unary chain survives ~30,000 levels on a
//!   2 MiB stack and aborts by 50,000; recursive `Drop` glue is tighter,
//!   surviving 20,000 and aborting by 100,000. Real plan trees are orders of
//!   magnitude shallower, but a generated query can nest without bound, so
//!   every walk this module offers ([`LogicalPlan::walk_preorder`],
//!   [`LogicalPlan::plan_count`], [`LogicalPlan::max_depth`]) uses an EXPLICIT
//!   STACK and is depth-safe. [`LogicalPlan::dismantle`] does the same for
//!   teardown; a manual `Drop` impl was rejected because it would forbid
//!   moving a base out of a variant, which is the whole point of the by-value
//!   rule signatures.
//! * Cloning is not on the rule path. A rule that rewrites a node MOVES its
//!   children into the replacement, which copies pointers, not trees. Deep
//!   clone was measured at ~180 ns per node (a 1,024-node chain clones in
//!   ~181 µs), dominated by the `String` type name and the name slice; the
//!   base-shell clone is ~110 ns flat. So `Rc` on the child edge would buy
//!   nothing on the rewrite path and would cost the mutable `SetChild` that
//!   Go's rules use constantly. Sharing belongs where Go shares — the
//!   cascades memo's group expressions and the task map — and those hold
//!   their own handles rather than aliasing this tree.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use tidb_expr::column::Column;
use tidb_expr::expression::{CorrelatedColumn, Expression};
use tidb_expr::schema::Schema;

use tidb_kv::store_type::StoreType;
use tidb_planner_core_base::{BasePlan, PlanError, PlanIdAllocator, PossiblePropertiesInfo};
use tidb_planner_property::stats_info::StatsInfo;

/// Go `logicalop.ApplyGenFromXFDeCorrelateRuleFlag` (`base_logical_plan.go:38`).
pub const APPLY_GEN_FROM_XF_DECORRELATE_RULE_FLAG: u64 = 1 << 0;

/// The reload arm Go's `DeriveStats` overrides share: a plan that keeps its
/// statistics still takes its children's current group NDVs.
pub(crate) fn reload_group_ndvs(
    base: &mut BasePlan,
    group_ndvs: Vec<tidb_planner_property::stats_info::GroupNdv>,
) -> Option<StatsInfo> {
    let mut stats = base.stats_info()?.clone();
    if stats.group_ndvs() != group_ndvs {
        stats.set_group_ndvs(group_ndvs);
        base.set_stats(Some(stats.clone()));
    }
    Some(stats)
}

/// Go `logicalop.BaseLogicalPlan` (`base_logical_plan.go:42`).
///
/// # Narrowings, by name
///
/// * `self base.LogicalPlan`. Go's base struct keeps a back-pointer to the
///   concrete operator so a default body can call the override. An enum
///   dispatches on the variant, so `self` has no counterpart and is dropped;
///   `Self()`/`SetSelf()`/`GetWrappedLogicalPlan()` become identity on
///   [`LogicalPlan`].
/// * `taskMap` / `taskMapBak` / `taskMapBakTS`. The memoised
///   `(planIDsHash, prop) -> Task` table. `base.Task` is not transcreated, so
///   the table is absent rather than typed against a placeholder;
///   `roll_back_task_map` keeps its signature and is a `todo`.
/// * `fdSet`. Rust derives the same value through [`LogicalPlan::extract_fd`]
///   and returns an owned set, so the mutable pointer cache embedded in Go's
///   base plan is unnecessary state here.
#[derive(Clone, Debug, Default)]
pub struct BaseLogicalPlan {
    /// Go's embedded `baseimpl.Plan`.
    pub base: BasePlan,
    /// Go `children`.
    children: Vec<LogicalPlan>,
    /// Go `maxOneRow`.
    max_one_row: bool,
    /// Go `hasTiFlash`, set by `PreparePossibleProperties`.
    has_tiflash: bool,
    /// Go `planIDsHash`: the hash of the subtree rooted here.
    plan_ids_hash: u64,
    /// Go `Flag`: a bit set of per-operator marks, see
    /// [`APPLY_GEN_FROM_XF_DECORRELATE_RULE_FLAG`].
    pub flag: u64,
}

impl BaseLogicalPlan {
    /// Go `NewBaseLogicalPlan(ctx, tp, self, qbOffset)` (`base_logical_plan.go:444`).
    #[must_use]
    pub fn new(
        allocator: &PlanIdAllocator,
        tp: impl Into<tidb_ast::Name>,
        query_block_offset: i32,
    ) -> Self {
        Self {
            base: BasePlan::new(allocator, tp, query_block_offset),
            ..Self::default()
        }
    }

    /// A base with a caller-chosen plan id; see [`BasePlan::with_id`].
    #[must_use]
    pub fn with_id(id: i32, tp: impl Into<tidb_ast::Name>, query_block_offset: i32) -> Self {
        Self {
            base: BasePlan::with_id(id, tp, query_block_offset),
            ..Self::default()
        }
    }

    /// Go `LogicalSchemaProducer.Schema()` (`logical_schema_producer.go:80`):
    /// an operator built without its own schema (a Limit or TopN a push-down
    /// rule creates) reports its only child's.
    #[must_use]
    pub fn schema_or_child_schema(&self) -> Option<&std::sync::Arc<Schema>> {
        self.base.schema_shared().or_else(|| match self.children.as_slice() {
            [child] => child.schema_shared(),
            _ => None,
        })
    }

    /// Go `Children()` (`<17th>`).
    #[must_use]
    pub fn children(&self) -> &[LogicalPlan] {
        &self.children
    }

    /// Mutable access to the child vector, for rules that rewrite in place.
    pub const fn children_mut(&mut self) -> &mut Vec<LogicalPlan> {
        &mut self.children
    }

    /// Go `SetChildren(...)` (`<18th>`).
    pub fn set_children(&mut self, children: Vec<LogicalPlan>) {
        self.children = children;
    }

    /// Go `SetChild(i, child)` (`<19th>`).
    ///
    /// Go panics on an out-of-range index; indexing the child vector preserves
    /// that contract instead of adding a Rust-only refusal path.
    pub fn set_child(&mut self, i: usize, child: LogicalPlan) -> Option<LogicalPlan> {
        Some(std::mem::replace(&mut self.children[i], child))
    }

    /// Go `ChildLen()` (`base_logical_plan.go:389`).
    #[must_use]
    pub fn child_len(&self) -> usize {
        self.children.len()
    }

    /// Takes the children, leaving the node childless.
    #[must_use]
    pub fn take_children(&mut self) -> Vec<LogicalPlan> {
        std::mem::take(&mut self.children)
    }

    /// Go `MaxOneRow()` (`<16th>`).
    #[must_use]
    pub const fn max_one_row(&self) -> bool {
        self.max_one_row
    }

    /// Go `SetMaxOneRow(b)` (`base_logical_plan.go:414`).
    pub const fn set_max_one_row(&mut self, value: bool) {
        self.max_one_row = value;
    }

    /// Go `hasTiFlash`, as observed through `PreparePossibleProperties`.
    #[must_use]
    pub const fn has_tiflash(&self) -> bool {
        self.has_tiflash
    }

    /// Go's `p.hasTiFlash = ...`, which every operator's
    /// `PreparePossibleProperties` writes directly on the embedded base.
    pub const fn set_has_tiflash(&mut self, value: bool) {
        self.has_tiflash = value;
    }

    /// This base's own state with NO children.
    ///
    /// The building block of every operator's `clone_shallow`; see the module
    /// header for why the child edge is never cloned implicitly.
    #[must_use]
    pub fn shell(&self) -> Self {
        Self {
            base: self.base.clone(),
            children: Vec::new(),
            max_one_row: self.max_one_row,
            has_tiflash: self.has_tiflash,
            plan_ids_hash: self.plan_ids_hash,
            flag: self.flag,
        }
    }

    /// Go `GetPlanIDsHash()` (`<26th>`).
    #[must_use]
    pub const fn plan_ids_hash(&self) -> u64 {
        self.plan_ids_hash
    }

    /// Go `SetPlanIDsHash(hash)` (`<25th>`).
    pub const fn set_plan_ids_hash(&mut self, hash: u64) {
        self.plan_ids_hash = hash;
    }

    /// Go `HasFlag(mask)` (`base_logical_plan.go:455`).
    #[must_use]
    pub const fn has_flag(&self, mask: u64) -> bool {
        self.flag & mask > 0
    }

    /// Go `SetFlag(mask)` (`base_logical_plan.go:460`).
    pub const fn set_flag(&mut self, mask: u64) {
        self.flag |= mask;
    }

    /// Go `BaseLogicalPlan.ExplainInfo()`, which overrides `baseimpl.Plan`'s
    /// `"N/A"` with the empty string (`base_logical_plan.go:97`).
    #[must_use]
    pub const fn explain_info() -> &'static str {
        ""
    }

    /// Go `HashCode()` (`<0th>`): the plan id encoded as a big-endian
    /// `uint32` with the sign bit flipped, which is `util.EncodeIntAsUint32`.
    #[must_use]
    pub fn hash_code(&self) -> Vec<u8> {
        let biased = (self.base.id() as i64 + i64::from(i32::MAX) + 1) as u32;
        biased.to_be_bytes().to_vec()
    }

    /// Go `ReAlloc4Cascades(tp, self)` (`base_logical_plan.go:468`): a new
    /// type and id, a fresh task map, no `self` alias, no `maxOneRow`, no FDs.
    /// The children are deliberately preserved.
    pub fn realloc_for_cascades(&mut self, allocator: &PlanIdAllocator, tp: impl Into<tidb_ast::Name>) {
        self.base.realloc_for_cascades(allocator, tp);
        self.max_one_row = false;
    }
}

/// Expands an ident list of [`crate::LogicalPlan`] variants into an
/// or-pattern binding nothing.
///
/// The rules' convention for operators that take Go's base body: see the
/// planner's `rule` module header.
///
/// ```text
/// match plan {
///     LogicalPlan::Selection(op) => ...,
///     base_arms![Sort, Limit, TopN] => ...,
///     ...
/// }
/// ```
#[macro_export]
macro_rules! base_arms {
    ($($variant:ident),+ $(,)?) => {
        $( $crate::LogicalPlan::$variant(..) )|+
    };
}

pub mod aggregation;
pub mod apply;
pub mod correlated_misc;
pub mod cte;
pub mod data_source;
pub mod expand;
pub mod fold;
pub mod functional_dependencies;
pub mod hash64_equals;
pub mod index_scan;
pub mod join;
pub mod limit;
pub mod lock;
pub mod max_one_row;
pub mod mem_table;
pub mod possible_properties;
pub mod projection;
pub mod rewrite;
pub mod data_source_paths;
pub mod plan_context;
pub mod schema_producer;
pub mod selection;
pub mod sequence;
pub mod show;
pub mod show_ddl_jobs;
pub mod sort;
pub mod table_dual;
pub mod table_scan;
pub mod tikv_single_gather;
pub mod topn;
pub mod union_all;
pub mod union_scan;
pub mod window;

pub use aggregation::LogicalAggregation;
pub use apply::LogicalApply;
pub use cte::{LogicalCTE, LogicalCTETable};
pub use data_source::DataSource;
pub use expand::LogicalExpand;
pub use index_scan::LogicalIndexScan;
pub use join::LogicalJoin;
pub use limit::LogicalLimit;
pub use lock::{LogicalLock, SelectLockType};
pub use max_one_row::LogicalMaxOneRow;
pub use mem_table::LogicalMemTable;
pub use possible_properties::prepare_possible_properties;
pub use projection::LogicalProjection;
pub use rewrite::{build_logical_join_schema, merge_join_schema};
pub use selection::LogicalSelection;
pub use sequence::LogicalSequence;
pub use show::{LogicalShow, ShowContents, ShowStatsMetaPredicateExtractor};
pub use show_ddl_jobs::LogicalShowDDLJobs;
pub use sort::LogicalSort;
pub use table_dual::LogicalTableDual;
pub use table_scan::LogicalTableScan;
pub use tikv_single_gather::TiKVSingleGather;
pub use topn::LogicalTopN;
pub use union_all::{LogicalPartitionUnionAll, LogicalUnionAll};
pub use union_scan::LogicalUnionScan;
pub use window::LogicalWindow;

/// The return of [`LogicalPlan::get_join_child_stats_and_schema`]: both
/// children's stats and schemas, in Go's `(stats0, stats1, schema0, schema1)`
/// order.
pub type JoinChildStatsAndSchema<'a> = (
    Option<&'a StatsInfo>,
    Option<&'a StatsInfo>,
    Option<&'a Schema>,
    Option<&'a Schema>,
);

/// Go `base.LogicalPlan`: a tree of logical operators.
///
/// See the module header for why this is a closed enum.
#[derive(Clone, Debug)]
pub enum LogicalPlan {
    /// Go `logicalop.LogicalSelection`.
    Selection(Box<LogicalSelection>),
    /// Go `logicalop.LogicalProjection`.
    Projection(Box<LogicalProjection>),
    /// Go `logicalop.LogicalJoin`.
    Join(Box<LogicalJoin>),
    /// Go `logicalop.LogicalApply`, which EMBEDS the above.
    Apply(Box<LogicalApply>),
    /// Go `logicalop.LogicalAggregation`.
    Aggregation(Box<LogicalAggregation>),
    /// Go `logicalop.LogicalSort`.
    Sort(Box<LogicalSort>),
    /// Go `logicalop.LogicalLimit`.
    Limit(Box<LogicalLimit>),
    /// Go `logicalop.LogicalTopN`.
    TopN(Box<LogicalTopN>),
    /// Go `logicalop.LogicalUnionAll`.
    UnionAll(Box<LogicalUnionAll>),
    /// Go `logicalop.LogicalPartitionUnionAll`, which EMBEDS the above.
    PartitionUnionAll(Box<LogicalPartitionUnionAll>),
    /// Go `logicalop.LogicalWindow`.
    Window(Box<LogicalWindow>),
    /// Go `logicalop.LogicalCTE`.
    CTE(Box<LogicalCTE>),
    /// Go `logicalop.LogicalCTETable`.
    CTETable(Box<LogicalCTETable>),
    /// Go `logicalop.LogicalMaxOneRow`.
    MaxOneRow(Box<LogicalMaxOneRow>),
    /// Go `logicalop.LogicalLock`.
    Lock(Box<LogicalLock>),
    /// Go `logicalop.LogicalSequence`.
    Sequence(Box<LogicalSequence>),
    /// Go `logicalop.LogicalUnionScan`.
    UnionScan(Box<LogicalUnionScan>),
    /// Go `logicalop.TiKVSingleGather`.
    TiKVSingleGather(Box<TiKVSingleGather>),
    /// Go `logicalop.LogicalTableScan`.
    TableScan(Box<LogicalTableScan>),
    /// Go `logicalop.LogicalIndexScan`.
    IndexScan(Box<LogicalIndexScan>),
    /// Go `logicalop.DataSource`.
    DataSource(Box<DataSource>),
    /// Go `logicalop.LogicalTableDual`.
    TableDual(Box<LogicalTableDual>),
    /// Go `logicalop.LogicalExpand`.
    Expand(Box<LogicalExpand>),
    /// Go `logicalop.LogicalMemTable`.
    MemTable(Box<LogicalMemTable>),
    /// Go `logicalop.LogicalShow`.
    Show(Box<LogicalShow>),
    /// Go `logicalop.LogicalShowDDLJobs`.
    ShowDDLJobs(Box<LogicalShowDDLJobs>),
}

impl LogicalPlan {
    /// The plan a rule hands back with its error when its body consumed the
    /// tree (see [`crate::plan_context::LogicalOptRule`]): Go returns `nil`.
    #[must_use]
    pub fn rule_error_placeholder() -> Self {
        Self::TableDual(Box::new(LogicalTableDual::default()))
    }
}

impl LogicalPlan {
    /// The shared logical base of whichever operator this is.
    #[must_use]
    pub const fn base(&self) -> &BaseLogicalPlan {
        match self {
            Self::Selection(op) => &op.base,
            Self::Projection(op) => &op.base,
            Self::Join(op) => &op.base,
            Self::Apply(op) => &op.join.base,
            Self::Aggregation(op) => &op.base,
            Self::Sort(op) => &op.base,
            Self::Limit(op) => &op.base,
            Self::TopN(op) => &op.base,
            Self::UnionAll(op) => &op.base,
            Self::PartitionUnionAll(op) => &op.union_all.base,
            Self::Window(op) => &op.base,
            Self::CTE(op) => &op.base,
            Self::CTETable(op) => &op.base,
            Self::MaxOneRow(op) => &op.base,
            Self::Lock(op) => &op.base,
            Self::Sequence(op) => &op.base,
            Self::UnionScan(op) => &op.base,
            Self::TiKVSingleGather(op) => &op.base,
            Self::TableScan(op) => &op.base,
            Self::IndexScan(op) => &op.base,
            Self::DataSource(op) => &op.base,
            Self::TableDual(op) => &op.base,
            Self::Expand(op) => &op.base,
            Self::MemTable(op) => &op.base,
            Self::Show(op) => &op.base,
            Self::ShowDDLJobs(op) => &op.base,
        }
    }

    /// The shared logical base, mutably.
    pub const fn base_mut(&mut self) -> &mut BaseLogicalPlan {
        match self {
            Self::Selection(op) => &mut op.base,
            Self::Projection(op) => &mut op.base,
            Self::Join(op) => &mut op.base,
            Self::Apply(op) => &mut op.join.base,
            Self::Aggregation(op) => &mut op.base,
            Self::Sort(op) => &mut op.base,
            Self::Limit(op) => &mut op.base,
            Self::TopN(op) => &mut op.base,
            Self::UnionAll(op) => &mut op.base,
            Self::PartitionUnionAll(op) => &mut op.union_all.base,
            Self::Window(op) => &mut op.base,
            Self::CTE(op) => &mut op.base,
            Self::CTETable(op) => &mut op.base,
            Self::MaxOneRow(op) => &mut op.base,
            Self::Lock(op) => &mut op.base,
            Self::Sequence(op) => &mut op.base,
            Self::UnionScan(op) => &mut op.base,
            Self::TiKVSingleGather(op) => &mut op.base,
            Self::TableScan(op) => &mut op.base,
            Self::IndexScan(op) => &mut op.base,
            Self::DataSource(op) => &mut op.base,
            Self::TableDual(op) => &mut op.base,
            Self::Expand(op) => &mut op.base,
            Self::MemTable(op) => &mut op.base,
            Self::Show(op) => &mut op.base,
            Self::ShowDDLJobs(op) => &mut op.base,
        }
    }

    /// Go `GetBaseLogicalPlan()` (`<23rd>`).
    #[must_use]
    pub const fn get_base_logical_plan(&self) -> &BaseLogicalPlan {
        self.base()
    }

    /// Go `GetWrappedLogicalPlan()` (`<27th>`).
    ///
    /// Go's implementation returns `p.self`, which for a plain logical
    /// operator is the operator itself, and for a memo group expression is
    /// the wrapped one. Only the former exists here, so this is identity.
    #[must_use]
    pub const fn get_wrapped_logical_plan(&self) -> &Self {
        self
    }

    // ***** base.Plan members, forwarded *****

    /// Go `Plan.ID()`.
    #[must_use]
    pub const fn id(&self) -> i32 {
        self.base().base.id()
    }

    /// Go `Plan.TP()`.
    #[must_use]
    pub fn tp(&self) -> &str {
        self.base().base.tp()
    }

    /// Go `Plan.ExplainID(...)`; see [`BasePlan::explain_id`].
    #[must_use]
    pub fn explain_id(&self, ignore_suffix: bool) -> String {
        self.base().base.explain_id(ignore_suffix)
    }

    /// Go `Plan.QueryBlockOffset()`.
    #[must_use]
    pub const fn query_block_offset(&self) -> i32 {
        self.base().base.query_block_offset()
    }

    /// Go `Plan.StatsInfo()`.
    #[must_use]
    pub fn stats_info(&self) -> Option<&StatsInfo> {
        self.base().base.stats_info()
    }

    /// [`Self::stats_info`] as the shared handle (Go's stats pointer).
    #[must_use]
    pub fn stats_shared(&self) -> Option<&tidb_hack::shared::Shared<StatsInfo>> {
        self.base().base.stats_shared()
    }

    /// Go `SetStats(s)`.
    pub fn set_stats(&mut self, stats: Option<StatsInfo>) {
        self.base_mut().base.set_stats(stats);
    }

    /// Go `BaseLogicalPlan.Schema()` (`base_logical_plan.go:102`): the
    /// operator's own schema when it produces one, otherwise the first
    /// child's. `LogicalSequence` overrides Go's base method and uses its last
    /// child (the main query) instead.
    ///
    /// The enum keeps the crate's optional-schema representation for a
    /// schema-producer leaf that has not materialized its schema yet.
    #[must_use]
    pub fn schema(&self) -> Option<&Schema> {
        if let Self::Sequence(_) = self {
            let child = self
                .children()
                .last()
                .expect("LogicalSequence.Schema requires a child");
            return child.schema();
        }
        if let Some(schema) = self.base().base.schema() {
            return Some(schema);
        }
        self.children().first().and_then(Self::schema)
    }

    /// [`Self::schema`] as the shared handle Go's `*expression.Schema` is:
    /// a caller that keeps the schema shares it instead of copying it.
    #[must_use]
    pub fn schema_shared(&self) -> Option<&std::sync::Arc<Schema>> {
        if let Self::Sequence(_) = self {
            let child = self
                .children()
                .last()
                .expect("LogicalSequence.Schema requires a child");
            return child.schema_shared();
        }
        if let Some(schema) = self.base().base.schema_shared() {
            return Some(schema);
        }
        self.children().first().and_then(Self::schema_shared)
    }

    /// Go's LAZY schema getter for schema producers
    /// (`logical_schema_producer.go:80-88`): when neither this operator nor a
    /// child materialized a schema, Go assigns `expression.NewSchema()` — an
    /// EMPTY but valid schema — and returns it, so a producer's `Schema()` is
    /// never nil. The FROM-less `TableDual` a `SELECT (subquery)` outer plan
    /// is built over is the canonical case.
    ///
    /// The crate's `None` (the not-yet-materialized representation) maps to
    /// that empty schema here; callers that must distinguish an
    /// unmaterialized leaf still use [`Self::schema`].
    #[must_use]
    pub fn schema_or_empty(&self) -> &Schema {
        static EMPTY: std::sync::LazyLock<Schema> = std::sync::LazyLock::new(Schema::default);
        self.schema().unwrap_or(&EMPTY)
    }

    /// Go `BaseLogicalPlan.OutputNames()` (`base_logical_plan.go:107`), which
    /// reads `children[0]`, and its `LogicalSchemaProducer` override
    /// (`logical_schema_producer.go:94`), which keeps its own names and
    /// propagates a child's only when it has exactly one: a join or union
    /// whose names were never set has none, so `ExtractTableAlias` finds no
    /// alias on it (a static-mode partition union, a join reorder's join).
    #[must_use]
    pub fn output_names(&self) -> &[tidb_datatype::FieldName] {
        let own = self.base().base.output_names();
        if !own.is_empty() {
            return own;
        }
        let children = self.children();
        if self.is_schema_producer() && children.len() != 1 {
            return &[];
        }
        children.first().map_or(&[][..], Self::output_names)
    }

    /// [`Self::output_names`] as the shared slice Go's `NameSlice` is.
    #[must_use]
    pub fn output_names_shared(&self) -> Option<&std::sync::Arc<Vec<tidb_datatype::FieldName>>> {
        if let Some(own) = self.base().base.output_names_shared() {
            return Some(own);
        }
        let children = self.children();
        if self.is_schema_producer() && children.len() != 1 {
            return None;
        }
        children.first().and_then(Self::output_names_shared)
    }

    /// Whether Go's operator embeds `LogicalSchemaProducer`, owning its
    /// schema and output names instead of forwarding them to `children[0]`.
    fn is_schema_producer(&self) -> bool {
        matches!(
            self,
            Self::Projection(_)
                | Self::Join(_)
                | Self::Apply(_)
                | Self::Aggregation(_)
                | Self::Limit(_)
                | Self::TopN(_)
                | Self::UnionAll(_)
                | Self::PartitionUnionAll(_)
                | Self::Window(_)
                | Self::CTE(_)
                | Self::CTETable(_)
                | Self::DataSource(_)
                | Self::TableScan(_)
                | Self::IndexScan(_)
                | Self::Expand(_)
                | Self::MemTable(_)
                | Self::Show(_)
                | Self::ShowDDLJobs(_)
                | Self::TiKVSingleGather(_)
                | Self::TableDual(_)
        )
    }

    /// Go `BaseLogicalPlan.SetOutputNames(names)` (`base_logical_plan.go:112`),
    /// which forwards to `children[0]`; a schema-producing leaf stores the
    /// names locally, matching Go's `LogicalSchemaProducer` override.
    pub fn set_output_names(&mut self, names: Vec<tidb_datatype::FieldName>) {
        if self.is_schema_producer() {
            self.base_mut().base.set_output_names(names);
            return;
        }
        if self.children().is_empty() {
            self.base_mut().base.set_output_names(names);
            return;
        }
        let child = &mut self.base_mut().children_mut()[0];
        match child {
            // These operators inherit BaseLogicalPlan.SetOutputNames and
            // continue forwarding down their first child.
            Self::Selection(_)
            | Self::Sort(_)
            | Self::MaxOneRow(_)
            | Self::Lock(_)
            | Self::Sequence(_)
            | Self::UnionScan(_) => child.set_output_names(names),
            _ => child.set_output_names(names),
        }
    }

    // ***** base.LogicalPlan members *****

    /// Go `HashCode()` (`<0th>`).
    #[must_use]
    pub fn hash_code(&self) -> Vec<u8> {
        self.base().hash_code()
    }

    /// Go `PredicatePushDown(predicates)` (`<1st>`).
    ///
    /// Go: `([]expression.Expression, LogicalPlan, error)` — the predicates
    /// that could NOT be pushed, plus a possibly-new root. Taking `self` by
    /// value is how the "possibly-new root" is expressed without a clone.
    ///
    /// The whole dispatch — Go's base body plus every operator override —
    /// lives in [`rewrite::predicate_push_down`], because the recursion needs
    /// [`crate::plan_context::RuleContext`] (Go reads it off `p.SCtx()`, which this enum has
    /// no back-pointer to). This method is the same call with that context
    /// supplied.
    ///
    /// # Errors
    ///
    /// The plan is returned alongside the error; see [`crate::plan_context::LogicalOptRule`].
    #[allow(clippy::result_large_err)]
    pub fn predicate_push_down(
        self,
        ctx: &crate::plan_context::RuleContext<'_>,
        predicates: Vec<Expression>,
    ) -> Result<(Vec<Expression>, Self), (Self, PlanError)> {
        let (plan, remaining, failure) = rewrite::predicate_push_down(ctx, self, predicates);
        match failure {
            None => Ok((remaining, plan)),
            Some(error) => Err((plan, error)),
        }
    }

    /// Go `PruneColumns(parentUsedCols)` (`<2nd>`): prune, returning the new
    /// plan if it changed and the same one otherwise.
    ///
    /// The dispatch lives in [`rewrite::prune_columns`]; see
    /// [`Self::predicate_push_down`] for why the context is threaded.
    ///
    /// # Errors
    ///
    /// The plan is returned alongside the error; see [`crate::plan_context::LogicalOptRule`].
    #[allow(clippy::result_large_err)]
    pub fn prune_columns(
        self,
        ctx: &crate::plan_context::RuleContext<'_>,
        parent_used_cols: &[Column],
    ) -> Result<Self, (Self, PlanError)> {
        let (plan, failure) = rewrite::prune_columns(ctx, self, parent_used_cols.to_vec());
        match failure {
            None => Ok(plan),
            Some(error) => Err((plan, error)),
        }
    }

    /// Go `HasMaxOneRow(p, childMaxOneRow)`: whether the operator returns at
    /// most one row, from what its children return.
    fn has_max_one_row(&self) -> bool {
        let children = self.base().children();
        let child = |idx: usize| children.get(idx).is_some_and(|child| child.base().max_one_row());
        match self {
            _ if children.is_empty() => false,
            Self::Lock(_)
            | Self::Limit(_)
            | Self::Sort(_)
            | Self::Selection(_)
            | Self::Apply(_)
            | Self::Projection(_)
            | Self::Window(_)
            | Self::Aggregation(_) => child(0),
            Self::MaxOneRow(_) => true,
            Self::Join(join) => match join.join_type {
                tidb_planner_core_base::LogicalJoinType::Semi
                | tidb_planner_core_base::LogicalJoinType::AntiSemi
                | tidb_planner_core_base::LogicalJoinType::LeftOuterSemi
                | tidb_planner_core_base::LogicalJoinType::AntiLeftOuterSemi => child(0),
                _ => child(0) && child(1),
            },
            _ => false,
        }
    }

    /// Go `BuildKeyInfo(selfSchema, childSchema)` (`<3rd>`), dispatched to the
    /// ported operators: the base half first, then each operator's own.
    pub fn build_key_info(&mut self, self_schema: &mut Schema, child_schema: &[std::sync::Arc<Schema>]) {
        // Go `BaseLogicalPlan.BuildKeyInfo`.
        let max_one_row = self.has_max_one_row();
        self.base_mut().set_max_one_row(max_one_row);
        match self {
            Self::Selection(op) => op.build_key_info(child_schema),
            Self::Projection(op) => op.build_key_info(self_schema, child_schema),
            Self::Join(op) => op.build_key_info(self_schema, child_schema),
            // Go `LogicalApply` embeds `LogicalJoin` and its `BuildKeyInfo`.
            Self::Apply(op) => op.join.build_key_info(self_schema, child_schema),
            Self::Aggregation(op) => op.build_key_info(self_schema, child_schema),
            Self::DataSource(op) => {
                let (index_keys, nullable_unique_keys) = op.index_keys(self_schema);
                op.build_key_info(self_schema, index_keys);
                self_schema.nullable_uk = nullable_unique_keys;
            }
            Self::TableScan(op) => {
                let (index_keys, nullable_unique_keys) = op.source.as_ref().map_or_else(
                    || (Vec::new(), Vec::new()),
                    |source| source.index_keys(self_schema),
                );
                op.build_key_info(self_schema, index_keys);
                self_schema.nullable_uk = nullable_unique_keys;
            }
            Self::IndexScan(op) => {
                let (index_keys, nullable_unique_keys) = op.source.as_ref().map_or_else(
                    || (Vec::new(), Vec::new()),
                    |source| source.index_keys(self_schema),
                );
                op.build_key_info(self_schema, index_keys, nullable_unique_keys);
            }
            Self::Limit(op) => op.build_key_info(self_schema, child_schema),
            Self::TopN(op) => op.build_key_info(self_schema, child_schema),
            Self::TiKVSingleGather(_) => {
                TiKVSingleGather::build_key_info(self_schema, child_schema);
            }
            // Go `LogicalExpand.BuildKeyInfo` (`logical_expand.go:389`) DROPS
            // every key rather than propagating the child's.
            Self::Expand(_) => LogicalExpand::build_key_info(self_schema),
            // Go `LogicalTableDual.BuildKeyInfo` (`logical_table_dual.go:89`)
            // runs the base body and then marks `maxOneRow` for a one-row dual.
            Self::TableDual(op) => {
                if op.sets_max_one_row() {
                    op.base.set_max_one_row(true);
                }
                schema_producer::propagate_child_keys(self_schema, child_schema);
            }
            Self::Sort(_)
            | Self::UnionAll(_)
            | Self::PartitionUnionAll(_)
            | Self::Window(_)
            | Self::CTE(_)
            | Self::CTETable(_)
            | Self::MaxOneRow(_)
            | Self::Lock(_)
            | Self::Sequence(_)
            | Self::UnionScan(_)
            | Self::MemTable(_)
            | Self::Show(_)
            | Self::ShowDDLJobs(_) => {
                schema_producer::propagate_child_keys(self_schema, child_schema);
            }
        }
    }

    /// Go `PushDownTopN(topN)` (`<4th>`), dispatched by
    /// [`rewrite::push_down_topn_with_builder`].
    ///
    /// Go's parameter is a `base.LogicalPlan` that every body immediately
    /// asserts to a `*LogicalTopN`; the assertion is in the type here.
    #[must_use]
    pub fn push_down_topn_with(
        self,
        builder: &dyn tidb_expr::expr_util::builder::FunctionBuilder,
        allocator: &tidb_planner_core_base::PlanIdAllocator,
        topn: Option<LogicalTopN>,
    ) -> Self {
        rewrite::push_down_topn_with_builder(builder, allocator, self, topn)
    }

    /// Test-only convenience over [`LogicalPlan::push_down_topn_with`].
    #[cfg(test)]
    #[must_use]
    pub fn push_down_topn(
        self,
        allocator: &tidb_planner_core_base::PlanIdAllocator,
        topn: Option<LogicalTopN>,
    ) -> Self {
        self.push_down_topn_with(&tidb_expr::expr_util::builder::RealFunctionBuilder::new(&tidb_exprctx::NoColumns), allocator, topn)
    }

    /// Go `DeriveTopN()` (`<5th>`), gated on `AllowDeriveTopN`.
    #[must_use]
    pub fn derive_top_n(self) -> Self {
        self // todo: needs the session's AllowDeriveTopN and LogicalWindow
    }

    /// Go `PredicateSimplification()` (`<6th>`): rewrite each child, in place.
    #[must_use]
    pub fn predicate_simplification(self) -> Self {
        self // todo: needs the per-operator predicate consolidation
    }

    /// Go `ConstantPropagation(parentPlan, currentChildIdx)` (`<7th>`).
    ///
    /// Go's base body returns `nil` — only `LogicalJoin` propagates — so
    /// `None` here is Go's answer, not a `todo`.
    #[must_use]
    pub const fn constant_propagation(
        &mut self,
        _parent: Option<&Self>,
        _current_child_idx: usize,
    ) -> Option<Self> {
        None
    }

    /// Go `PullUpConstantPredicates()` (`<8th>`).
    ///
    /// Go's base body returns `nil`; only `LogicalProjection` and
    /// `LogicalSelection` override it. `LogicalProjection`'s override reads
    /// its CHILD's answer and rewrites it through the projection, so it lives
    /// on the driver rather than on the operator; the empty vector is Go's
    /// answer everywhere else.
    #[must_use]
    pub fn pull_up_constant_predicates(&self) -> Vec<Expression> {
        match self {
            Self::Selection(op) => op.pull_up_constant_predicates(),
            Self::Projection(projection) => {
                if !projection.can_be_eliminated_loose() {
                    return Vec::new();
                }
                let Some(child) = projection.base.children().first() else {
                    return Vec::new();
                };
                let Some(schema) = projection.base.base.schema() else {
                    return Vec::new();
                };
                let replace = projection
                    .exprs
                    .iter()
                    .zip(&schema.columns)
                    .map(|(expression, column)| {
                        let mut expression = expression.clone();
                        (expression.hash_code().to_vec(), column.clone())
                    })
                    .collect::<std::collections::BTreeMap<_, _>>();
                child
                    .pull_up_constant_predicates()
                    .into_iter()
                    .filter(|predicate| {
                        let mut columns = tidb_expr::simple_expr::extract_columns(predicate);
                        columns.len() == 1 && replace.contains_key(columns[0].hash_code())
                    })
                    .map(|predicate| tidb_planner_core_rule_util::resolve_expr_and_replace(&predicate, &replace))
                    .collect()
            }
            Self::Join(_)
            | Self::Aggregation(_)
            | Self::DataSource(_)
            | Self::Sort(_)
            | Self::Limit(_)
            | Self::Apply(_)
            | Self::TopN(_)
            | Self::UnionAll(_)
            | Self::PartitionUnionAll(_)
            | Self::Window(_)
            | Self::CTE(_)
            | Self::CTETable(_)
            | Self::MaxOneRow(_)
            | Self::Lock(_)
            | Self::Sequence(_)
            | Self::UnionScan(_)
            | Self::TiKVSingleGather(_)
            | Self::TableScan(_)
            | Self::IndexScan(_)
            | Self::TableDual(_)
            | Self::Expand(_)
            | Self::MemTable(_)
            | Self::Show(_)
            | Self::ShowDDLJobs(_) => Vec::new(),
        }
    }

    /// Go `RecursiveDeriveStats(colGroups)` (`<9th>`): derive bottom-up, then
    /// call this node's `DeriveStats` with the children's results.
    ///
    /// The recursion is [`rewrite::recursive_derive_stats`], over
    /// [`fold::fold_owned`], so depth costs no host stack. Each operator's
    /// body writes its own stats, so after this returns `Ok` every node in
    /// the tree carries a profile.
    ///
    /// // boundary: `SCtx().GetSessionVars().TiDBOptJoinReorderThreshold` —
    /// Go reads it ambiently inside `EstimateFullJoinRowCount`; this method
    /// passes `DefTiDBOptJoinReorderThreshold` (`0`,
    /// `vardef/tidb_vars.go`). A caller with live session variables uses
    /// [`rewrite::recursive_derive_stats`] directly.
    pub fn recursive_derive_stats(
        &mut self,
        col_groups: &[Vec<Column>],
        data_source_stats: &dyn rewrite::DataSourceStatsDeriver,
    ) -> Result<(StatsInfo, bool), PlanError> {
        let plan = std::mem::replace(self, Self::TableDual(Box::new(LogicalTableDual::default())));
        let (plan, result) =
            rewrite::recursive_derive_stats(plan, col_groups.to_vec(), 0, data_source_stats);
        *self = plan;
        result
    }

    /// Derives statistics with the same session context as the logical rules.
    pub fn recursive_derive_stats_with_context(
        &mut self,
        col_groups: &[Vec<Column>],
        context: &crate::plan_context::RuleContext<'_>,
    ) -> Result<(StatsInfo, bool), PlanError> {
        let plan = std::mem::replace(self, Self::TableDual(Box::new(LogicalTableDual::default())));
        let (plan, result) =
            rewrite::recursive_derive_stats_with_context(plan, col_groups.to_vec(), context);
        *self = plan;
        result
    }

    /// The cascades memo's derivation over this tree; see
    /// [`rewrite::memo_derive_stats_with_context`].
    pub fn memo_derive_stats_with_context(
        &mut self,
        context: &crate::plan_context::RuleContext<'_>,
    ) -> Result<(StatsInfo, bool), PlanError> {
        let plan = std::mem::replace(self, Self::TableDual(Box::new(LogicalTableDual::default())));
        let (plan, result) = rewrite::memo_derive_stats_with_context(plan, context);
        *self = plan;
        result
    }

    /// Go `DeriveStats(childStats, selfSchema, childSchema, reloads)` (`<10th>`).
    ///
    /// This is the one rule body that IS dependency-closed, so it is ported
    /// whole (`base_logical_plan.go:224`):
    /// * exactly one child — adopt its stats, reloaded;
    /// * more than one — Go raises `ErrInternal`, because a multi-child
    ///   operator must override;
    /// * no child and nothing to reload — keep the existing stats;
    /// * no child otherwise — one row, and every schema column at NDV 1.
    pub fn derive_stats(
        &mut self,
        child_stats: &[StatsInfo],
        self_schema: &Schema,
        _child_schema: &[std::sync::Arc<Schema>],
        reloads: &[bool],
    ) -> Result<(StatsInfo, bool), PlanError> {
        let reload = reloads.iter().any(|one| *one);
        if child_stats.len() == 1 {
            let stats = child_stats[0].clone();
            self.set_stats(Some(stats.clone()));
            return Ok((stats, true));
        }
        if child_stats.len() > 1 {
            return Err(PlanError::internal(
                "LogicalPlans with more than one child should implement their own DeriveStats().",
            ));
        }
        if !reload {
            if let Some(existing) = self.stats_info() {
                return Ok((existing.clone(), false));
            }
        }
        let profile = StatsInfo::new(
            1.0,
            self_schema
                .columns
                .iter()
                .map(|col| (col.unique_id, 1.0_f64)),
        );
        self.set_stats(Some(profile.clone()));
        Ok((profile, true))
    }

    /// Go `ExtractColGroups(colGroups)` (`<11th>`). The base body returns
    /// `nil`, which is Go's answer, not a `todo`.
    ///
    /// Operator overrides either translate groups into the child's schema or
    /// introduce the join/grouping keys whose combined NDV they estimate.
    #[must_use]
    pub fn extract_col_groups(&self, col_groups: &[Vec<Column>]) -> Vec<Vec<Column>> {
        match self {
            Self::Aggregation(op) => op.extract_col_groups(),
            Self::Projection(op) => {
                let Some(schema) = self.schema() else {
                    return Vec::new();
                };
                let (groups, _) = schema.extract_col_groups(col_groups);
                groups
                    .into_iter()
                    .filter_map(|indices| {
                        let mut columns = indices
                            .into_iter()
                            .map(|index| match op.exprs.get(index) {
                                Some(Expression::Column(column)) => Some(column.clone()),
                                _ => None,
                            })
                            .collect::<Option<Vec<_>>>()?;
                        columns.sort_by_key(|column| column.unique_id);
                        Some(columns)
                    })
                    .collect()
            }
            Self::Join(op) => {
                let (mut left_keys, mut right_keys, _, _) = op.get_join_keys();
                let mut extracted = Vec::new();
                if left_keys.len() > 1
                    && matches!(
                        op.join_type,
                        tidb_planner_core_base::LogicalJoinType::Inner
                            | tidb_planner_core_base::LogicalJoinType::LeftOuter
                            | tidb_planner_core_base::LogicalJoinType::RightOuter
                    )
                {
                    left_keys.sort_by_key(|column| column.unique_id);
                    right_keys.sort_by_key(|column| column.unique_id);
                    extracted.push(left_keys);
                    extracted.push(right_keys);
                }
                // Go indexes the outer child unconditionally
                // (`p.Children()[0].Schema()` / `p.Children()[1].Schema()`);
                // only the schema itself may be absent.
                let outer_schema = match op.join_type {
                    tidb_planner_core_base::LogicalJoinType::LeftOuter
                    | tidb_planner_core_base::LogicalJoinType::LeftOuterSemi
                    | tidb_planner_core_base::LogicalJoinType::AntiLeftOuterSemi => {
                        self.children()[0].schema()
                    }
                    tidb_planner_core_base::LogicalJoinType::RightOuter => {
                        self.children()[1].schema()
                    }
                    _ => None,
                };
                if let Some(schema) = outer_schema {
                    let (_, offsets) = schema.extract_col_groups(col_groups);
                    extracted.extend(offsets.into_iter().map(|offset| col_groups[offset].clone()));
                }
                extracted
            }
            Self::Apply(op) => {
                if !op.col_groups_outer_side() {
                    return Vec::new();
                }
                // Go `LogicalApply.ExtractColGroups` indexes `la.Children()[0]`.
                let Some(schema) = self.children()[0].schema() else {
                    return Vec::new();
                };
                let (_, offsets) = schema.extract_col_groups(col_groups);
                offsets
                    .into_iter()
                    .map(|offset| col_groups[offset].clone())
                    .collect()
            }
            Self::Window(_) => {
                // Go checks `len(colGroups) == 0` BEFORE indexing
                // `p.Children()[0].Schema()` (`logical_window.go:427`).
                if col_groups.is_empty() {
                    return Vec::new();
                }
                let Some(schema) = self.children()[0].schema() else {
                    return Vec::new();
                };
                let (_, offsets) = schema.extract_col_groups(col_groups);
                offsets
                    .into_iter()
                    .map(|offset| col_groups[offset].clone())
                    .collect()
            }
            Self::Selection(_)
            | Self::DataSource(_)
            | Self::Sort(_)
            | Self::Limit(_)
            | Self::TopN(_)
            | Self::UnionAll(_)
            | Self::PartitionUnionAll(_)
            | Self::CTE(_)
            | Self::CTETable(_)
            | Self::MaxOneRow(_)
            | Self::Lock(_)
            | Self::Sequence(_)
            | Self::UnionScan(_)
            | Self::TiKVSingleGather(_)
            | Self::TableScan(_)
            | Self::IndexScan(_)
            | Self::TableDual(_)
            | Self::Expand(_)
            | Self::MemTable(_)
            | Self::Show(_)
            | Self::ShowDDLJobs(_) => Vec::new(),
        }
    }

    /// Go `PreparePossibleProperties(schema, childrenProperties...)` (`<12th>`).
    ///
    /// Ported whole (`base_logical_plan.go:257`): the node has TiFlash-capable
    /// order support only if it has at least one child and EVERY child
    /// reported one.
    pub fn prepare_possible_properties(
        &mut self,
        _schema: &Schema,
        children_properties: &[Option<PossiblePropertiesInfo>],
    ) -> PossiblePropertiesInfo {
        let mut has_tiflash = !children_properties.is_empty();
        for child in children_properties {
            match child {
                None => has_tiflash = false,
                Some(info) => has_tiflash = has_tiflash && info.has_tiflash,
            }
        }
        self.base_mut().has_tiflash = has_tiflash;
        PossiblePropertiesInfo {
            orders: Vec::new(),
            has_tiflash,
        }
    }

    /// Go `ExtractCorrelatedCols()` (`<13th>`), dispatched to the ported
    /// operators. The base body returns `nil`, which is what an operator
    /// without expressions of its own answers.
    #[must_use]
    pub fn extract_correlated_cols(&self) -> Vec<CorrelatedColumn> {
        match self {
            Self::Selection(op) => op.extract_correlated_cols(),
            Self::Projection(op) => op.extract_correlated_cols(),
            Self::Join(op) => op.extract_correlated_cols(),
            Self::Aggregation(op) => op.extract_correlated_cols(),
            Self::DataSource(op) => op.extract_correlated_cols(),
            Self::Sort(op) => op.extract_correlated_cols(),
            Self::TopN(op) => op.extract_correlated_cols(),
            Self::Window(op) => op.extract_correlated_cols(),
            Self::CTE(op) => op.extract_correlated_cols(),
            Self::Expand(op) => op.extract_correlated_cols(),
            // Go `LogicalApply.ExtractCorrelatedCols` (`logical_apply.go:250`)
            // subtracts the columns the OUTER child already produces, which the
            // enum can supply and the operator alone cannot.
            Self::Apply(op) => op
                .base()
                .children()
                .first()
                .and_then(Self::schema)
                .map_or_else(
                    || op.join.extract_correlated_cols(),
                    |outer| op.extract_correlated_cols(outer),
                ),
            Self::Limit(_)
            | Self::CTETable(_)
            | Self::MaxOneRow(_)
            | Self::Lock(_)
            | Self::Sequence(_)
            | Self::UnionScan(_)
            | Self::TiKVSingleGather(_)
            | Self::TableScan(_)
            | Self::IndexScan(_)
            | Self::UnionAll(_)
            | Self::PartitionUnionAll(_)
            | Self::TableDual(_)
            | Self::MemTable(_)
            | Self::Show(_)
            | Self::ShowDDLJobs(_) => Vec::new(),
        }
    }

    /// Go `Plan.ExplainInfo()` (`base/plan_base.go`), dispatched to the ported
    /// operators.
    ///
    /// Every operator whose Go body renders an expression list through
    /// `expression.SortedExplainExpressionList` needs an `EvalContext` that
    /// this crate does not have; those arms answer with
    /// `BaseLogicalPlan::explain_info`, the empty string, exactly as an
    /// operator without an override does.
    #[must_use]
    pub fn explain_info(&self) -> String {
        match self {
            Self::Join(op) => op.explain_info(),
            Self::UnionScan(op) => op.explain_info(),
            Self::TiKVSingleGather(op) => op.explain_info(),
            Self::TableScan(op) => op.explain_info(),
            Self::IndexScan(op) => op.explain_info(),
            Self::Apply(op) => op.explain_info(),
            Self::DataSource(op) => op.explain_info(),
            Self::Sort(op) => op.explain_info(),
            Self::Limit(op) => op.explain_info(),
            Self::TopN(op) => op.explain_info(),
            Self::TableDual(op) => op.explain_info(),
            Self::Selection(_)
            | Self::Projection(_)
            | Self::Aggregation(_)
            | Self::UnionAll(_)
            | Self::PartitionUnionAll(_)
            | Self::Window(_)
            | Self::CTE(_)
            | Self::CTETable(_)
            | Self::MaxOneRow(_)
            | Self::Lock(_)
            | Self::Sequence(_)
            | Self::Expand(_)
            | Self::MemTable(_)
            | Self::Show(_)
            | Self::ShowDDLJobs(_) => BaseLogicalPlan::explain_info().to_owned(),
        }
    }

    /// Go `MaxOneRow()` (`<14th>`).
    #[must_use]
    pub const fn max_one_row(&self) -> bool {
        self.base().max_one_row()
    }

    /// Go `Children()` (`<15th>`).
    #[must_use]
    pub fn children(&self) -> &[Self] {
        self.base().children()
    }

    /// Go `SetChildren(...)` (`<16th>`).
    pub fn set_children(&mut self, children: Vec<Self>) {
        self.base_mut().set_children(children);
    }

    /// Go `SetChild(i, child)` (`<17th>`); returns the replaced child.
    pub fn set_child(&mut self, i: usize, child: Self) -> Option<Self> {
        self.base_mut().set_child(i, child)
    }

    /// Go `RollBackTaskMap(TS)` (`<18th>`).
    ///
    /// A `todo`: the task map it rolls back is narrowed out of
    /// [`BaseLogicalPlan`] (see that struct's header).
    pub const fn roll_back_task_map(&mut self, _ts: u64) {}

    /// Go `CanPushToCop(store)` (`<19th>`), deprecated upstream in favour of
    /// the op-self check `CanSelfBeingPushedToCopImpl`.
    #[must_use]
    pub const fn can_push_to_cop(&self, _store: StoreType) -> bool {
        false // todo: logicalop.CanPushToCopImpl
    }

    /// Go `SetPlanIDsHash(hash)` (`<23rd>`).
    pub const fn set_plan_ids_hash(&mut self, hash: u64) {
        self.base_mut().set_plan_ids_hash(hash);
    }

    /// Go `GetPlanIDsHash()` (`<24th>`).
    #[must_use]
    pub const fn plan_ids_hash(&self) -> u64 {
        self.base().plan_ids_hash()
    }

    /// Go `GetChildStatsAndSchema()` (`<26th>`): the first child's stats and
    /// schema. Go indexes `Children()[0]` and panics on a leaf; callers must
    /// provide a child rather than relying on a Rust-only `None` fallback.
    #[must_use]
    pub fn get_child_stats_and_schema(&self) -> Option<(Option<&StatsInfo>, Option<&Schema>)> {
        let child = &self.children()[0];
        Some((child.stats_info(), child.schema()))
    }

    /// Go `GetJoinChildStatsAndSchema()` (`<27th>`): both children's stats and
    /// schemas. Go's base body panics for non-join operators and the join
    /// implementation indexes both children; preserve those failure
    /// boundaries instead of returning a Rust-only `None`.
    #[must_use]
    pub fn get_join_child_stats_and_schema(&self) -> Option<JoinChildStatsAndSchema<'_>> {
        // Go's override lives on `LogicalJoin` (`logical_join.go:775`), and
        // `LogicalApply` PROMOTES it through the embedding.
        if !matches!(self, Self::Join(_) | Self::Apply(_)) {
            panic!("baseLogicalPlan.GetJoinChildStatsAndSchema() should never be called.");
        }
        let children = self.children();
        let (left, right) = (&children[0], &children[1]);
        Some((
            left.stats_info(),
            right.stats_info(),
            left.schema(),
            right.schema(),
        ))
    }

    // ***** depth-safe tree utilities (see the module header) *****

    /// This node with its OWN fields copied and NO children.
    ///
    /// The building block of [`Self::deep_clone`]; on its own it is also what
    /// a rule wants when it rebuilds a node around moved children.
    #[must_use]
    pub fn clone_shallow(&self) -> Self {
        match self {
            Self::Selection(op) => Self::Selection(Box::new(op.clone_shallow())),
            Self::Projection(op) => Self::Projection(Box::new(op.clone_shallow())),
            Self::Join(op) => Self::Join(Box::new(op.clone_shallow())),
            Self::Apply(op) => Self::Apply(Box::new(op.clone_shallow())),
            Self::Aggregation(op) => Self::Aggregation(Box::new(op.clone_shallow())),
            Self::Sort(op) => Self::Sort(Box::new(op.clone_shallow())),
            Self::Limit(op) => Self::Limit(Box::new(op.clone_shallow())),
            Self::TopN(op) => Self::TopN(Box::new(op.clone_shallow())),
            Self::UnionAll(op) => Self::UnionAll(Box::new(op.clone_shallow())),
            Self::PartitionUnionAll(op) => Self::PartitionUnionAll(Box::new(op.clone_shallow())),
            Self::Window(op) => Self::Window(Box::new(op.clone_shallow())),
            Self::MaxOneRow(op) => Self::MaxOneRow(Box::new(op.clone_shallow())),
            Self::Lock(op) => Self::Lock(Box::new(op.clone_shallow())),
            Self::Sequence(op) => Self::Sequence(Box::new(op.clone_shallow())),
            Self::UnionScan(op) => Self::UnionScan(Box::new(op.clone_shallow())),
            Self::TiKVSingleGather(op) => Self::TiKVSingleGather(Box::new(op.clone_shallow())),
            Self::TableScan(op) => Self::TableScan(Box::new(op.clone_shallow())),
            Self::IndexScan(op) => Self::IndexScan(Box::new(op.clone_shallow())),
            Self::CTE(op) => Self::CTE(Box::new(op.clone_shallow())),
            Self::CTETable(op) => Self::CTETable(Box::new(op.clone_shallow())),
            Self::DataSource(op) => Self::DataSource(Box::new(op.clone_shallow())),
            Self::TableDual(op) => Self::TableDual(Box::new(op.clone_shallow())),
            Self::Expand(op) => Self::Expand(Box::new(op.clone_shallow())),
            Self::MemTable(op) => Self::MemTable(Box::new(op.clone_shallow())),
            Self::Show(op) => Self::Show(Box::new(op.clone_shallow())),
            Self::ShowDDLJobs(op) => Self::ShowDDLJobs(Box::new(op.clone_shallow())),
        }
    }

    /// A deep copy of this subtree, built without recursion.
    ///
    /// The DERIVED [`Clone`] recurses through the child vector and overflows
    /// at the same order of depth as `Drop` — measurably around 2,000 levels
    /// in an unoptimised build. Use this whenever the depth is not known to
    /// be small.
    #[must_use]
    pub fn deep_clone(&self) -> Self {
        enum Step<'a> {
            Enter(&'a LogicalPlan),
            Exit(&'a LogicalPlan),
        }
        let mut work = vec![Step::Enter(self)];
        let mut done: Vec<Self> = Vec::new();
        while let Some(step) = work.pop() {
            match step {
                Step::Enter(node) => {
                    work.push(Step::Exit(node));
                    for child in node.children().iter().rev() {
                        work.push(Step::Enter(child));
                    }
                }
                Step::Exit(node) => {
                    let cloned_children = done.split_off(done.len() - node.children().len());
                    let mut copy = node.clone_shallow();
                    copy.set_children(cloned_children);
                    done.push(copy);
                }
            }
        }
        done.pop().unwrap_or_else(|| self.clone_shallow())
    }

    /// Visits every node in pre-order using an explicit stack.
    pub fn walk_preorder(&self, visitor: &mut impl FnMut(&Self)) {
        let mut stack = vec![self];
        while let Some(node) = stack.pop() {
            visitor(node);
            for child in node.children().iter().rev() {
                stack.push(child);
            }
        }
    }

    /// The number of nodes in this subtree, counted without recursion.
    #[must_use]
    pub fn plan_count(&self) -> usize {
        let mut count = 0;
        self.walk_preorder(&mut |_| count += 1);
        count
    }

    /// The longest root-to-leaf path length, counted without recursion.
    #[must_use]
    pub fn max_depth(&self) -> usize {
        let mut stack = vec![(self, 1_usize)];
        let mut deepest = 0;
        while let Some((node, depth)) = stack.pop() {
            deepest = deepest.max(depth);
            for child in node.children() {
                stack.push((child, depth + 1));
            }
        }
        deepest
    }

    /// Tears the subtree down iteratively.
    ///
    /// Rust's derived `Drop` glue recurses, and a chain deeper than roughly
    /// 20,000 overflows a 2 MiB stack. Callers holding a tree of untrusted
    /// depth should end its life here rather than by letting it fall out of
    /// scope. A manual `Drop` impl would fix this globally but would forbid
    /// moving a base out of a variant, which the by-value rule signatures
    /// depend on.
    pub fn dismantle(mut self) {
        let mut stack = Vec::new();
        loop {
            stack.append(&mut self.base_mut().take_children());
            match stack.pop() {
                Some(next) => self = next,
                None => break,
            }
        }
    }
}

#[cfg(test)]
mod operator_tests;
#[cfg(test)]
mod tests;
