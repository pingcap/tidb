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

//! The root of the plan interface tree.
//!
//! Go sources:
//! * `pkg/planner/core/base/plan_base.go` — the `Plan` interface (lines 45-94),
//!   `JoinType` (305-371), `PossiblePropertiesInfo` (383-440).
//! * `pkg/planner/core/operator/baseimpl/plan.go` — the `Plan` struct every
//!   operator embeds (lines 31-166).
//!
//! SEED of `pkg/planner/core`: this file carries the base state and the
//! `base.Plan` member surface. The operator set is a later batch.
//!
//! # Narrowings, by name
//!
//! * `Plan.SCtx()` / `SetSCtx` / `PlanContext`. Go's plan holds a live
//!   `sessionctx`, which is how `NewBasePlan` allocates its id
//!   (`ctx.GetSessionVars().PlanID.Add(1)`) and how `ExplainID` reads
//!   `StmtCtx.IgnoreExplainIDSuffix`. No session owner exists here, so id
//!   allocation is an explicit [`PlanIdAllocator`] argument and the explain
//!   suffix is an explicit `ignore_suffix` parameter. An absent field cannot
//!   be read as a wrong answer.
//! * `Plan.ReplaceExprColumns`. The default Go body is empty and every real
//!   body walks operator-specific expressions, which do not exist yet; the
//!   method is present with its signature and the base no-op body.
//! * `Plan.CloneForPlanCache`. Go returns `(nil, false)` from the base and
//!   relies on generated per-operator clones (`plan_clone_generator.go`).
//!   [`BasePlan::clone_for_plan_cache`] keeps the base contract, returning
//!   `None`.
//! * `PlanSize` / `MemoryUsage` return a source-shaped byte estimate over
//!   Rust's own layout; the absolute number is not Go's, only the shape
//!   (`base size + len(tp)`) is.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

mod plan_tree;
pub use plan_tree::PlanTree;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;

use tidb_datatype::FieldName;
use tidb_expr::column::Column;
use tidb_expr::schema::Schema;
use tidb_exprctx::EvalError;

use tidb_planner_property::stats_info::StatsInfo;

/// Go `ctx.GetSessionVars().PlanID.Add(1)`, without the session.
///
/// `baseimpl.NewBasePlan` takes its id from a per-statement counter on the
/// session variables. This crate has no session, so the counter is passed in
/// explicitly. It is monotonic and starts at zero, so the first allocated id
/// is `1`, exactly as Go's `Add(1)` returns.
#[derive(Debug, Default)]
pub struct PlanIdAllocator {
    next: AtomicI32,
}

impl PlanIdAllocator {
    /// A fresh allocator whose first [`Self::alloc`] returns `1`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            next: AtomicI32::new(0),
        }
    }

    /// Go `SessionVars.PlanID` as a statement left it: an allocator whose
    /// first [`Self::alloc`] returns `current + 1`, for a plan the statement
    /// builds later (a foreign-key cascade's `OptimizeForForeignKeyCascade`).
    #[must_use]
    pub const fn continuing_from(current: i32) -> Self {
        Self {
            next: AtomicI32::new(current),
        }
    }

    /// Go `PlanID.Add(1)`: the next plan id.
    pub fn alloc(&self) -> i32 {
        self.next.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// The last id handed out, without allocating one.
    pub fn current(&self) -> i32 {
        self.next.load(Ordering::Relaxed)
    }

    /// Go `PlanID.Store(current)`: the next [`Self::alloc`] returns
    /// `current + 1` again, as `buildLogicalPlan` restarts the counter for
    /// each round of a statement's planning.
    pub fn store(&self, current: i32) {
        self.next.store(current, Ordering::Relaxed);
    }
}

/// Go `SessionVars.AllocPlanColumnID()`: the source of a plan column's
/// `UniqueID`.
///
/// The plan-id counter already lives on [`PlanIdAllocator`]; column ids are a
/// separate Go counter with a wider type, so they get their own here.
#[derive(Debug, Default)]
pub struct ColumnIdAllocator {
    next: std::sync::atomic::AtomicI64,
}

impl ColumnIdAllocator {
    /// A fresh allocator whose first [`Self::alloc`] returns `1`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            next: std::sync::atomic::AtomicI64::new(0),
        }
    }

    /// Go `PlanColumnID.Add(1)`.
    pub fn alloc(&self) -> i64 {
        self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1
    }

    /// The last id handed out, without allocating one.
    pub fn current(&self) -> i64 {
        self.next.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Go `PlanColumnID.Store(current)`: the next [`Self::alloc`] returns
    /// `current + 1` again, as `buildLogicalPlan` restarts the counter for
    /// each round of a statement's planning.
    pub fn store(&self, current: i64) {
        self.next.store(current, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Go `baseimpl.Plan`: the state every plan operator embeds.
///
/// Field-for-field with the source struct except for `ctx`, which is narrowed
/// out (see the module header), and for `schema`/`output_names`, which Go
/// keeps on `logicalop.LogicalSchemaProducer` and the operator structs rather
/// than on `baseimpl.Plan`. They live here because in Rust the enum variants
/// share exactly one base struct, and a schema-less operator simply leaves
/// them `None`/empty — which is also what Go's `baseimpl.Plan.OutputNames()`
/// returns.
#[derive(Clone, Debug, Default)]
pub struct BasePlan {
    /// Go `id`.
    id: i32,
    /// Go `tp`: the plan-codec operator name, e.g. `"Selection"`,
    /// stored inline: every candidate plan is built and copied with it.
    tp: tidb_ast::Name,
    /// Go `qbBlock`: the query-block offset a hint is resolved against.
    query_block_offset: i32,
    /// Go `stats`, `plan-cache-clone:"shallow"`.
    /// Shared like Go's `*property.StatsInfo`: candidates and parents that
    /// take a plan's stats copy the handle, not the statistics.
    stats: Option<tidb_hack::shared::Shared<StatsInfo>>,
    /// Go `Plan.Schema()`; `None` when the operator derives it from a child.
    ///
    /// Go holds a `*expression.Schema`, and a plan copy or a child-derived
    /// schema shares the pointer; the `Arc` is that sharing, so cloning a
    /// plan tree (join reorder, predicate push-down, the task memo) does not
    /// copy every column of every operator.
    schema: Option<Arc<Schema>>,
    /// The result types of [`Self::schema`]'s columns, derived once: every
    /// execution of a cached plan builds its executors from them. Every
    /// schema mutator clears it.
    ret_types: std::sync::OnceLock<Option<Arc<[tidb_datatype::FieldType]>>>,
    /// Go `types.NameSlice`, shared like the slice header Go copies;
    /// `None` is the empty slice.
    output_names: Option<Arc<Vec<FieldName>>>,
    /// Go `NoncacheableReason`.
    noncacheable_reason: String,
}

/// Go `PlanSize = unsafe.Sizeof(Plan{})` (`baseimpl/plan.go:131`): 72 bytes on
/// 64-bit. The plan cache charges plans by Go's weight, not this port's own
/// layout, so the constant is Go's.
pub const PLAN_SIZE: i64 = 72;

impl BasePlan {
    /// Go `baseimpl.NewBasePlan(ctx, tp, qbBlock)`.
    #[must_use]
    pub fn new(
        allocator: &PlanIdAllocator,
        tp: impl Into<tidb_ast::Name>,
        query_block_offset: i32,
    ) -> Self {
        Self {
            id: allocator.alloc(),
            tp: tp.into(),
            query_block_offset,
            ..Self::default()
        }
    }

    /// Go `baseimpl.NewBasePlan` with a caller-chosen id.
    ///
    /// Tests and re-materialised plans need a fixed id; production callers
    /// should use [`Self::new`] so ids stay statement-unique.
    #[must_use]
    pub fn with_id(id: i32, tp: impl Into<tidb_ast::Name>, query_block_offset: i32) -> Self {
        Self {
            id,
            tp: tp.into(),
            query_block_offset,
            ..Self::default()
        }
    }

    /// Go `Plan.ID()`.
    #[must_use]
    pub const fn id(&self) -> i32 {
        self.id
    }

    /// Go `Plan.SetID(id)`.
    pub const fn set_id(&mut self, id: i32) {
        self.id = id;
    }

    /// Go `Plan.TP(...bool)`. The variadic argument selects a normalised name
    /// in a handful of operators and is unread by the base implementation.
    #[must_use]
    pub fn tp(&self) -> &str {
        &self.tp
    }

    /// Go `Plan.SetTP(tp)`.
    pub fn set_tp(&mut self, tp: impl Into<tidb_ast::Name>) {
        self.tp = tp.into();
    }

    /// Go `Plan.ExplainID()`.
    ///
    /// Go reads `StmtCtx.IgnoreExplainIDSuffix` off the session; that flag is
    /// the `ignore_suffix` argument here.
    #[must_use]
    pub fn explain_id(&self, ignore_suffix: bool) -> String {
        if ignore_suffix {
            self.tp.to_string()
        } else {
            // `{tp}_{id}` without the formatting machinery: every DAG built
            // for a cop read names each of its executors this way.
            let mut digits = [0u8; 11];
            let mut at = digits.len();
            let mut id = i64::from(self.id).unsigned_abs();
            loop {
                at -= 1;
                digits[at] = b'0' + (id % 10) as u8;
                id /= 10;
                if id == 0 {
                    break;
                }
            }
            if self.id < 0 {
                at -= 1;
                digits[at] = b'-';
            }
            let mut text = String::with_capacity(self.tp.len() + 1 + digits.len() - at);
            text.push_str(&self.tp);
            text.push('_');
            text.push_str(std::str::from_utf8(&digits[at..]).expect("ASCII digits"));
            text
        }
    }

    /// Go `baseimpl.Plan.ExplainInfo()`, whose base body is the literal
    /// `"N/A"`. Both `BaseLogicalPlan` and `BasePhysicalPlan` override it
    /// with `""`; those overrides live on their own base structs.
    #[must_use]
    pub fn explain_info() -> &'static str {
        "N/A"
    }

    /// Go `Plan.ReplaceExprColumns(replace)`. The base body is empty: no
    /// operator-owned expressions exist on `baseimpl.Plan`.
    pub const fn replace_expr_columns(&mut self, _replace: &BTreeMap<String, Column>) {}

    /// Go `Plan.StatsInfo()`.
    #[must_use]
    pub fn stats_info(&self) -> Option<&StatsInfo> {
        self.stats.as_deref()
    }

    /// Go `Plan.SetStats(s)`.
    pub fn set_stats(&mut self, stats: Option<StatsInfo>) {
        self.stats = stats.map(tidb_hack::shared::Shared::new);
    }

    /// [`Self::stats_info`] as the shared handle, for a plan that takes
    /// another's stats (Go assigns the pointer).
    #[must_use]
    pub const fn stats_shared(&self) -> Option<&tidb_hack::shared::Shared<StatsInfo>> {
        self.stats.as_ref()
    }

    /// [`Self::set_stats`] with a shared handle: no copy of the statistics.
    pub fn set_stats_shared(&mut self, stats: Option<tidb_hack::shared::Shared<StatsInfo>>) {
        self.stats = stats;
    }

    /// Go `Plan.Schema()`.
    #[must_use]
    pub fn schema(&self) -> Option<&Schema> {
        self.schema.as_deref()
    }

    /// The schema as the shared handle Go's `*expression.Schema` is, for a
    /// `SetSchema(child.Schema())` that shares rather than copies.
    #[must_use]
    pub const fn schema_shared(&self) -> Option<&Arc<Schema>> {
        self.schema.as_ref()
    }

    /// The operator's own schema for an in-place change, copied first when
    /// another plan shares it (Go changes the `*expression.Schema` itself).
    pub fn schema_mut(&mut self) -> Option<&mut Schema> {
        self.ret_types = std::sync::OnceLock::new();
        self.schema.as_mut().map(Arc::make_mut)
    }

    /// The result types of the schema's columns, derived on first use;
    /// `None` without a schema or when a column has no result type.
    #[must_use]
    pub fn ret_types(&self) -> Option<&Arc<[tidb_datatype::FieldType]>> {
        self.ret_types
            .get_or_init(|| {
                let columns = &self.schema.as_deref()?.columns;
                // Asked first: a collect that can stop at a column without a
                // type does not know its length and grows step by step.
                columns.iter().all(|column| column.ret_type.is_some()).then(|| {
                    columns.iter().map(|column| column.ret_type.as_deref().cloned().expect("checked above")).collect()
                })
            })
            .as_ref()
    }

    /// Sets the operator's own schema.
    pub fn set_schema(&mut self, schema: Option<Schema>) {
        self.ret_types = std::sync::OnceLock::new();
        self.schema = schema.map(Arc::new);
    }

    /// Go `p.Schema().Append(col)`.
    pub fn append_schema_column(&mut self, column: Column) {
        self.ret_types = std::sync::OnceLock::new();
        Arc::make_mut(self.schema.get_or_insert_with(Default::default)).columns.push(column);
    }

    /// Takes the operator's schema handle out, so a caller holding the only
    /// reference can change it in place without a copy; it must put it back.
    pub fn take_schema_shared(&mut self) -> Option<Arc<Schema>> {
        self.ret_types = std::sync::OnceLock::new();
        self.schema.take()
    }

    /// Sets the operator's schema to one already shared with another plan.
    pub fn set_schema_shared(&mut self, schema: Option<Arc<Schema>>) {
        self.ret_types = std::sync::OnceLock::new();
        self.schema = schema;
    }

    /// Go `Plan.OutputNames()`.
    #[must_use]
    pub fn output_names(&self) -> &[FieldName] {
        self.output_names.as_deref().map_or(&[], Vec::as_slice)
    }

    /// The output names as the shared slice Go's `NameSlice` copies share.
    #[must_use]
    pub const fn output_names_shared(&self) -> Option<&Arc<Vec<FieldName>>> {
        self.output_names.as_ref()
    }

    /// Go `Plan.SetOutputNames(names)`.
    pub fn set_output_names(&mut self, names: Vec<FieldName>) {
        self.output_names = (!names.is_empty()).then(|| Arc::new(names));
    }

    /// Deletes the names of pruned columns, which Go does in lockstep with
    /// the schema (`p.SetOutputNames(slices.Delete(p.OutputNames(), i, i+1))`).
    /// `pruned` holds the positions in descending order.
    pub fn delete_output_names(&mut self, pruned: &[usize]) {
        let Some(names) = self.output_names.as_mut().filter(|_| !pruned.is_empty()) else {
            return;
        };
        let names = Arc::make_mut(names);
        for &position in pruned {
            if position < names.len() {
                names.remove(position);
            }
        }
        if names.is_empty() {
            self.output_names = None;
        }
    }

    /// Sets the output names to a slice already shared with another plan.
    pub fn set_output_names_shared(&mut self, names: Option<Arc<Vec<FieldName>>>) {
        self.output_names = names.filter(|names| !names.is_empty());
    }

    /// Go `Plan.QueryBlockOffset()`.
    #[must_use]
    pub const fn query_block_offset(&self) -> i32 {
        self.query_block_offset
    }

    /// Go `Plan.SetNoncacheableReason(reason)`: first writer wins.
    pub fn set_noncacheable_reason(&mut self, reason: impl Into<String>) {
        if self.noncacheable_reason.is_empty() {
            self.noncacheable_reason = reason.into();
        }
    }

    /// Go `Plan.GetNoncacheableReason()`.
    #[must_use]
    pub fn get_noncacheable_reason(&self) -> &str {
        &self.noncacheable_reason
    }

    /// Go `baseimpl.Plan.CloneForPlanCache`, whose base body returns
    /// `(nil, false)` so that an operator without a generated clone is never
    /// silently shallow-copied into the plan cache.
    #[must_use]
    pub const fn clone_for_plan_cache() -> Option<Self> {
        None
    }

    /// Go `Plan.MemoryUsage()`: `PlanSize + len(tp)`.
    #[must_use]
    pub fn memory_usage(&self) -> i64 {
        PLAN_SIZE + self.tp.len() as i64
    }

    /// Go's `Init` of a plan that embeds this finished one: a new type and a
    /// new id.
    pub fn init_as(&mut self, allocator: &PlanIdAllocator, tp: impl Into<tidb_ast::Name>) {
        self.tp = tp.into();
        self.id = allocator.alloc();
    }

    /// Go `Plan.ReAlloc4Cascades(tp)`: new type, new id, dropped stats; the
    /// context and query block stay.
    pub fn realloc_for_cascades(&mut self, allocator: &PlanIdAllocator, tp: impl Into<tidb_ast::Name>) {
        self.init_as(allocator, tp);
        self.stats = None;
    }
}

/// The `error` half of every fallible plan-interface method.
///
/// Go raises most of these through `plannererrors.ErrInternal.GenWithStack`
/// and `errors.Errorf`; those remain message-only at the interface boundary.
/// Expression errors are the deliberate exception: their typed variant is
/// retained so the executor can map client-visible MySQL codes (for example
/// `charset.ErrCollationCharsetMismatch`) after planning.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlanError {
    kind: PlanErrorKind,
    message: String,
}

/// What a planner failure carries across the plan boundary.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PlanErrorKind {
    /// The error value Go's planner returns, raised as Go raises it.
    Mysql(tidb_terror::MysqlError),
    /// An expression error whose MySQL identity must survive the planner
    /// boundary (for example Go's 1253 collation/charset mismatch). Keeping
    /// the typed error avoids turning it into generic 1105 merely because
    /// plan construction crossed crates.
    Eval(EvalError),
    /// A message-only refusal: what this tier does not plan.
    Internal,
    /// An uncorrelated subquery evaluated during planning
    /// (`EvalSubqueryFirstRow`) scanned a memory table whose rows the session
    /// has yet to retrieve. Not a Go error: the executor tier asks the session
    /// for the rows and plans again.
    MemTableRetrievalNeeded,
}

impl PlanError {
    /// An expression error that must retain its typed client-facing identity.
    #[must_use]
    #[cold]
    pub fn eval(error: EvalError) -> Self {
        Self {
            message: format!("{error:?}"),
            kind: PlanErrorKind::Eval(error),
        }
    }

    /// Go `plannererrors.ErrInternal.GenWithStack(msg)`.
    #[must_use]
    #[cold]
    pub fn internal(message: impl Into<String>) -> Self {
        Self {
            kind: PlanErrorKind::Internal,
            message: message.into(),
        }
    }

    /// A subquery evaluated during planning needs memory-table rows the
    /// session has not retrieved; see [`PlanErrorKind::MemTableRetrievalNeeded`].
    #[must_use]
    #[cold]
    pub fn mem_table_retrieval_needed() -> Self {
        Self {
            message: "a memory table was read without its rows being retrieved".to_owned(),
            kind: PlanErrorKind::MemTableRetrievalNeeded,
        }
    }

    /// Go `proto.Equal(err)`: whether this is the Go error `proto` raises.
    #[must_use]
    pub fn equal(&self, proto: &tidb_terror::TerrorError) -> bool {
        matches!(&self.kind, PlanErrorKind::Mysql(error) if error.equal(proto))
    }

    /// The stable error class used by the statement layer.
    #[must_use]
    pub const fn kind(&self) -> &PlanErrorKind {
        &self.kind
    }

    /// The diagnostic text.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl From<tidb_terror::MysqlError> for PlanError {
    #[cold]
    fn from(error: tidb_terror::MysqlError) -> Self {
        Self {
            message: error.message.clone(),
            kind: PlanErrorKind::Mysql(error),
        }
    }
}

impl From<tidb_terror::TerrorError> for PlanError {
    #[cold]
    fn from(error: tidb_terror::TerrorError) -> Self {
        tidb_terror::MysqlError::from_terror(&error).into()
    }
}

impl std::fmt::Display for PlanError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for PlanError {}

/// Go `base.JoinType` (`plan_base.go`): the join kinds a logical join and
/// its physical alternatives carry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JoinType {
    /// `InnerJoin`.
    Inner,
    /// `LeftOuterJoin`.
    LeftOuter,
    /// `RightOuterJoin`.
    RightOuter,
    /// `SemiJoin`.
    Semi,
    /// `AntiSemiJoin`.
    AntiSemi,
    /// `LeftOuterSemiJoin`.
    LeftOuterSemi,
    /// `AntiLeftOuterSemiJoin`.
    AntiLeftOuterSemi,
    /// Go master `FullOuterJoin`.
    FullOuter,
}

impl JoinType {
    /// Go `IsOuterJoin`.
    #[must_use]
    pub const fn is_outer_join(self) -> bool {
        matches!(
            self,
            Self::LeftOuter | Self::RightOuter | Self::FullOuter | Self::LeftOuterSemi | Self::AntiLeftOuterSemi
        )
    }

    /// Go `IsSemiJoin`: a semi or anti-semi join, the left outer ones included.
    #[must_use]
    pub const fn is_semi_join(self) -> bool {
        matches!(self, Self::Semi | Self::AntiSemi | Self::LeftOuterSemi | Self::AntiLeftOuterSemi)
    }

    /// Go `JoinType.String()` (`base/plan_base.go:353`).
    #[must_use]
    pub const fn string(self) -> &'static str {
        match self {
            Self::Inner => "inner join",
            Self::LeftOuter => "left outer join",
            Self::RightOuter => "right outer join",
            Self::Semi => "semi join",
            Self::AntiSemi => "anti semi join",
            Self::LeftOuterSemi => "left outer semi join",
            Self::AntiLeftOuterSemi => "anti left outer semi join",
            Self::FullOuter => "full outer join",
        }
    }
}

/// Go `base.PossiblePropertiesInfo` (`plan_base.go:383`).
///
/// `Orders` holds `*expression.Column`; the identity Go compares with is
/// `Column.Equals`, so the columns are carried whole rather than reduced to
/// their `UniqueID` — unlike [`tidb_planner_property::SortItem`], which
/// only ever needs the id.
#[derive(Clone, Debug, Default)]
pub struct PossiblePropertiesInfo {
    /// Go `Orders`: every order the subtree can produce.
    pub orders: Vec<Vec<Column>>,
    /// Go `HasTiFlash`: a runtime pruning signal, deliberately excluded from
    /// Go's `Hash64`/`Equals`.
    pub has_tiflash: bool,
}

/// Hash the identity portion of Go `PossiblePropertiesInfo`.
///
/// `HasTiFlash` is deliberately runtime-only and is excluded from Go's
/// generated `Hash64`/`Equals`; only the nested order lists participate. Rust
/// cannot represent Go's nil-vs-empty slice distinction, so the owned vector
/// is encoded as a present list and each column uses the same identity triple
/// used by the planner schema hash.
pub fn hash_possible_properties(
    hasher: &mut impl tidb_planner_cascades_base::Hasher,
    properties: &PossiblePropertiesInfo,
) {
    use tidb_planner_cascades_base::NOT_NIL_FLAG;

    hasher.hash_byte(NOT_NIL_FLAG);
    hasher.hash_int(properties.orders.len() as i64);
    for order in &properties.orders {
        hasher.hash_int(order.len() as i64);
        for column in order {
            hasher.hash_int64(column.id);
            hasher.hash_int64(column.unique_id);
            hasher.hash_int64(column.index);
        }
    }
}

/// Go `PossiblePropertiesInfo.Equals` over the representable Rust shape.
/// `HasTiFlash` is intentionally ignored because it is not plan identity.
#[must_use]
pub fn possible_properties_equal(
    left: &PossiblePropertiesInfo,
    right: &PossiblePropertiesInfo,
) -> bool {
    left.orders.len() == right.orders.len()
        && left.orders.iter().zip(&right.orders).all(|(left, right)| {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(left, right)| left.equals(right))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The result types kept beside a plan's schema follow every change of
    /// the schema.
    #[test]
    fn ret_types_follow_the_schema() {
        use tidb_datatype::{FieldType, FieldTypeCode};
        let column = |id, code| tidb_expr::column::Column::new(id, FieldType::new(code));
        let mut plan = BasePlan::new(&PlanIdAllocator::new(), "Projection", 0);
        assert!(plan.ret_types().is_none(), "no schema, no types");
        plan.set_schema(Some(Schema::new(vec![column(1, FieldTypeCode::LongLong)])));
        assert_eq!(plan.ret_types().unwrap().len(), 1);
        plan.schema_mut().unwrap().columns.push(column(2, FieldTypeCode::VarString));
        let types = plan.ret_types().unwrap();
        assert_eq!(types.len(), 2);
        assert_eq!(types[1].code(), FieldTypeCode::VarString);
        let shared = plan.take_schema_shared();
        assert!(plan.ret_types().is_none());
        plan.set_schema_shared(shared);
        assert_eq!(plan.ret_types().unwrap().len(), 2);
    }

    /// The hand-built `{tp}_{id}` is exactly Go's `fmt.Sprintf("%s_%d")`.
    #[test]
    fn explain_id_spells_type_and_id() {
        let mut plan = BasePlan::new(&PlanIdAllocator::new(), "TableRangeScan", 0);
        for id in [0, 1, 9, 10, 42, 999_999, i32::MAX, -1, -10, i32::MIN] {
            plan.set_id(id);
            assert_eq!(plan.explain_id(false), format!("TableRangeScan_{id}"));
        }
        assert_eq!(plan.explain_id(true), "TableRangeScan");
    }

    #[test]
    fn plan_id_allocator_matches_go_add_one() {
        let alloc = PlanIdAllocator::new();
        assert_eq!(alloc.current(), 0);
        assert_eq!(alloc.alloc(), 1);
        assert_eq!(alloc.alloc(), 2);
        assert_eq!(alloc.current(), 2);
    }

    #[test]
    fn explain_id_honours_the_ignore_suffix_flag() {
        let alloc = PlanIdAllocator::new();
        let base = BasePlan::new(&alloc, "Selection", 1);
        assert_eq!(base.explain_id(false), "Selection_1");
        assert_eq!(base.explain_id(true), "Selection");
        assert_eq!(base.query_block_offset(), 1);
    }

    #[test]
    fn noncacheable_reason_keeps_the_first_writer() {
        let mut base = BasePlan::with_id(7, "Projection", 0);
        assert_eq!(base.get_noncacheable_reason(), "");
        base.set_noncacheable_reason("uses now()");
        base.set_noncacheable_reason("second reason");
        assert_eq!(base.get_noncacheable_reason(), "uses now()");
    }

    #[test]
    fn realloc_for_cascades_renews_id_and_drops_stats() {
        let alloc = PlanIdAllocator::new();
        let mut base = BasePlan::new(&alloc, "Selection", 3);
        base.set_stats(Some(StatsInfo::new(10.0, [(1, 5.0)])));
        assert_eq!(base.id(), 1);

        base.realloc_for_cascades(&alloc, "Projection");
        assert_eq!(base.tp(), "Projection");
        assert_eq!(base.id(), 2);
        assert!(base.stats_info().is_none());
        // The query block is explicitly preserved by the source.
        assert_eq!(base.query_block_offset(), 3);
    }

    #[test]
    fn memory_usage_is_base_size_plus_type_name() {
        let base = BasePlan::with_id(1, "TableReader", 0);
        assert_eq!(base.memory_usage(), PLAN_SIZE + 11);
    }

    #[test]
    fn base_clone_for_plan_cache_refuses() {
        assert!(BasePlan::clone_for_plan_cache().is_none());
    }

    /// A plan copy shares its schema and names the way Go copies the
    /// `*Schema` pointer and the `NameSlice` header, and a setter replaces
    /// only this plan's handle.
    #[test]
    fn a_plan_copy_shares_its_schema_and_names() {
        let allocator = PlanIdAllocator::default();
        let mut plan = BasePlan::new(&allocator, "Projection", 0);
        assert!(plan.output_names().is_empty());
        assert!(plan.output_names_shared().is_none());
        plan.set_schema(Some(Schema::new(vec![Column::default()])));
        plan.set_output_names(vec![FieldName::default()]);

        let copy = plan.clone();
        let same_schema = match (plan.schema_shared(), copy.schema_shared()) {
            (Some(left), Some(right)) => Arc::ptr_eq(left, right),
            _ => false,
        };
        assert!(same_schema, "the copy shares the schema allocation");
        let same_names = match (plan.output_names_shared(), copy.output_names_shared()) {
            (Some(left), Some(right)) => Arc::ptr_eq(left, right),
            _ => false,
        };
        assert!(same_names, "the copy shares the names allocation");

        plan.set_output_names(Vec::new());
        assert!(plan.output_names().is_empty());
        assert_eq!(copy.output_names().len(), 1, "the copy keeps its names");
        let mut derived = BasePlan::new(&allocator, "Selection", 0);
        derived.set_schema_shared(copy.schema_shared().cloned());
        derived.set_output_names_shared(copy.output_names_shared().cloned());
        assert_eq!(derived.schema().map(|schema| schema.columns.len()), Some(1));
        assert_eq!(derived.output_names().len(), 1);
    }
}

/// An unknown column is Go's typed `plannererrors.ErrUnknownColumn`, not a
/// generic evaluation failure, so it keeps the clause the resolver named.
/// Without this arm the clause survives only inside the debug-formatted
/// message and the executor lifts the error as `Exec(Eval(..))`, losing the
/// typed variant the plan-time resolution path produces.
impl From<EvalError> for PlanError {
    #[cold]
    fn from(error: EvalError) -> Self {
        match error {
            EvalError::UnknownColumnInClause(column, clause) => Self::from(
                tidb_plannererrors::ERR_UNKNOWN_COLUMN.gen_with_stack_by_args(&[
                    column.into(),
                    clause.into(),
                ]),
            ),
            // A resolver's `ErrAmbiguous`: a planner error, not an evaluation's.
            EvalError::Conversion(error) if error.equal(Some(&*tidb_plannererrors::ERR_AMBIGUOUS)) => Self::from(error),
            other => Self::eval(other),
        }
    }
}

/// A function the planner builds fails with the error the builder raised, as
/// Go's `NewFunction` callers return it.
impl From<tidb_expr::expr_util::FunctionBuildError> for PlanError {
    #[cold]
    fn from(error: tidb_expr::expr_util::FunctionBuildError) -> Self {
        match error.error {
            Some(error) => error.into(),
            None => Self::internal(error.to_string()),
        }
    }
}

/// Go `base.MemTablePredicateExtractor`: the extractor a memory table owns,
/// which `LogicalMemTable.PredicatePushDown` hands its predicates to, with
/// Go's optional `MemTableRowLimitHintSetter` / `MemTableDescHintSetter`
/// (`LogicalMemTable.PushDownTopN`); the planner reads it back by its concrete
/// type when it builds the physical scan.
pub trait MemTablePredicateExtractor: std::fmt::Debug + Send + Sync {
    /// Go `Extract(ctx, schema, names, predicates)`: the predicates this
    /// extractor does not claim.
    fn extract(
        &mut self,
        ctx: &dyn tidb_exprctx::Columns,
        schema: &tidb_expr::schema::Schema,
        names: &[tidb_datatype::FieldName],
        predicates: Vec<tidb_expr::expression::Expression>,
    ) -> Vec<tidb_expr::expression::Expression>;

    /// Go `MemTableRowLimitHintSetter.SetRowLimitHint`, for an extractor that
    /// implements it.
    fn set_row_limit_hint(&mut self, limit: u64);

    /// Go `MemTableDescHintSetter.SetDesc`, for an extractor that implements it.
    fn set_desc(&mut self, desc: bool);

    /// A boxed copy, for the plan's clone.
    fn clone_box(&self) -> Box<dyn MemTablePredicateExtractor>;

    /// The concrete extractor, for the planner's type assertion.
    fn as_any(&self) -> &dyn std::any::Any;
}

impl Clone for Box<dyn MemTablePredicateExtractor> {
    fn clone(&self) -> Self {
        self.clone_box()
    }
}

/// Go `base.ShowPredicateExtractor`: the extractor `buildShow`
/// (`ShowBaseExtractor`) or `LogicalShow.PredicatePushDown`
/// (`ShowStatsMetaPredicateExtractor`) installs on a SHOW, which the executor
/// reads back by its concrete type (Go's type switch).
pub trait ShowPredicateExtractor: std::fmt::Debug + Send + Sync {
    /// A boxed copy, for the plan's clone.
    fn clone_box(&self) -> Box<dyn ShowPredicateExtractor>;

    /// The concrete extractor, for the reader's type switch.
    fn as_any(&self) -> &dyn std::any::Any;
}

impl Clone for Box<dyn ShowPredicateExtractor> {
    fn clone(&self) -> Self {
        self.clone_box()
    }
}

/// Go `base.PhysicalPlan` as a logical operator holds one: a CTE class keeps
/// its seed and recursive parts' physical plans, whose statistics
/// `LogicalCTE.DeriveStats` reads; the planner that built them reads them back
/// as its own plan type (Go's type assertion).
pub trait PhysicalPlanHandle: std::fmt::Debug + Send + Sync {
    /// Go `PhysicalPlan.MemoryUsage` for CTEClass's retained producer plans.
    fn memory_usage(&self) -> i64;

    /// Go `StatsInfo()`.
    fn stats_info(&self) -> Option<&StatsInfo>;

    /// The concrete plan, for the planner's own type assertion.
    fn as_any(&self) -> &dyn std::any::Any;
}

/// Go `PlanContext.SetSkipPlanCache`: the session side effect the expression
/// and rule simplifiers and the estimator perform.
pub trait PlanCacheMarker {
    /// Records the first reason the current statement cannot use plan cache.
    fn set_skip_plan_cache(&self, reason: &str);
}

impl PlanCacheMarker for tidb_sessionctx::StmtContext {
    fn set_skip_plan_cache(&self, reason: &str) {
        tidb_sessionctx::StmtContext::set_skip_plan_cache(self, reason);
    }
}
