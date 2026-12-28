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

//! What a running statement publishes about its plan for the process list
//! and the statement summary (Go `StatementContext`'s plan fields and
//! `ProcessInfo.Plan`).

use std::collections::BTreeMap;
use std::sync::Arc;

/// The physical plan a connection last executed, shared with
/// `EXPLAIN FOR CONNECTION` (Go's `ProcessInfo.Plan`, an `any` there too):
/// the planner's plan, which the statement context does not need to know.
#[derive(Clone)]
pub struct StoredPlan(Arc<dyn std::any::Any + Send + Sync>);

impl StoredPlan {
    /// Stores `plan`.
    pub fn new<T: std::any::Any + Send + Sync>(plan: Arc<T>) -> Self {
        Self(plan)
    }

    /// Stores the value behind `value`: a handle to a trait object is kept
    /// as it is, and read back by its concrete type.
    pub fn of_any(value: Arc<dyn std::any::Any + Send + Sync>) -> Self {
        Self(value)
    }

    /// The stored plan as `T`, when it is one.
    #[must_use]
    pub fn get<T: std::any::Any + Send + Sync>(&self) -> Option<Arc<T>> {
        Arc::clone(&self.0).downcast::<T>().ok()
    }

    /// [`Self::get`], lent.
    #[must_use]
    pub fn downcast_ref<T: std::any::Any + Send + Sync>(&self) -> Option<&T> {
        self.0.downcast_ref::<T>()
    }
}

impl std::fmt::Debug for StoredPlan {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("StoredPlan")
    }
}

impl PartialEq for StoredPlan {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

/// Plan-derived fields Go publishes on `sessmgr.ProcessInfo` when the
/// ordinary executor is built.
/// Go `ExecStmt`'s `LazyInfo.GetEncodedPlan` / `GetBinaryPlan` for a plan
/// published without its encodings: renders `(encoded, binary)` only when a
/// consumer (the statement summary's sample, the slow log) needs them.
#[derive(Clone)]
pub struct PlanSource(pub Arc<dyn PlanRenderer>);

/// One statement's plan renderings: the encodings (Go `LazyInfo`), the brief
/// binary plan and the plan hints. The process info's lazy sources share one
/// renderer per statement, which renders only what a reader asks for.
pub trait PlanRenderer: Send + Sync {
    /// The `(encoded, binary)` plans, `None` when the plan cannot be rendered.
    fn encodings(&self) -> Option<(String, String)>;
    /// The brief binary plan, rendered once: without runtime statistics
    /// (what Go encodes before any executor ran) or with them (Go's
    /// re-encoding when the statement ends), as the caller asks a renderer
    /// that can render both.
    fn brief(&self, with_runtime_stats: bool) -> Arc<str>;
    /// The brief binary plan if it was rendered already.
    fn brief_rendered(&self, with_runtime_stats: bool) -> Option<Arc<str>>;
    /// Go `GenHintsFromFlatPlan` over the plan.
    fn hints(&self) -> Vec<tidb_ast::Hint>;
}

impl PlanSource {
    /// Go `GenHintsFromFlatPlan` over the plan, for the statement summary's
    /// `PLAN_HINT` (Go `getEncodedPlan` through `LazyInfo`): rendered when
    /// the summary samples the plan, not as every statement starts.
    #[must_use]
    pub fn hints(&self) -> Vec<tidb_ast::Hint> {
        self.0.hints()
    }

    /// The `(encoded, binary)` plans, empty when the plan cannot be rendered.
    #[must_use]
    pub fn render(&self) -> (String, String) {
        self.0.encodings().unwrap_or_default()
    }
}

impl std::fmt::Debug for PlanSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("PlanSource")
    }
}

impl PartialEq for PlanSource {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

/// Go `SetProcessInfo(..., mysql.ComSleep, ...)`'s `GetBriefBinaryPlan(p)`
/// once the statement ended: re-encodes the published plan's brief binary
/// plan with the runtime stats and memory its execution left.
#[derive(Clone)]
pub struct BriefPlanSource {
    renderer: Arc<dyn PlanRenderer>,
    with_runtime_stats: bool,
}

impl BriefPlanSource {
    /// `renderer`'s brief binary plan, with or without runtime statistics.
    #[must_use]
    pub fn new(renderer: Arc<dyn PlanRenderer>, with_runtime_stats: bool) -> Self {
        Self { renderer, with_runtime_stats }
    }

    /// A brief plan rendered by `render`, once (tests).
    pub fn from_fn(render: impl Fn() -> String + Send + Sync + 'static) -> Self {
        struct Fn<F>(F, std::sync::OnceLock<Arc<str>>);
        impl<F: std::ops::Fn() -> String + Send + Sync> PlanRenderer for Fn<F> {
            fn encodings(&self) -> Option<(String, String)> {
                None
            }
            fn brief(&self, _: bool) -> Arc<str> {
                Arc::clone(self.1.get_or_init(|| (self.0)().into()))
            }
            fn brief_rendered(&self, _: bool) -> Option<Arc<str>> {
                self.1.get().cloned()
            }
            fn hints(&self) -> Vec<tidb_ast::Hint> {
                Vec::new()
            }
        }
        Self::new(Arc::new(Fn(render, std::sync::OnceLock::new())), false)
    }

    fn render(&self) -> Arc<str> {
        self.renderer.brief(self.with_runtime_stats)
    }

    fn rendered(&self) -> Option<Arc<str>> {
        self.renderer.brief_rendered(self.with_runtime_stats)
    }
}

impl std::fmt::Debug for BriefPlanSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("BriefPlanSource")
    }
}

impl PartialEq for BriefPlanSource {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.renderer, &other.renderer) && self.with_runtime_stats == other.with_runtime_stats
    }
}

/// Go `ProcessInfo.BriefBinaryPlan`: the encoded text, or -- for the
/// re-encoding Go's `SetProcessInfo(..., ComSleep, ...)` makes when a
/// statement ends -- the render itself, run (once) by the first reader. A
/// finished statement's plan and runtime stats no longer change, so the text
/// a reader gets is the one Go stored.
#[derive(Clone, Default)]
pub struct BriefPlan(BriefPlanState);

#[derive(Clone, Default)]
enum BriefPlanState {
    #[default]
    Empty,
    Text(Arc<str>),
    Pending(BriefPlanSource),
}

impl BriefPlan {
    /// The encoded text.
    #[must_use]
    pub fn text(text: String) -> Self {
        if text.is_empty() {
            return Self::default();
        }
        Self(BriefPlanState::Text(text.into()))
    }

    /// The text `source` encodes, rendered when first read. `source` must
    /// encode a non-empty text: [`Self::is_empty`] never renders it.
    #[must_use]
    pub fn pending(source: BriefPlanSource) -> Self {
        Self(BriefPlanState::Pending(source))
    }

    /// The re-encoding `source` makes when first read, replacing `self`
    /// (the text published when the statement started). Both encode the
    /// same plan -- the runtime stats only add to it -- so an empty start
    /// text stays empty, and a pending one is non-empty without rendering:
    /// [`Self::is_empty`] never encodes (callers ask it under the process
    /// plan lock).
    #[must_use]
    pub fn re_encoded(&self, source: BriefPlanSource) -> Self {
        if self.is_empty() {
            return Self::default();
        }
        Self(BriefPlanState::Pending(source))
    }

    /// The encoded text, rendering a pending one now (call it outside any
    /// lock its owner shares with the statement).
    #[must_use]
    pub fn get(&self) -> Arc<str> {
        match &self.0 {
            BriefPlanState::Empty => Arc::from(""),
            BriefPlanState::Text(text) => Arc::clone(text),
            BriefPlanState::Pending(pending) => pending.render(),
        }
    }

    /// Whether the encoded text is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        match &self.0 {
            BriefPlanState::Empty => true,
            BriefPlanState::Text(text) => text.is_empty(),
            BriefPlanState::Pending(pending) => pending.rendered().is_some_and(|text| text.is_empty()),
        }
    }
}

impl std::fmt::Debug for BriefPlan {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            BriefPlanState::Pending(pending) if pending.rendered().is_none() => formatter.write_str("BriefPlan(pending)"),
            _ => formatter.debug_tuple("BriefPlan").field(&self.get()).finish(),
        }
    }
}

impl PartialEq for BriefPlan {
    fn eq(&self, other: &Self) -> bool {
        self.get() == other.get()
    }
}

impl PartialEq<&str> for BriefPlan {
    fn eq(&self, other: &&str) -> bool {
        &*self.get() == *other
    }
}

/// Go `StatementContext.GetUsedStatsInfo(false)` as the slow log reads it
/// after the statement ran: the statement's own map, shared rather than
/// copied when the process info is published (only a slow statement's log
/// reads it).
#[derive(Clone, Default)]
pub struct UsedStatsSource(
    Option<std::sync::Arc<tidb_goruntime::sync::Mutex<BTreeMap<i64, crate::used_stats::SharedUsedStatsInfo>>>>,
);

impl UsedStatsSource {
    /// The statement's used-statistics map.
    #[must_use]
    pub fn new(
        map: std::sync::Arc<tidb_goruntime::sync::Mutex<BTreeMap<i64, crate::used_stats::SharedUsedStatsInfo>>>,
    ) -> Self {
        Self(Some(map))
    }

    /// The entries as they stand, keyed by physical table id.
    #[must_use]
    pub fn snapshot(&self) -> BTreeMap<i64, crate::used_stats::UsedStatsInfoForTable> {
        let Some(map) = &self.0 else {
            return BTreeMap::new();
        };
        map.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|(id, entry)| (*id, entry.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone()))
            .collect()
    }
}

impl std::fmt::Debug for UsedStatsSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.snapshot().fmt(formatter)
    }
}

impl PartialEq for UsedStatsSource {
    fn eq(&self, other: &Self) -> bool {
        self.snapshot() == other.snapshot()
    }
}

/// What every execution of a cached plan publishes the same: Go
/// `GetPlanDigest`'s normalized text and digest, and `StmtCtx.TableIDs` and
/// `IndexNames`, which depend only on the physical plan and the schema the
/// plan was built against (a schema change replans). The plan's first
/// execution builds them, beside the cached plan; later executions share
/// them instead of rebuilding and copying them per statement.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CachedPlanFacts {
    /// Go `GetPlanDigest`'s normalized plan.
    pub normalized_plan: Arc<str>,
    /// The plan digest.
    pub plan_digest: Arc<str>,
    /// Go `StmtCtx.TableIDs`.
    pub table_ids: Arc<[i64]>,
    /// Go `StmtCtx.IndexNames`.
    pub index_names: Arc<[String]>,
    /// Go `StmtCtx.IsTiKV`: the plan's executors read TiKV.
    pub is_tikv: bool,
    /// Go `StmtCtx.IsTiFlash`.
    pub is_tiflash: bool,
}

impl CachedPlanFacts {
    /// `ids` shared, in one allocation; an empty list is the one shared
    /// empty slice, so a plan that reads no table by ID allocates nothing.
    #[must_use]
    pub fn table_ids_of(ids: &[i64]) -> Arc<[i64]> {
        static EMPTY: std::sync::LazyLock<Arc<[i64]>> = std::sync::LazyLock::new(|| Arc::from([]));
        if ids.is_empty() { Arc::clone(&EMPTY) } else { Arc::from(ids) }
    }

    /// `names` moved into a shared slice allocated once at its length (no
    /// list built first and copied); an empty list is the one shared empty
    /// slice.
    #[must_use]
    pub fn index_names_of<I>(names: I) -> Arc<[String]>
    where
        I: IntoIterator<Item = String>,
        I::IntoIter: ExactSizeIterator,
    {
        static EMPTY: std::sync::LazyLock<Arc<[String]>> = std::sync::LazyLock::new(|| Arc::from([]));
        let names = names.into_iter();
        if names.len() == 0 {
            return Arc::clone(&EMPTY);
        }
        tidb_hack::shared::shared_slice(names)
    }
}

/// The plan facts a statement publishes for its process-list row and its
/// statement-summary entry.
#[derive(Clone, Debug, PartialEq)]
pub struct ProcessPlanInfo {
    /// Go `ProcessInfo.BriefBinaryPlan`.
    pub brief_binary_plan: BriefPlan,
    /// Re-encodes [`Self::brief_binary_plan`] when the statement ends.
    pub brief_plan_source: Option<BriefPlanSource>,
    /// [`Self::brief_binary_plan`] of the previous statement.
    pub previous_brief_binary_plan: BriefPlan,
    /// Go `ProcessInfo.RedactPlanValues`: the plan reads a masked column, so
    /// it holds original values; `EXPLAIN FOR CONNECTION` shows
    /// [`Self::plan_explain_rows`] instead of rendering it.
    pub redact_plan_values: bool,
    /// Go `ProcessInfo.PlanExplainRows`: the row-format rows the owning
    /// session rendered without those values.
    pub plan_explain_rows: Option<std::sync::Arc<Vec<Vec<String>>>>,
    /// [`Self::redact_plan_values`] of the previous statement.
    pub previous_redact_plan_values: bool,
    /// [`Self::plan_explain_rows`] of the previous statement.
    pub previous_plan_explain_rows: Option<std::sync::Arc<Vec<Vec<String>>>>,
    /// Go's `ProcessInfo.Plan` is an `Execute` plan: the statement is a text
    /// `EXECUTE`.
    pub in_execute: bool,
    /// [`Self::in_execute`] of the previous statement.
    pub previous_in_execute: bool,
    /// [`Self::plan`] is the last valid plan a statement without one kept
    /// (Go `SetProcessInfo` while `currentPlan` is nil).
    pub plan_retained: bool,

    /// Go `StatementContext.GetPlanDigest`, `StmtCtx.TableIDs` and
    /// `IndexNames`: the cached plan's own facts, one handle for them all.
    /// `None` without a physical plan; read through [`Self::facts`].
    pub plan_facts: Option<Arc<CachedPlanFacts>>,
    /// Go executor `IsFastPlan` (one optional projection over PointGet/TableDual).
    pub is_fast_plan: bool,
    /// Go `StmtCtx.IsDDLJobInQueue`: the statement's DDL job is queued and
    /// the session waits for it.
    pub is_ddl_job_in_queue: bool,
    /// Go `StmtCtx.GetPlan()` is a `*core.DDL` over an
    /// `*ast.FlashBackToTimestampStmt`: the statement is FLASHBACK CLUSTER.
    pub is_flashback_cluster: bool,
    /// Go `physicalop.GetStatsInfo(ProcessInfo.Plan)`: empty for a row
    /// without a plan (a binary EXECUTE's is nil).
    pub stats_info: std::collections::HashMap<String, u64>,
    /// [`Self::stats_info`] of the last valid plan, which a row without a
    /// plan of its own keeps ([`Self::previous_plan`]).
    pub previous_stats_info: std::collections::HashMap<String, u64>,
    /// Go `ProcessInfo.MaxExecutionTime` as `ExecStmt.Exec` publishes it:
    /// the statement's `max_execution_time` in milliseconds, zero outside a
    /// SELECT.
    pub max_execution_time: u64,
    /// Go `ProcessInfo.Time` as `ExecStmt.Exec` republishes it: when
    /// execution began, after planning, which `max_execution_time` counts
    /// from.
    pub execution_started: Option<(std::time::Instant, chrono::DateTime<chrono::Utc>)>,
    /// Go `ProcessInfo.Plan`: the plan, for `EXPLAIN FOR CONNECTION`.
    pub plan: Option<StoredPlan>,
    /// Go `StatementContext.GetPlan()` unwrapped to its physical plan
    /// (`getActualPhysicalPlan`): the plan this statement runs, whichever
    /// protocol it arrived by.
    pub stmt_plan: Option<StoredPlan>,
    /// The plan the connection's previous statement published; Go keeps it
    /// on the process info until the next statement replaces it.
    pub previous_plan: Option<StoredPlan>,
    /// Go `ProcessInfo.RuntimeStatsColl`: the statement's runtime stats
    /// collector, which `EXPLAIN FOR CONNECTION` renders [`Self::plan`] with.
    pub runtime_stats_coll: Option<StoredPlan>,
    /// [`Self::runtime_stats_coll`] of the previous statement, kept with
    /// [`Self::previous_plan`].
    pub previous_runtime_stats_coll: Option<StoredPlan>,
    /// Go `StmtCtx.RuntimeStatsColl` of the statement running
    /// [`Self::stmt_plan`], whichever protocol it arrived by: the evidence
    /// statement RU reads when the statement finishes.
    pub stmt_runtime_stats_coll: Option<StoredPlan>,
    /// The statement's memory, whose trackers Go's plan reads through its
    /// `SCtx()` (`getRuntimeInfo`'s `StmtCtx.MemTracker` / `DiskTracker`).
    pub statement_memory: Option<StoredPlan>,
    /// Go's process plan is one `EXPLAIN FOR CONNECTION` renders as no rows:
    /// an `Explain` plan, or the plan of a statement this port runs without a
    /// physical one (SET, USE, DDL, transaction control).
    pub explain_marker: bool,
    /// The statement's own plan is Go's `Explain`, whose target the
    /// published one is.
    pub in_explain: bool,
    /// [`Self::explain_marker`] of the previous statement.
    pub previous_explain: bool,
    /// Go `StatementContext.GetUsedStatsInfo(false)`: the statistics planning used,
    /// keyed by physical table id, for the slow log's `Stats`.
    pub used_stats: UsedStatsSource,
    /// Go `StmtCtx.IsSyncStatsFailed`.
    pub is_sync_stats_failed: bool,
    /// Go `getEncodedPlan` and `getBinaryPlan`: the statement's encoded and
    /// binary plans, rendered when the slow log or the statement summary asks,
    /// after the statement ran, so they carry its runtime statistics.
    pub plan_source: Option<PlanSource>,
    /// Go `ProcessInfo.RunawayChecker`'s `CheckRuleKillAction`, set once the
    /// statement's checker is derived.
    pub runaway_rule_kill_action: Option<RunawayRuleKillAction>,
}

/// What a statement start evicts from the process row (the plans and
/// renders of two statements back) and what a finished statement leaves
/// (its own plan and runtime statistics): held until the connection has
/// flushed the response, as Go's collector frees them off the request path.
#[derive(Default)]
pub struct EvictedPlans {
    plans: Vec<StoredPlan>,
    briefs: Vec<BriefPlan>,
    explain_rows: Vec<Arc<Vec<Vec<String>>>>,
}

impl EvictedPlans {
    /// Holds `plan` until [`Self::clear`].
    pub fn push(&mut self, plan: Option<StoredPlan>) {
        self.plans.extend(plan);
    }

    /// The plans held.
    #[must_use]
    pub fn plans(&self) -> &[StoredPlan] {
        &self.plans
    }

    /// Frees everything held.
    pub fn clear(&mut self) {
        self.plans.clear();
        self.briefs.clear();
        self.explain_rows.clear();
    }

    fn push_brief(&mut self, brief: BriefPlan) {
        if !matches!(brief.0, BriefPlanState::Empty) {
            self.briefs.push(brief);
        }
    }
}

impl ProcessPlanInfo {
    /// [`Self::plan_facts`], empty for a statement without a physical plan.
    #[must_use]
    pub fn facts(&self) -> &CachedPlanFacts {
        static NONE: std::sync::LazyLock<CachedPlanFacts> = std::sync::LazyLock::new(CachedPlanFacts::default);
        self.plan_facts.as_deref().unwrap_or(&NONE)
    }

    /// Go `StmtCtx.IsDDLJobInQueue.Store(in_queue)` on a session's shared row.
    pub fn set_ddl_job_in_queue(row: &tidb_goruntime::sync::Mutex<Self>, in_queue: bool) {
        row.lock().unwrap_or_else(std::sync::PoisonError::into_inner).is_ddl_job_in_queue = in_queue;
    }

    /// Go `SetProcessInfo` as a statement starts, in place: a statement
    /// that published a plan (or an EXPLAIN marker) becomes the previous
    /// one, a planless one keeps the last valid plan, and everything of the
    /// current statement goes back to its default. What leaves the row goes
    /// to `evicted`.
    pub fn begin_statement(&mut self, evicted: &mut EvictedPlans) {
        // Destructured so a new field cannot be left out of the reset.
        let Self {
            brief_binary_plan,
            brief_plan_source,
            previous_brief_binary_plan,
            redact_plan_values,
            plan_explain_rows,
            previous_redact_plan_values,
            previous_plan_explain_rows,
            in_execute,
            previous_in_execute,
            plan_retained,
            plan_facts,
            is_fast_plan,
            is_ddl_job_in_queue,
            is_flashback_cluster,
            stats_info,
            previous_stats_info,
            max_execution_time,
            execution_started,
            plan,
            stmt_plan,
            previous_plan,
            runtime_stats_coll,
            previous_runtime_stats_coll,
            stmt_runtime_stats_coll,
            statement_memory,
            explain_marker,
            in_explain,
            previous_explain,
            used_stats,
            is_sync_stats_failed,
            plan_source,
            runaway_rule_kill_action,
        } = self;
        if plan.is_some() || *explain_marker {
            evicted.push(std::mem::replace(previous_plan, plan.take()));
            evicted.push(std::mem::replace(previous_runtime_stats_coll, runtime_stats_coll.take()));
            *previous_explain = *explain_marker;
            evicted.push_brief(std::mem::replace(previous_brief_binary_plan, std::mem::take(brief_binary_plan)));
            *previous_in_execute = *in_execute;
            *previous_redact_plan_values = *redact_plan_values;
            evicted.explain_rows.extend(std::mem::replace(previous_plan_explain_rows, plan_explain_rows.take()));
            std::mem::swap(previous_stats_info, stats_info);
        }
        evicted.push(plan.take());
        evicted.push(runtime_stats_coll.take());
        evicted.push(stmt_plan.take());
        evicted.push(stmt_runtime_stats_coll.take());
        evicted.push(statement_memory.take());
        evicted.push_brief(std::mem::take(brief_binary_plan));
        evicted.explain_rows.extend(plan_explain_rows.take());
        stats_info.clear();
        *brief_plan_source = None;
        *redact_plan_values = false;
        *in_execute = false;
        *plan_retained = false;
        *plan_facts = None;
        *is_fast_plan = false;
        *is_ddl_job_in_queue = false;
        *is_flashback_cluster = false;
        *max_execution_time = 0;
        *execution_started = None;
        *explain_marker = false;
        *in_explain = false;
        *used_stats = Default::default();
        *is_sync_stats_failed = false;
        *plan_source = None;
        *runaway_rule_kill_action = None;
    }
}

impl Default for ProcessPlanInfo {
    fn default() -> Self {
        Self {
            brief_binary_plan: Default::default(),
            brief_plan_source: Default::default(),
            previous_brief_binary_plan: Default::default(),
            redact_plan_values: Default::default(),
            plan_explain_rows: Default::default(),
            previous_redact_plan_values: Default::default(),
            previous_plan_explain_rows: Default::default(),
            in_execute: Default::default(),
            previous_in_execute: Default::default(),
            plan_retained: Default::default(),
            plan_facts: Default::default(),
            is_fast_plan: Default::default(),
            is_ddl_job_in_queue: Default::default(),
            is_flashback_cluster: Default::default(),
            stats_info: Default::default(),
            previous_stats_info: Default::default(),
            max_execution_time: Default::default(),
            execution_started: Default::default(),
            plan: Default::default(),
            stmt_plan: Default::default(),
            previous_plan: Default::default(),
            runtime_stats_coll: Default::default(),
            previous_runtime_stats_coll: Default::default(),
            stmt_runtime_stats_coll: Default::default(),
            statement_memory: Default::default(),
            explain_marker: Default::default(),
            in_explain: Default::default(),
            previous_explain: Default::default(),
            used_stats: Default::default(),
            is_sync_stats_failed: Default::default(),
            plan_source: Default::default(),
            runaway_rule_kill_action: Default::default(),
        }
    }
}

/// Go `RunawayChecker.CheckRuleKillAction` as the process list calls it: the
/// exceed cause when the group settings kill the query.
#[derive(Clone)]
pub struct RunawayRuleKillAction(pub Arc<dyn Fn() -> Option<String> + Send + Sync>);

impl std::fmt::Debug for RunawayRuleKillAction {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("RunawayRuleKillAction")
    }
}

impl PartialEq for RunawayRuleKillAction {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

#[cfg(test)]
mod begin_statement_tests {
    use super::*;

    fn stored(value: u64) -> (StoredPlan, std::sync::Weak<u64>) {
        let plan = Arc::new(value);
        let watch = Arc::downgrade(&plan);
        (StoredPlan::new(plan), watch)
    }

    /// Go `SetProcessInfo`: a statement that published a plan becomes the
    /// previous one (its plan, render, stats and flags), the one before it
    /// leaves the row, and every current field returns to its default; the
    /// evicted values live until the response is flushed.
    #[test]
    fn a_statement_start_rotates_a_published_plan_in_place() {
        let mut info = ProcessPlanInfo::default();
        let (current, current_watch) = stored(1);
        let (older, older_watch) = stored(2);
        let (own, own_watch) = stored(3);
        info.plan = Some(current);
        info.previous_plan = Some(older);
        info.stmt_plan = Some(own);
        info.brief_binary_plan = BriefPlan::text("brief".to_owned());
        info.in_execute = true;
        info.redact_plan_values = true;
        info.plan_explain_rows = Some(Arc::new(vec![vec!["row".to_owned()]]));
        info.stats_info.insert("t".to_owned(), 7);
        info.previous_stats_info.insert("old".to_owned(), 1);
        info.plan_facts = Some(Arc::new(CachedPlanFacts {
            normalized_plan: "plan".into(),
            plan_digest: "digest".into(),
            table_ids: Arc::from(vec![5]),
            ..Default::default()
        }));
        info.execution_started = Some((std::time::Instant::now(), chrono::Utc::now()));
        info.max_execution_time = 9;

        let mut evicted = EvictedPlans::default();
        info.begin_statement(&mut evicted);

        assert_eq!(info.previous_plan.as_ref().and_then(StoredPlan::get::<u64>).as_deref(), Some(&1));
        assert!(info.plan.is_none() && info.stmt_plan.is_none());
        assert!(info.brief_binary_plan.is_empty() && !info.previous_brief_binary_plan.is_empty());
        assert!(info.previous_in_execute && info.previous_redact_plan_values);
        assert!(!info.in_execute && !info.redact_plan_values);
        assert_eq!(info.previous_plan_explain_rows.as_deref(), Some(&vec![vec!["row".to_owned()]]));
        assert!(info.plan_explain_rows.is_none());
        assert_eq!(info.previous_stats_info.get("t"), Some(&7));
        assert!(info.stats_info.is_empty());
        assert!(*info.facts() == CachedPlanFacts::default());
        assert!(info.execution_started.is_none() && info.max_execution_time == 0);
        assert!(current_watch.upgrade().is_some());
        assert!(older_watch.upgrade().is_some() && own_watch.upgrade().is_some(), "freed before the response");
        evicted.clear();
        assert!(older_watch.upgrade().is_none() && own_watch.upgrade().is_none());
        assert!(current_watch.upgrade().is_some(), "the previous plan stays on the row");
    }

    /// A planless statement (a binary EXECUTE, a failure before planning)
    /// keeps the last valid plan as the previous one.
    #[test]
    fn a_planless_statement_keeps_the_last_valid_plan() {
        let mut info = ProcessPlanInfo::default();
        let (older, older_watch) = stored(2);
        info.previous_plan = Some(older);
        info.previous_stats_info.insert("old".to_owned(), 1);
        info.previous_in_execute = true;
        info.stats_info.insert("t".to_owned(), 7);
        let mut evicted = EvictedPlans::default();
        info.begin_statement(&mut evicted);
        evicted.clear();
        assert!(older_watch.upgrade().is_some());
        assert_eq!(info.previous_stats_info.get("old"), Some(&1));
        assert!(info.previous_in_execute);
        assert!(info.stats_info.is_empty());
    }
}
