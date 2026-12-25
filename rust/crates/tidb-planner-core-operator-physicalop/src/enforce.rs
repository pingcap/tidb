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

//! The enforcer: the Sort a property inserts when no child order satisfies it.
//!
//! Go source: `pkg/planner/core/operator/physicalop/enforce.go` (99 lines),
//! whole. Its three functions are `EnforceProperty` (here as
//! [`enforce_property`]) and `MppTask.EnforceExchanger` /
//! `EnforceExchangerImpl` (here as [`crate::task::MppTask::enforce_exchanger`]).
//!
//! This is the production body behind
//! core's `findBestTask` (`find_best_task::dispatch`): `findBestTask`'s
//! enforcer branch prices `EnforceProperty(prop, task, ...)` against the
//! un-enforced candidates, and until this file the crate had only the seam.
//!
//! # Narrowings
//!
//! * `ctx.GetSessionVars().RaiseWarningWhenMPPEnforced(...)`
//!   (`enforce.go:37`) is raised through the caller's
//!   [`MppWarningSink`].

use crate::{BasePhysicalPlan, PhysicalPlan, PhysicalSort};
use tidb_planner_property::PhysicalProperty;
use tidb_planner_core_operator_logicalop::plan_context::PushDownWarningSink;
use tidb_planner_core_base::{PlanError, PlanIdAllocator};
use crate::task::{MppTask, Task};
use tidb_planner_property::task_type::TaskType;

impl MppTask {
    /// Go `MppTask.EnforceExchanger(prop, fd)` (`enforce.go:63`): insert an
    /// exchange pair above the task when the partition property demands one.
    pub fn enforce_exchanger(
        &self,
        required: &PhysicalProperty,
        allocator: &PlanIdAllocator,
        session: Option<&dyn MppWarningSink>,
        fd: Option<&tidb_planner_property::FdSet>,
    ) -> Result<Box<MppTask>, PlanError> {
        if !tidb_planner_property::need_enforce_exchanger(
            self.partition_type(),
            self.hash_cols(),
            required,
            fd,
        ) {
            return Ok(Box::new(self.copy()));
        }
        self.enforce_exchanger_impl(required, allocator, session)
    }

    /// Go `MppTask.EnforceExchangerImpl` (`enforce.go:74`): always install
    /// the exchange pair.  MPP two-phase aggregation uses this form after
    /// its partial stage even when a caller has already checked the current
    /// partition property.
    pub fn enforce_exchanger_impl(
        &self,
        required: &PhysicalProperty,
        allocator: &PlanIdAllocator,
        session: Option<&dyn MppWarningSink>,
    ) -> Result<Box<MppTask>, PlanError> {
        // A hash exchange over a string key is refused while new collations
        // are on, unless `tidb_hash_exchange_with_new_collation` allows it.
        if let Some(session) = session {
            if session.new_collation_enabled()
                && !session.hash_exchange_with_new_collation()
                && required.mpp_partition_tp == tidb_planner_property::MppPartitionType::Hash
                && required.mpp_partition_cols.iter().any(|column| {
                    column
                        .col
                        .ret_type
                        .as_deref()
                        .is_some_and(|field_type| field_type.is_string())
                })
            {
                session.raise_mpp_warning(
                    "MPP mode may be blocked because when `new_collation_enabled` is true, HashJoin or HashAgg with string key is not supported now.",
                );
                return Ok(Box::new(MppTask::default()));
            }
        }
        let child = self
            .plan()
            .ok_or_else(|| PlanError::internal("MppTask.EnforceExchanger: empty plan"))?
            .deep_clone();
        let exchange_type = match required.mpp_partition_tp.exchange_kind() {
            tidb_planner_property::ExchangeKind::Broadcast => {
                crate::ExchangeType::Broadcast
            }
            tidb_planner_property::ExchangeKind::Hash => crate::ExchangeType::Hash,
            tidb_planner_property::ExchangeKind::PassThrough => {
                crate::ExchangeType::PassThrough
            }
        };
        let mut sender_base = crate::BasePhysicalPlan::new(
            allocator,
            "ExchangeSender",
            child.query_block_offset(),
        );
        sender_base.base.set_stats_shared(child.stats_shared().cloned());
        sender_base.base.set_schema_shared(child.schema_shared().cloned());
        sender_base.set_children(vec![child]);
        let sender = PhysicalPlan::ExchangeSender(crate::PlanBox::new(crate::PhysicalExchangeSender {
            base: sender_base,
            exchange_type,
            hash_cols: required.mpp_partition_cols.clone(),
            compression_mode: session.map_or(tidb_vardef::modes::ExchangeCompressionMode::NONE, |session| session.mpp_exchange_compression_mode()),
            target_tasks: Vec::new(),
            tasks: Vec::new(),
        }));
        let mut receiver_base = crate::BasePhysicalPlan::new(
            allocator,
            "ExchangeReceiver",
            sender.query_block_offset(),
        );
        receiver_base.base.set_stats_shared(sender.stats_shared().cloned());
        receiver_base.base.set_schema_shared(sender.schema_shared().cloned());
        receiver_base.set_children(vec![sender]);
        let receiver = PhysicalPlan::ExchangeReceiver(crate::PlanBox::new(crate::PhysicalExchangeReceiver {
            base: receiver_base,
            tasks: Vec::new(),
        }));
        let mut enforced = MppTask::new_with_hash_cols(
            receiver,
            required.mpp_partition_tp,
            required.mpp_partition_cols.clone(),
            [],
        );
        enforced.root_task_conds = self.root_task_conds.clone();
        enforced.stats_context = self.stats_context.clone();
        enforced.warnings.copy_of(&self.warnings);
        Ok(Box::new(enforced))
    }
}

/// Go `EnforceProperty(p, tsk, ctx, fd)` (`enforce.go:30`): the portal that
/// makes `tsk` satisfy `p`, by exchange (MPP) and/or an inserted Sort.
///
/// The body is Go's, in Go's order:
///
/// 1. an MPP property first checks the task IS a valid MPP task (else the
///    invalid task), then that the sort is partition-local (else Go warns —
///    narrowed, module header — and returns the invalid task), then runs
///    `EnforceExchanger`;
/// 2. an empty sort property or an invalid task returns the task unchanged;
/// 3. a non-MPP task converts to a root task ([`Task::convert_to_root_task`],
///    whose cop/MPP reader-building refusals apply);
/// 4. a `PhysicalSort` is built over the task plan's stats and query-block
///    offset, its child property `{RootTaskType, p.SortItems, MaxFloat64}`,
///    its `ByItems` copied from `p.SortItems`, `IsPartialSort` from
///    `p.IsSortItemAllForPartition()`, and attached via
///    core's `attach2Task` Sort arm (Go `utilfuncp.Attach2Task4PhysicalSort`).
pub fn enforce_property(
    prop: &PhysicalProperty,
    task: Task,
    allocator: &PlanIdAllocator,
    attacher: &dyn crate::task::TaskAttacher,
) -> Result<Task, PlanError> {
    enforce_property_in(
        prop,
        task,
        allocator,
        &tidb_ranger::points::evaluate_static,
        None,
        attacher,
        None,
    )
}

/// [`enforce_property`] with the statement's evaluator, MPP warning sink and
/// core's attach hook.
///
/// # Errors
///
/// The attachment's planner error.
pub fn enforce_property_in(
    prop: &PhysicalProperty,
    mut task: Task,
    allocator: &PlanIdAllocator,
    evaluate: &tidb_ranger::points::ExpressionEvaluator<'_>,
    mpp_warning_sink: Option<&dyn MppWarningSink>,
    attacher: &dyn crate::task::TaskAttacher,
    fd: Option<&tidb_planner_property::FdSet>,
) -> Result<Task, PlanError> {
    if prop.task_tp == TaskType::Mpp {
        let Task::Mpp(mpp) = &task else {
            return Ok(Task::invalid_task());
        };
        if task.invalid() {
            return Ok(Task::invalid_task());
        }
        if !prop.is_sort_item_all_for_partition() {
            if let Some(sink) = mpp_warning_sink {
                sink.raise_mpp_warning(
                    "MPP mode may be blocked because operator `Sort` is not supported now.",
                );
            }
            return Ok(Task::invalid_task());
        }
        task = Task::Mpp(mpp.enforce_exchanger(prop, allocator, mpp_warning_sink, fd)?);
    }
    if prop.is_sort_item_empty() || task.invalid() {
        return Ok(task);
    }
    if prop.task_tp != TaskType::Mpp {
        task = task.convert_to_root_task_in(allocator, evaluate)?;
    }
    let sort_req_prop = PhysicalProperty {
        task_tp: TaskType::Root,
        sort_items: prop.sort_items.clone(),
        expected_cnt: f64::MAX,
        can_add_enforcer: false,
        mpp_partition_cols: Vec::new(),
        mpp_partition_tp: Default::default(),
        sort_items_for_partition: Vec::new(),
        cte_producer_status: prop.cte_producer_status,
        vector_prop: Default::default(),
        no_cop_push_down: prop.no_cop_push_down,
        advisory_sort_items: Vec::new(),
        index_join_prop: None,
        partial_order_info: None,
        skip_scan_info: None,
    };
    let child = task
        .plan()
        .ok_or_else(|| PlanError::internal("EnforceProperty: the task has no plan to sort"))?;
    let mut base = BasePhysicalPlan::new(allocator, "Sort", child.query_block_offset());
    base.base.set_stats_shared(child.stats_shared().cloned());
    base.set_children_req_props(vec![Some(sort_req_prop)]);
    // Go's `prop.SortItems` hold the complete `*expression.Column`, so the
    // executor can compile a `keyCmpFunc` from `col.GetType()`. This port
    // reduces a `SortItem` to a `UniqueID` while matching properties, so the
    // typed column has to be recovered from the child schema here, where the
    // Sort is materialized. Without it the executor sees a `Column` whose
    // `ret_type` is `None` and cannot build the compare function.
    let by_items = prop
        .sort_items
        .iter()
        .flat_map(|item| {
            let column = child
                .schema()
                .and_then(|schema| schema.retrieve_column(&item.col))
                .cloned()
                .unwrap_or_else(|| item.col.clone());
            let column = tidb_expr::expression::Expression::Column(column);
            // A Sort knows only the default NULL order: a NULLs-high item is
            // written as `ISNULL(col), col`.
            let is_null = item.nulls_high.then(|| {
                tidb_expr::new_function_internal(
                    &tidb_exprctx::NoColumns,
                    "isnull",
                    tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Tiny),
                    vec![column.clone()],
                )
            });
            is_null
                .flatten()
                .into_iter()
                .chain([column])
                .map(|expr| tidb_expression_aggregation::ByItems::new(expr, item.desc))
        })
        .collect();
    let sort = PhysicalPlan::Sort(crate::PlanBox::new(PhysicalSort {
        base,
        by_items,
        is_partial_sort: prop.is_sort_item_all_for_partition(),
    }));
    attacher.attach2_task(sort, vec![task], allocator, evaluate)
}


/// Go `util.GetPushDownCtx(sctx)`'s warning half: the reporter a push-down
/// check hands each refusal to.
pub fn push_down_reporter(session: Option<&dyn MppWarningSink>) -> impl Fn(String) + '_ {
    tidb_planner_core_operator_logicalop::plan_context::push_down_reporter(
        session.map(|session| session as &dyn PushDownWarningSink),
    )
}

/// Go `p.SCtx().GetExprCtx()` where physical planning builds an expression.
#[must_use]
pub fn get_expr_ctx(session: Option<&dyn MppWarningSink>) -> &dyn tidb_exprctx::Columns {
    session.map_or(&tidb_exprctx::NoColumns, MppWarningSink::get_expr_ctx)
}

/// The statement context is where Go's `RaiseWarningWhenMPPEnforced` writes.
impl MppWarningSink for tidb_sessionctx::StmtContext {
    fn get_expr_ctx(&self) -> &dyn tidb_exprctx::Columns {
        self
    }

    fn raise_mpp_warning(&self, message: &str) {
        tidb_sessionctx::StmtContext::raise_warning_when_mpp_enforced(self, message);
    }

    fn set_hint_warning(&self, message: &str) {
        self.append_warning_parts(1815, message);
    }

    fn has_warning(&self, message: &str) -> bool {
        tidb_sessionctx::StmtContext::has_warning(self, message)
    }

    fn append_warning(&self, message: &str) {
        self.append_warning_parts(1105, message);
    }

    fn append_planner_note(&self, message: String) {
        tidb_sessionctx::StmtContext::append_planner_note(self, message);
    }

    fn new_collation_enabled(&self) -> bool {
        tidb_sessionctx::StmtContext::new_collation_enabled(self)
    }

    fn hash_exchange_with_new_collation(&self) -> bool {
        tidb_sessionctx::StmtContext::hash_exchange_with_new_collation(self)
    }

    fn mpp_exchange_compression_mode(&self) -> tidb_vardef::modes::ExchangeCompressionMode {
        tidb_sessionctx::StmtContext::mpp_exchange_compression_mode(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BasePhysicalPlan, ExchangeType, PhysicalPlan, PhysicalTableDual};
    use tidb_planner_property::{MppPartitionColumn, MppPartitionType};
    use tidb_planner_property::stats_info::StatsInfo;

    /// `make_unique` mutates a plan nothing else holds in place, and copies
    /// a shared one first: the other holder keeps the tree it had.
    #[test]
    fn make_unique_copies_only_a_shared_plan() {
        let allocator = PlanIdAllocator::default();
        let dual = |rows| {
            PhysicalPlan::TableDual(crate::PlanBox::new(PhysicalTableDual { base: BasePhysicalPlan::new(&allocator, "Dual", 0), row_count: rows }))
        };
        let mut plan = std::sync::Arc::new(dual(1));
        let before = std::sync::Arc::as_ptr(&plan);
        if let PhysicalPlan::TableDual(dual) = PhysicalPlan::make_unique(&mut plan) {
            dual.row_count = 2;
        }
        assert_eq!(std::sync::Arc::as_ptr(&plan), before, "a unique plan is changed in place");
        let held = std::sync::Arc::clone(&plan);
        if let PhysicalPlan::TableDual(dual) = PhysicalPlan::make_unique(&mut plan) {
            dual.row_count = 3;
        }
        assert_ne!(std::sync::Arc::as_ptr(&plan), std::sync::Arc::as_ptr(&held));
        assert!(matches!(&*held, PhysicalPlan::TableDual(dual) if dual.row_count == 2), "the holder's tree is untouched");
        assert!(matches!(&*plan, PhysicalPlan::TableDual(dual) if dual.row_count == 3));
    }

    fn mpp_task(allocator: &PlanIdAllocator) -> MppTask {
        let mut base = BasePhysicalPlan::new(allocator, "Dual", 0);
        base.base.set_stats(Some(StatsInfo::new(8.0, [])));
        MppTask::new(
            PhysicalPlan::TableDual(crate::PlanBox::new(PhysicalTableDual { base, row_count: 8 })),
            MppPartitionType::Any,
            [],
        )
    }

    #[test]
    fn mpp_enforcer_builds_the_source_exchange_pair() {
        let allocator = PlanIdAllocator::new();
        let source_stats = std::sync::Arc::new(tidb_planner_property::stats_info::TableColHists::from(tidb_planner_property::stats_info::HistColl::default()));
        let task = mpp_task(&allocator).with_stats_context(crate::task::TaskStatsContext {
            tbl_col_hists: Some(source_stats.clone()),
            scale_ndv_skew_ratio: 0.25,
            ..Default::default()
        });
        let mut required = PhysicalProperty::default();
        required.task_tp = TaskType::Mpp;
        required.mpp_partition_tp = MppPartitionType::Hash;
        required.mpp_partition_cols = vec![MppPartitionColumn::new(1, 0)];

        let enforced = task
            .enforce_exchanger(&required, &allocator, None, None)
            .expect("hash partitioning inserts an exchange");
        assert!(std::sync::Arc::ptr_eq(
            enforced.stats_context.tbl_col_hists.as_ref().unwrap(), &source_stats,
        ));
        assert_eq!(enforced.stats_context.scale_ndv_skew_ratio, 0.25);
        assert_eq!(enforced.partition_type(), MppPartitionType::Hash);
        assert_eq!(enforced.hash_cols(), required.mpp_partition_cols.as_slice());
        let Some(PhysicalPlan::ExchangeReceiver(receiver)) = enforced.plan() else {
            panic!("the enforced MPP plan is an ExchangeReceiver");
        };
        let Some(PhysicalPlan::ExchangeSender(sender)) = receiver.base.children().first() else {
            panic!("the receiver owns one ExchangeSender child");
        };
        assert_eq!(sender.exchange_type, ExchangeType::Hash);
        assert_eq!(sender.hash_cols, required.mpp_partition_cols);
    }

    /// Go `EnforceExchangerImpl`: with new collations on, a hash exchange over
    /// a string key is refused (with its MPP warning) unless
    /// `tidb_hash_exchange_with_new_collation` allows it.
    #[test]
    fn mpp_enforcer_refuses_a_string_hash_exchange_under_new_collation() {
        struct Session {
            allowed: bool,
            warnings: std::cell::RefCell<Vec<String>>,
        }
        impl PushDownWarningSink for Session {
            fn append_push_down_warning(&self, _message: &str) {}
        }
        impl MppWarningSink for Session {
            fn get_expr_ctx(&self) -> &dyn tidb_exprctx::Columns {
                &tidb_exprctx::NoColumns
            }

            fn raise_mpp_warning(&self, message: &str) {
                self.warnings.borrow_mut().push(message.to_owned());
            }
            fn set_hint_warning(&self, _message: &str) {}
            fn has_warning(&self, _message: &str) -> bool {
                false
            }
            fn append_warning(&self, _message: &str) {}
            fn append_planner_note(&self, _message: String) {}
            fn new_collation_enabled(&self) -> bool {
                true
            }
            fn hash_exchange_with_new_collation(&self) -> bool {
                self.allowed
            }
            fn mpp_exchange_compression_mode(&self) -> tidb_vardef::modes::ExchangeCompressionMode {
                tidb_vardef::modes::ExchangeCompressionMode::NONE
            }
        }
        let allocator = PlanIdAllocator::new();
        let mut column = MppPartitionColumn::new(1, 0);
        column.col.ret_type = Some(tidb_datatype::SharedFieldType::new(tidb_datatype::FieldType::new(
            tidb_datatype::FieldTypeCode::VarString,
        )));
        let mut required = PhysicalProperty::default();
        required.task_tp = TaskType::Mpp;
        required.mpp_partition_tp = MppPartitionType::Hash;
        required.mpp_partition_cols = vec![column];
        for allowed in [false, true] {
            let session = Session {
                allowed,
                warnings: std::cell::RefCell::default(),
            };
            let enforced = mpp_task(&allocator)
                .enforce_exchanger(&required, &allocator, Some(&session), None)
                .expect("enforce");
            assert_eq!(enforced.plan().is_none(), !allowed, "allowed = {allowed}");
            assert_eq!(
                session.warnings.borrow().clone(),
                if allowed {
                    Vec::new()
                } else {
                    vec!["MPP mode may be blocked because when `new_collation_enabled` is true, HashJoin or HashAgg with string key is not supported now.".to_owned()]
                }
            );
        }
    }

    #[test]
    fn mpp_enforcer_reuses_a_matching_partition_without_an_exchange() {
        let allocator = PlanIdAllocator::new();
        let hash_cols = vec![MppPartitionColumn::new(1, 0)];
        let task = MppTask::new_with_hash_cols(
            PhysicalPlan::TableDual(crate::PlanBox::new(PhysicalTableDual {
                base: BasePhysicalPlan::new(&allocator, "Dual", 0),
                row_count: 1,
            })),
            MppPartitionType::Hash,
            hash_cols.clone(),
            [],
        );
        let mut required = PhysicalProperty::default();
        required.task_tp = TaskType::Mpp;
        required.mpp_partition_tp = MppPartitionType::Hash;
        required.mpp_partition_cols = hash_cols;
        let enforced = task
            .enforce_exchanger(&required, &allocator, None, None)
            .expect("matching hash partitioning needs no exchange");
        assert!(matches!(enforced.plan(), Some(PhysicalPlan::TableDual(_))));
    }
}

/// Go `SessionVars.RaiseWarningWhenMPPEnforced`'s statement-context sink.
///
/// Physical enumeration stays in the planner crate, while warning buffers
/// and the `InExplainStmt`/extra-warning split belong to the session
/// executor. This trait carries that side effect across the crate boundary
/// without making the planner depend on a session implementation.
pub trait MppWarningSink: PushDownWarningSink {
    /// Go `PlanContext.GetExprCtx()`.
    fn get_expr_ctx(&self) -> &dyn tidb_exprctx::Columns;

    /// Raises one source-shaped MPP refusal warning when enforcement is on.
    fn raise_mpp_warning(&self, message: &str);

    /// Go `StatementContext.SetHintWarning`: a planner `ErrInternal` hint warning.
    fn set_hint_warning(&self, message: &str);

    /// Whether `StatementContext.GetWarnings()` holds a warning with this message.
    fn has_warning(&self, message: &str) -> bool;

    /// Go `StatementContext.AppendWarning(errors.NewNoStackErrorf(message))`: a plain
    /// warning, which reports as `ErrUnknown`.
    fn append_warning(&self, message: &str);

    /// A planner note: Go `AppendNote` under `EXPLAIN FORMAT='verbose'`
    /// (`InVerboseExplain`), `AppendExtraNote` otherwise.
    fn append_planner_note(&self, message: String);

    /// Go `collate.NewCollationEnabled()`.
    fn new_collation_enabled(&self) -> bool;

    /// Go `SessionVars.HashExchangeWithNewCollation`.
    fn hash_exchange_with_new_collation(&self) -> bool;

    /// The compression `EnforceExchangerImpl` gives a sender: Go
    /// `ChooseMppExchangeCompressionMode()` when `ChooseMppVersion()` is at
    /// least `MppVersionV1`, NONE otherwise.
    fn mpp_exchange_compression_mode(&self) -> tidb_vardef::modes::ExchangeCompressionMode;
}
