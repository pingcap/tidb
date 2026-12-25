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
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `pkg/sessiontxn/isolation`'s `AdviseOptimizeWithPlan`: the statement's
//! optimized plan tells its provider whether the statement needs a fresh
//! for-update timestamp (pessimistic) or reads at `math.MaxUint64`
//! (optimistic), before the statement's first read or lock.

use tidb_planner_core_operator_physicalop::PhysicalPlan;

/// Go `executorBuilder`'s `txnManager.AdviseOptimizeWithPlan(plan)`: the
/// statement's provider advises; a kept timestamp goes to the statement's
/// snapshot handle.
pub(crate) fn advise_optimize_with_plan(
    ctx: &crate::StmtContext,
    plan: &PhysicalPlan,
    insert_replace_or_on_duplicate: bool,
) {
    advise(ctx, plan, insert_replace_or_on_duplicate);
    ctx.set_priority_low_if_no_priority(|| need_lower_priority(plan));
}

/// Go `needLowerPriority`: whether the estimated output of any operator in
/// the plan tree is above `log.expensive-threshold` rows, which lowers the
/// statement's coprocessor requests. A DML statement counts its read.
fn need_lower_priority(plan: &PhysicalPlan) -> bool {
    let plan = match plan {
        PhysicalPlan::Dml(dml) => match &dml.select_plan {
            Some(select) => select,
            None => return false,
        },
        plan => plan,
    };
    let threshold = tidb_config::config_tree::config::get_global_config().log.expensive_threshold;
    is_physical_plan_need_lower_priority(plan, threshold as i64)
}

/// Go `isPhysicalPlanNeedLowerPriority`.
fn is_physical_plan_need_lower_priority(plan: &PhysicalPlan, expensive_threshold: i64) -> bool {
    plan.stats_count().is_some_and(|count| count as i64 > expensive_threshold)
        || plan
            .children()
            .iter()
            .any(|child| is_physical_plan_need_lower_priority(child, expensive_threshold))
}

fn advise(ctx: &crate::StmtContext, plan: &PhysicalPlan, insert_replace_or_on_duplicate: bool) {
    let Some(advisor) = ctx.txn_plan_advisor() else {
        return;
    };
    if advisor.advise_optimize_with_plan(plan, insert_replace_or_on_duplicate) {
        crate::statement_store_ref(ctx).set_check_ts_in_write_stmt(true);
    }
    if advisor.optimize_with_max_ts() {
        ctx.set_priority_high_if_no_priority();
    }
    // Go `AdviseOptimizeWithPlanAndThenWarmUp` -> `txnManager.AdviseWarmup`.
    ctx.advise_txn_warmup();
}

/// Go `executorBuilder.updateForUpdateTS` (`buildInsert`, `buildUpdate`,
/// `buildDelete`): `GetStmtForUpdateTS`, which activates the statement's
/// transaction -- after `AdviseOptimizeWithPlanAndThenWarmUp`, so a kept
/// for-update timestamp is not fetched again. `buildSelectLock` calls it
/// too.
pub(crate) fn update_for_update_ts(
    ctx: &crate::StmtContext,
    is: &tidb_infoschema::SessionExtendedInfoSchema,
) -> Result<(), crate::DriverError> {
    // Go `StalenessTxnContextProvider.GetStmtForUpdateTS`.
    if ctx.is_staleness() {
        return Err(crate::DriverError::unsupported(
            "GetForUpdateTS not supported for stalenessTxnProvider",
        ));
    }
    // Go `ActivateTxn` -> `prepareTxn` -> `sctx.PrepareTSFuture`: a
    // transaction the warm-up left unprepared prepares now, pipelined as
    // the session's `usePipelinedDmlOrWarn` answers.
    if let (Some(advisor), Some(session)) = (ctx.txn_plan_advisor(), ctx.session_txn_future()) {
        advisor.prepare_txn_pipelined(&mut || session.use_pipelined_dml_or_warn(ctx, is));
    }
    if let Some(store) = ctx.txn_store_ref() {
        store.stmt_for_update_ts()?;
    }
    Ok(())
}
