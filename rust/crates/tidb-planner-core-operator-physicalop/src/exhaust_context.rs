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

//! What Go's `ExhaustPhysicalPlans4Logical…` functions read of the statement
//! through the logical plan's `SCtx()`.

use std::cell::RefCell;
use std::collections::BTreeSet;

use tidb_hack::shared::Shared;
use tidb_planner_cardinality::derive_stats::ScaleByExpectCnt;
use tidb_planner_core_base::PlanIdAllocator;
use tidb_planner_core_operator_logicalop::BaseLogicalPlan;
use tidb_planner_property::stats_info::StatsInfo;
use tidb_planner_property::PhysicalProperty;
use tidb_sessionctx::StmtContext;

use crate::enforce::MppWarningSink;

/// The session and statement state of one physical enumeration.
#[derive(Clone, Copy)]
pub struct ExhaustContext<'a> {
    /// Go `SessionVars.PlanID`.
    pub allocator: &'a PlanIdAllocator,
    /// Go `p.SCtx()`: the statement, its session variables and its warnings.
    pub sctx: &'a StmtContext,
    /// The plans whose conflicting hints were reset (see
    /// [`ExhaustContext::reset_hints`]).
    pub hint_reset_plans: Option<&'a RefCell<BTreeSet<i32>>>,
    /// Go `SessionVars.RiskScaleNDVSkewRatio`, which `ScaleByExpectCnt` reads.
    pub skew_ratio: f64,
    /// Go `SessionVars.IsMPPAllowed()`.
    pub mpp_allowed: bool,
    /// TiFlash is one of `SessionVars.GetIsolationReadEngines()`.
    pub tiflash_in_isolation_read: bool,
    /// The switch behind [`ExhaustContext::get_enable_skip_scan`].
    pub enable_skip_scan: bool,
    /// Go `SessionVars.HashJoinConcurrency()`.
    pub hash_join_concurrency: usize,
}

impl<'a> ExhaustContext<'a> {
    /// The enumeration of `sctx`'s statement in a session with no MPP.
    #[must_use]
    pub const fn new(sctx: &'a StmtContext, allocator: &'a PlanIdAllocator) -> Self {
        Self {
            allocator,
            sctx,
            hint_reset_plans: None,
            skew_ratio: 1.0,
            mpp_allowed: false,
            tiflash_in_isolation_read: true,
            enable_skip_scan: false,
            hash_join_concurrency: 5,
        }
    }

    /// Go `util.ShouldCheckTiFlashPushDown`: a TiFlash replica below, and one
    /// the session may read.
    #[must_use]
    pub const fn should_check_tiflash_push_down(&self, has_tiflash: bool) -> bool {
        has_tiflash && self.tiflash_in_isolation_read
    }

    /// [`tidb_sessionctx::StmtContext::raise_warning_when_mpp_enforced`] of the session, if any.
    pub fn raise_warning_when_mpp_enforced(&self, message: &str) {
        self.sctx.raise_warning_when_mpp_enforced(format_args!("{message}"));
    }

    /// Go `StmtCtx.SetHintWarning`.
    pub fn set_hint_warning(&self, message: &str) {
        MppWarningSink::set_hint_warning(self.sctx, message);
    }

    /// Go's `PreferAggType = 0` / `PreferJoinType = 0` on the logical plan
    /// `id`; true the first time.
    pub fn reset_hints(&self, id: i32) -> bool {
        self.hint_reset_plans.is_none_or(|plans| plans.borrow_mut().insert(id))
    }

    /// Go `SessionVars.GetEnableSkipScan`: the switch, recorded as relevant
    /// to the plan.
    #[must_use]
    pub fn get_enable_skip_scan(&self) -> bool {
        tidb_variable::relevant_opt::record_relevant_opt_var(tidb_vardef::tidb_vars::TIDB_OPT_ENABLE_SKIP_SCAN);
        self.enable_skip_scan
    }

    /// Go `p.StatsInfo().ScaleByExpectCnt(vars, prop.ExpectedCnt)`.
    #[must_use]
    pub fn scale_by_expect_cnt(&self, plan: &BaseLogicalPlan, prop: &PhysicalProperty) -> Option<Shared<StatsInfo>> {
        plan.base.stats_shared().map(|stats| stats.scale_by_expect_cnt(prop.expected_cnt, self.skew_ratio))
    }
}
