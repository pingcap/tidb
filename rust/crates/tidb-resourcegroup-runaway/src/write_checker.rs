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

//! Go `write_checker.go`: the runaway checker of a buffered autocommit write.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use chrono::Local;
use tidb_goruntime::sync::{Mutex, MutexGuard};
use tidb_kv::CancelHandle;
use tidb_proto::kvrpcpb;
use tidb_proto::resource_manager as rmpb;
use tidb_terror::TerrorError;
use tikv_client::pd_resource_group::controller::{RUConfig, RU_VERSION_V1};
use tikv_client::{CommitCost, RuDetails};

use crate::checker::{is_cop_deadline_error, resource_control_context, COOLDOWN_PRIORITY, NO_PRIORITY_OVERRIDE};
use crate::Checker;

/// Go `WriteChecker`: belongs to one autocommit attempt. Only its execution
/// goroutine can enter commit. Observation and background cancellation can run
/// concurrently.
pub struct WriteChecker {
    pub(crate) checker: Arc<Checker>,
    pub(crate) ru_details: Arc<RuDetails>,
    pub(crate) cfg: Option<Arc<RUConfig>>,
    watch_group: String,
    /// Go `execution` and `stop`.
    execution: Arc<CancelHandle>,
    mu: Mutex<Admission>,
    finished: AtomicBool,
}

/// The fields Go `WriteChecker.mu` guards.
struct Admission {
    cancel: Option<Box<dyn FnOnce() + Send>>,
    protected: bool,
    cause: String,
}

impl WriteChecker {
    /// Go `NewWriteChecker`: binds a matched statement to its own cancellation
    /// callback. `BeforeExecutor` must have completed before publishing the
    /// checker to KV workers.
    #[must_use]
    pub fn new(
        checker: Arc<Checker>,
        ctx: &Arc<CancelHandle>,
        ru_details: Arc<RuDetails>,
        cancel: Option<Box<dyn FnOnce() + Send>>,
        watch_group: String,
    ) -> Self {
        let controller = &checker.manager.resource_group_ctl;
        let cfg = (checker.settings.is_some() && checker.ru_threshold > 0 && controller.get_ru_version() == RU_VERSION_V1)
            .then(|| controller.get_config());
        Self {
            ru_details,
            cfg,
            watch_group,
            execution: ctx.request_child(),
            mu: Mutex::new(Admission { cancel, protected: false, cause: String::new() }),
            finished: AtomicBool::new(false),
            checker,
        }
    }

    fn lock(&self) -> MutexGuard<'_, Admission> {
        self.mu.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn finished(&self) -> bool {
        self.finished.load(Ordering::SeqCst)
    }

    fn total_processed_keys(&self) -> i64 {
        self.checker.total_processed_keys.load(Ordering::SeqCst)
    }

    /// Go `observe`: marks the statement when its usage, with `remaining`
    /// request units to come, crosses a threshold.
    fn observe(&self, remaining: f64) {
        let checker = &self.checker;
        if self.finished() || checker.settings.is_none() || checker.is_marked_by_identify_in_runaway_settings() {
            return;
        }
        let now = Local::now();
        let mut cause = checker.exceeds_thresholds(Some(now), Some(&self.ru_details), self.total_processed_keys());
        if cause.is_empty() && remaining > 0.0 && checker.ru_threshold > 0 {
            let actual = checker.total_ru(&self.ru_details);
            if actual + remaining >= checker.ru_threshold as f64 {
                cause = format!(
                    "Projected RU = {actual:.2} actual + {remaining:.2} estimated commit WRU (limit {})",
                    checker.ru_threshold
                );
            }
        }
        if cause.is_empty() {
            return;
        }
        {
            let mut admission = self.lock();
            // Publish the action with the cause before releasing the admission lock.
            if self.finished()
                || checker
                    .marked_by_identify_in_runaway_settings
                    .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                    .is_err()
            {
                return;
            }
            admission.cause.clone_from(&cause);
        }
        checker.record_identification(now, &cause);
    }

    /// Go `killErrorLocked`.
    fn kill_error_locked(&self, admission: &Admission) -> Result<(), TerrorError> {
        if self.checker.is_marked_by_identify_in_runaway_settings()
            && self.checker.settings_action() == rmpb::RunawayAction::Kill
        {
            let cause = match admission.cause.as_str() {
                "" => "threshold exceeded on an earlier attempt",
                cause => cause,
            };
            return Err(tidb_exeerrors::ERR_RESOURCE_GROUP_QUERY_RUNAWAY_INTERRUPTED.fast_gen_by_args(&[cause.into()]));
        }
        Ok(())
    }
}

impl tidb_kv::RunawayChecker for WriteChecker {
    fn before_executor(&self) -> Result<String, TerrorError> {
        self.checker.before_executor()
    }

    /// Go `BeforeCopRequest`: applies the same published action as other
    /// foreground KV batches.
    fn before_cop_request(&self, req: &mut kvrpcpb::Context) -> Result<(), TerrorError> {
        let (group, priority) = tidb_kv::WriteRunawayChecker::snapshot(self);
        if !group.is_empty() {
            resource_control_context(req).resource_group_name = group;
        }
        if priority != NO_PRIORITY_OVERRIDE {
            resource_control_context(req).override_priority = priority;
        }
        let admission = self.lock();
        if admission.protected || self.finished() {
            return Ok(());
        }
        self.checker.set_cop_deadline(req, Local::now());
        self.kill_error_locked(&admission)
    }

    /// Go `CheckThresholds`: consumes only the coprocessor's processed-key
    /// delta. The RU details are cumulative.
    fn check_thresholds(&self, _ru_detail: Option<&RuDetails>, keys: i64, err: Option<&str>) -> Option<TerrorError> {
        self.checker.total_processed_keys.fetch_add(keys, Ordering::SeqCst);
        self.observe(0.0);
        if err.is_some() && !is_cop_deadline_error(err) {
            return None;
        }
        tidb_kv::WriteRunawayChecker::execution_error(self).err()
    }

    /// Go `ResetTotalProcessedKeys`: a no-op for writes. Each coprocessor
    /// iterator calls it when it finishes, but all readers share the
    /// statement's processed-key limit.
    fn reset_total_processed_keys(&self) {}

    fn check_action(&self) -> rmpb::RunawayAction {
        self.checker.check_action()
    }

    /// Go `CheckRuleKillAction`: delivers cancellation to this execution,
    /// under the same lock as commit admission. The caller must never issue a
    /// connection-wide kill.
    fn check_rule_kill_action(&self) -> (String, bool) {
        self.observe(0.0);
        let mut admission = self.lock();
        if !admission.protected && !self.finished() && self.kill_error_locked(&admission).is_err() {
            if let Some(cancel) = admission.cancel.take() {
                cancel();
                self.execution.cancel();
            }
        }
        (String::new(), false)
    }

    fn processed_keys(&self) -> Option<i64> {
        Some(self.total_processed_keys())
    }
}

impl tidb_kv::WriteRunawayChecker for WriteChecker {
    fn snapshot(&self) -> (String, u64) {
        self.observe(0.0);
        let checker = &self.checker;
        let mut group = self.watch_group.as_str();
        let mut priority = match checker.watch_action() {
            rmpb::RunawayAction::CoolDown => COOLDOWN_PRIORITY,
            _ => NO_PRIORITY_OVERRIDE,
        };
        if checker.is_marked_by_identify_in_runaway_settings() {
            match checker.settings_action() {
                rmpb::RunawayAction::CoolDown => priority = COOLDOWN_PRIORITY,
                rmpb::RunawayAction::SwitchGroup => {
                    let target = checker.rule_switch_group();
                    if !target.is_empty() {
                        group = target;
                    }
                }
                _ => {}
            }
        }
        (group.to_owned(), priority)
    }

    fn execution(&self) -> &Arc<CancelHandle> {
        &self.execution
    }

    /// Go `NeedsCommitEstimate`: enables mutation accounting only for RU rules.
    fn needs_commit_estimate(&self) -> bool {
        self.cfg.is_some() && !self.checker.is_marked_by_identify_in_runaway_settings()
    }

    fn before_commit(&self, cost: CommitCost) -> Result<(), TerrorError> {
        self.observe(cost.estimated_wru(self.cfg.as_ref()));
        let mut admission = self.lock();
        if !admission.protected {
            self.kill_error_locked(&admission)?;
            admission.protected = true;
        }
        Ok(())
    }

    fn execution_error(&self) -> Result<(), TerrorError> {
        let admission = self.lock();
        if admission.protected || self.finished() {
            return Ok(());
        }
        self.kill_error_locked(&admission)
    }

    fn finish(&self) {
        self.observe(0.0);
        let mut admission = self.lock();
        self.finished.store(true, Ordering::SeqCst);
        admission.cancel = None;
        self.execution.cancel();
    }

    fn replay(&self, ctx: &Arc<CancelHandle>, cancel: Box<dyn FnOnce() + Send>) -> Arc<dyn tidb_kv::WriteRunawayChecker> {
        Arc::new(Self::new(
            Arc::clone(&self.checker),
            ctx,
            Arc::clone(&self.ru_details),
            Some(cancel),
            self.watch_group.clone(),
        ))
    }
}
