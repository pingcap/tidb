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

//! Go `checker.go`: one statement's runaway checker.

use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, Ordering};
use std::sync::{Arc, OnceLock};

use chrono::{DateTime, Local, SecondsFormat};
use tidb_proto::kvrpcpb;
use tidb_proto::resource_manager as rmpb;
use tidb_terror::TerrorError;
use tikv_client::RuDetails;

use crate::manager::{Manager, MAX_RUNAWAY_TEXT_BYTES};

/// Go `noPriorityOverride`.
pub(crate) const NO_PRIORITY_OVERRIDE: u64 = 0;
/// Go `cooldownPriority`: `ast.LowPriorityValue`.
pub(crate) const COOLDOWN_PRIORITY: u64 = 1;

/// Go `checker`: is the query runaway?
pub struct Checker {
    pub(crate) manager: Arc<Manager>,
    resource_group_name: String,
    pub(crate) original_sql: String,
    /// Normalized for writes to keep SQL literals out of runaway event
    /// records; `None` for the original SQL.
    pub(crate) sample_sql: Option<String>,
    sql_digest: String,
    plan_digest: String,

    // threshold for resource usage
    pub(crate) deadline: Option<DateTime<Local>>,
    pub(crate) ru_threshold: i64,
    pub(crate) processed_keys_threshold: i64,
    /// The checker survives transaction replay, so the failed server attempt
    /// contributes to the write budget exactly once across all replays.
    prior_write_ru: OnceLock<RuDetails>,
    /// From the group runaway settings, applied when a query lacks a
    /// specified watch rule.
    pub(crate) settings: Option<rmpb::RunawaySettings>,

    /// The specified watch action for the runaway query; the action in
    /// `settings` applies when it is not given.
    watch_action: AtomicI32,

    // mutable fields below
    /// The total processed keys of all coprocessor tasks.
    pub(crate) total_processed_keys: AtomicI64,
    /// Set when the query matches the group runaway settings.
    pub(crate) marked_by_identify_in_runaway_settings: AtomicBool,
    /// Set when the query matches the specified watch rules.
    marked_by_query_watch_rule: AtomicBool,
    /// Go `switchGroupOnce` and `switchGroupValid`.
    switch_group_valid: OnceLock<bool>,
}

impl Checker {
    /// Go `NewChecker`.
    pub fn new(
        manager: Arc<Manager>,
        resource_group_name: &str,
        settings: Option<rmpb::RunawaySettings>,
        original_sql: &str,
        sql_digest: &str,
        plan_digest: &str,
        start_time: DateTime<Local>,
    ) -> Self {
        let mut checker = Self {
            manager,
            resource_group_name: resource_group_name.to_owned(),
            original_sql: original_sql.to_owned(),
            sample_sql: None,
            sql_digest: sql_digest.to_owned(),
            plan_digest: plan_digest.to_owned(),
            deadline: None,
            ru_threshold: 0,
            processed_keys_threshold: 0,
            prior_write_ru: OnceLock::new(),
            settings,
            watch_action: AtomicI32::new(rmpb::RunawayAction::NoneAction as i32),
            total_processed_keys: AtomicI64::new(0),
            marked_by_identify_in_runaway_settings: AtomicBool::new(false),
            marked_by_query_watch_rule: AtomicBool::new(false),
            switch_group_valid: OnceLock::new(),
        };
        if let Some(rule) = checker.settings.as_ref().map(|settings| settings.rule.clone().unwrap_or_default()) {
            // avoid setting deadline if the threshold is 0
            if rule.exec_elapsed_time_ms != 0 {
                checker.deadline =
                    Some(start_time + chrono::Duration::milliseconds(rule.exec_elapsed_time_ms as i64));
            }
            checker.ru_threshold = rule.request_unit;
            checker.processed_keys_threshold = rule.processed_keys;
        }
        checker
    }

    pub(crate) fn settings_action(&self) -> rmpb::RunawayAction {
        self.settings.as_ref().map_or(rmpb::RunawayAction::NoneAction, |settings| {
            rmpb::RunawayAction::try_from(settings.action).unwrap_or(rmpb::RunawayAction::NoneAction)
        })
    }

    fn settings_switch_group_name(&self) -> String {
        self.settings.as_ref().map(|settings| settings.switch_group_name.clone()).unwrap_or_default()
    }

    pub(crate) fn watch_action(&self) -> rmpb::RunawayAction {
        rmpb::RunawayAction::try_from(self.watch_action.load(Ordering::SeqCst))
            .unwrap_or(rmpb::RunawayAction::NoneAction)
    }

    pub(crate) fn is_marked_by_identify_in_runaway_settings(&self) -> bool {
        self.marked_by_identify_in_runaway_settings.load(Ordering::SeqCst)
    }

    /// Go `BeforeExecutor`: whether the query is in the watch list before
    /// executing and after compiling; a switch group name to run it in.
    ///
    /// # Errors
    /// Go `ErrResourceGroupQueryRunawayQuarantine` for a `KILL` watch.
    pub fn before_executor(&self) -> Result<String, TerrorError> {
        // Check if the query matches any specified watch rules.
        for convict in self.get_convict_identifiers().into_iter().filter(|convict| !convict.is_empty()) {
            let Some((mut action, mut switch_group_name, exceed_cause)) =
                self.manager.examine_watch_list(&self.resource_group_name, convict)
            else {
                continue;
            };
            // Use the group runaway settings if none are provided.
            if action == rmpb::RunawayAction::NoneAction && self.settings.is_some() {
                action = self.settings_action();
                switch_group_name = self.settings_switch_group_name();
            }
            // Mark it if this is the first time being watched.
            self.mark_runaway_by_query_watch_rule(action, &switch_group_name, &exceed_cause);
            // Take action if needed.
            match action {
                // Return an error to interrupt the query.
                rmpb::RunawayAction::Kill => {
                    return Err(tidb_exeerrors::ERR_RESOURCE_GROUP_QUERY_RUNAWAY_QUARANTINE.clone())
                }
                // Handled in `BeforeCopRequest`.
                rmpb::RunawayAction::CoolDown => return Ok(String::new()),
                rmpb::RunawayAction::DryRun => return Ok(String::new()),
                // Switch the resource group before executing.
                rmpb::RunawayAction::SwitchGroup => return Ok(self.check_switch_group_name(&switch_group_name)),
                // Continue to examine other convicts.
                rmpb::RunawayAction::NoneAction => {}
            }
        }
        Ok(String::new())
    }

    fn check_switch_group_name(&self, group_name: &str) -> String {
        if group_name.is_empty() {
            return String::new();
        }
        match self.manager.resource_group_ctl.get_resource_group(group_name) {
            Ok(Some(_)) => group_name.to_owned(),
            Ok(None) | Err(_) => String::new(),
        }
    }

    /// Go `ruleSwitchGroup`: validates the target once per statement. If the
    /// lookup fails, subsequent batches keep their current group without
    /// querying PD again.
    pub(crate) fn rule_switch_group(&self) -> &str {
        let target = self.settings.as_ref().map_or("", |settings| &settings.switch_group_name);
        if *self.switch_group_valid.get_or_init(|| !self.check_switch_group_name(target).is_empty()) {
            target
        } else {
            ""
        }
    }

    /// Go `setCopDeadline`.
    pub(crate) fn set_cop_deadline(&self, req: &mut kvrpcpb::Context, now: DateTime<Local>) {
        let Some(deadline) = self.deadline.filter(|_| self.settings_action() == rmpb::RunawayAction::Kill) else {
            return;
        };
        let remaining = (deadline - now).to_std().unwrap_or_default();
        if !remaining.is_zero() && remaining < tikv_client::tikv::READ_TIMEOUT_MEDIUM {
            // Zero means no deadline to client-go. Keep any tighter request limit.
            let ms = (remaining.as_millis() as u64).max(1);
            if req.max_execution_duration_ms == 0 || ms < req.max_execution_duration_ms {
                req.max_execution_duration_ms = ms;
            }
        }
    }

    /// Go `BeforeCopRequest`: checks runaway and modifies the request before
    /// it is sent.
    ///
    /// # Errors
    /// Go `ErrResourceGroupQueryRunawayInterrupted` for a `KILL` group.
    pub fn before_cop_request(&self, req: &mut kvrpcpb::Context) -> Result<(), TerrorError> {
        // A watch-marked cooldown overrides the priority; other watch actions
        // were handled in `BeforeExecutor`.
        if self.marked_by_query_watch_rule.load(Ordering::SeqCst)
            && self.watch_action() == rmpb::RunawayAction::CoolDown
        {
            resource_control_context(req).override_priority = COOLDOWN_PRIORITY;
        }
        if self.settings.is_none() {
            return Ok(());
        }
        let now = Local::now();
        // Check and ensure the deadline exists.
        let exceed_cause = self.exceeds_thresholds(Some(now), None, 0);
        // Only set timeout when the query has not been marked as runaway yet.
        if !self.is_marked_by_identify_in_runaway_settings() && exceed_cause.is_empty() {
            self.set_cop_deadline(req, now);
            return Ok(());
        }
        // Safe to call concurrently: `CheckThresholds` may have marked it.
        self.mark_runaway_by_identify_in_runaway_settings(now, &exceed_cause);
        match self.settings_action() {
            rmpb::RunawayAction::Kill => Err(tidb_exeerrors::ERR_RESOURCE_GROUP_QUERY_RUNAWAY_INTERRUPTED
                .fast_gen_by_args(&[exceed_cause.into()])),
            rmpb::RunawayAction::CoolDown => {
                resource_control_context(req).override_priority = COOLDOWN_PRIORITY;
                Ok(())
            }
            rmpb::RunawayAction::SwitchGroup => {
                let target = self.rule_switch_group();
                if !target.is_empty() {
                    resource_control_context(req).resource_group_name = target.to_owned();
                }
                Ok(())
            }
            rmpb::RunawayAction::NoneAction | rmpb::RunawayAction::DryRun => Ok(()),
        }
    }

    /// Go `CheckAction`: the query's current action; safe concurrently.
    pub fn check_action(&self) -> rmpb::RunawayAction {
        if self.marked_by_query_watch_rule.load(Ordering::SeqCst) {
            return self.watch_action();
        }
        if self.is_marked_by_identify_in_runaway_settings() {
            return self.settings_action();
        }
        rmpb::RunawayAction::NoneAction
    }

    /// Go `CheckRuleKillAction`: whether the group settings kill the query.
    pub fn check_rule_kill_action(&self) -> (String, bool) {
        // Neither group settings nor a watch mark: nothing to check.
        if self.settings.is_none() && !self.marked_by_query_watch_rule.load(Ordering::SeqCst) {
            return (String::new(), false);
        }
        // Group settings not yet matched by rule: check the execution time.
        if self.settings.is_some() && !self.is_marked_by_identify_in_runaway_settings() {
            let now = Local::now();
            let exceed_cause = self.exceeds_thresholds(Some(now), None, 0);
            if exceed_cause.is_empty() {
                return (String::new(), false);
            }
            self.mark_runaway_by_identify_in_runaway_settings(now, &exceed_cause);
            return (exceed_cause, self.settings_action() == rmpb::RunawayAction::Kill);
        }
        (String::new(), false)
    }

    fn mark_quarantine(&self, now: DateTime<Local>, exceed_cause: &str) {
        let Some(settings) = &self.settings else {
            return;
        };
        let Some(watch) = &settings.watch else {
            return;
        };
        let convict = self.get_setting_convict_identifier();
        // An EXACT watch must round-trip without truncation to avoid matching a prefix.
        if convict.is_empty() || convict.len() > MAX_RUNAWAY_TEXT_BYTES {
            return;
        }
        // The latest group settings changed: do not mark quarantine.
        match self.manager.resource_group_ctl.get_resource_group(&self.resource_group_name) {
            Ok(Some(group)) if group.runaway_settings.as_ref() == Some(settings) => {}
            _ => return,
        }
        let ttl = std::time::Duration::from_millis(u64::try_from(watch.lasting_duration_ms).unwrap_or(0));
        self.manager.mark_quarantine(
            &self.resource_group_name,
            convict,
            rmpb::RunawayWatchType::try_from(watch.r#type).unwrap_or(rmpb::RunawayWatchType::NoneWatch),
            self.settings_action(),
            &settings.switch_group_name,
            ttl,
            now,
            exceed_cause,
        );
    }

    fn mark_runaway_by_identify_in_runaway_settings(&self, now: DateTime<Local>, exceed_cause: &str) {
        let swapped = self
            .marked_by_identify_in_runaway_settings
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok();
        if swapped {
            self.record_identification(now, exceed_cause);
        }
    }

    /// Go `recordIdentification`.
    pub(crate) fn record_identification(&self, now: DateTime<Local>, exceed_cause: &str) {
        self.mark_runaway("identify", self.settings_action(), &self.settings_switch_group_name(), now, exceed_cause);
        if !self.marked_by_query_watch_rule.load(Ordering::SeqCst) {
            self.mark_quarantine(now, exceed_cause);
        }
    }

    pub(crate) fn mark_runaway_by_query_watch_rule(&self, action: rmpb::RunawayAction, switch_group_name: &str, exceed_cause: &str) {
        self.marked_by_query_watch_rule.store(true, Ordering::SeqCst);
        self.watch_action.store(action as i32, Ordering::SeqCst);
        self.mark_runaway("watch", action, switch_group_name, Local::now(), exceed_cause);
    }

    fn mark_runaway(
        &self,
        match_type: &str,
        action: rmpb::RunawayAction,
        switch_group_name: &str,
        now: DateTime<Local>,
        exceed_cause: &str,
    ) {
        let action_str = match action {
            rmpb::RunawayAction::SwitchGroup => format!("{}({switch_group_name})", action.as_str_name()),
            action => action.as_str_name().to_owned(),
        }
        .to_lowercase();
        tidb_metrics::server::TIDB_SERVER_QUERY_RUNAWAY_CHECK
            .with_label_values(&[&self.resource_group_name, match_type, &action_str])
            .inc();
        self.manager.mark_runaway(self, &action_str, match_type, now, exceed_cause);
    }

    pub(crate) fn get_setting_convict_identifier(&self) -> &str {
        let Some(watch) = self.settings.as_ref().and_then(|settings| settings.watch.as_ref()) else {
            return "";
        };
        match rmpb::RunawayWatchType::try_from(watch.r#type) {
            Ok(rmpb::RunawayWatchType::Plan) => &self.plan_digest,
            Ok(rmpb::RunawayWatchType::Similar) => &self.sql_digest,
            Ok(rmpb::RunawayWatchType::Exact) => &self.original_sql,
            _ => "",
        }
    }

    fn get_convict_identifiers(&self) -> [&str; 3] {
        [&self.original_sql, &self.sql_digest, &self.plan_digest]
    }

    pub(crate) fn resource_group_name(&self) -> &str {
        &self.resource_group_name
    }

    pub(crate) fn sample_sql(&self) -> &str {
        self.sample_sql.as_deref().unwrap_or(&self.original_sql)
    }

    pub(crate) fn sql_digest(&self) -> &str {
        &self.sql_digest
    }

    pub(crate) fn plan_digest(&self) -> &str {
        &self.plan_digest
    }

    /// Go `CheckThresholds`: checks the coprocessor response's error and the
    /// accumulated usage. `err` is the response's error text; the answer is
    /// the error that replaces it, `None` to keep it.
    pub fn check_thresholds(&self, ru_detail: Option<&RuDetails>, process_keys: i64, err: Option<&str>) -> Option<TerrorError> {
        // Go `checkThresholds`: an int sleeps that many milliseconds, and
        // past 50 the response's error is the deadline's; a bool makes the
        // response's processed keys 100.
        let mut process_keys = process_keys;
        let mut injected = None;
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/resourcegroup/runaway/checkThresholds", |value| {
            if let Some(millis) = value.as_int() {
                tidb_goruntime::proc::sleep(std::time::Duration::from_millis(millis.max(0) as u64));
                if millis > 50 {
                    injected = Some(TerrorError::compatible(tidb_terror::TerrorCode::new(1105), COP_DEADLINE));
                }
            } else if value.as_bool().is_some() {
                process_keys = 100;
            }
        });
        let err = if injected.is_some() { Some(COP_DEADLINE) } else { err };
        let Some(_) = self.settings.as_ref() else {
            return injected;
        };
        let now = Local::now();
        // decide whether to check the time.
        let check_time = is_cop_deadline_error(err).then_some(now);
        // add the processed keys to the total processed keys.
        let total_processed_keys = self.total_processed_keys.fetch_add(process_keys, Ordering::SeqCst) + process_keys;
        let exceed_cause = self.exceeds_thresholds(check_time, ru_detail, total_processed_keys);
        // No need to mark as runaway if the query is not exceeded any threshold.
        if exceed_cause.is_empty() {
            return injected;
        }
        self.mark_runaway_by_identify_in_runaway_settings(now, &exceed_cause);
        // Other actions are handled in `BeforeCopRequest`.
        if self.settings_action() == rmpb::RunawayAction::Kill {
            return Some(tidb_exeerrors::ERR_RESOURCE_GROUP_QUERY_RUNAWAY_INTERRUPTED.fast_gen_by_args(&[exceed_cause.into()]));
        }
        injected
    }

    /// Go `SetPriorWriteRU`: snapshots the failed attempt for admission before
    /// publishing the checker. Statement summaries and TopRU already recorded
    /// that attempt.
    pub fn set_prior_write_ru(&self, ru: &RuDetails) {
        if self.ru_threshold > 0 {
            let _ = self.prior_write_ru.set(ru.cloned());
        }
    }

    /// Go `totalRU`.
    pub(crate) fn total_ru(&self, ru: &RuDetails) -> f64 {
        let prior = self.prior_write_ru.get().map_or(0.0, |prior| prior.read_ru() + prior.write_ru());
        ru.read_ru() + ru.write_ru() + prior
    }

    /// Go `exceedsThresholds`; `now` is `None` for Go's `NullTime`, which no
    /// deadline is before.
    pub(crate) fn exceeds_thresholds(&self, now: Option<DateTime<Local>>, ru: Option<&RuDetails>, processed_keys: i64) -> String {
        if let (Some(deadline), Some(now)) = (self.deadline, now) {
            if deadline <= now {
                // Go `exceedCause{cause: exceedCauseTime}.String()`.
                return format!(
                    "ElapsedTime = {}({})",
                    now.to_rfc3339_opts(SecondsFormat::Secs, true),
                    deadline.to_rfc3339_opts(SecondsFormat::Secs, true)
                );
            }
        }
        if let Some(ru) = ru {
            if self.ru_threshold != 0 && self.total_ru(ru) as i64 >= self.ru_threshold {
                // Only build combined details for the diagnostic, after crossing the limit.
                let ru = ru.cloned();
                if let Some(prior) = self.prior_write_ru.get() {
                    ru.merge(prior);
                }
                return format!("RequestUnit = {ru}({})", self.ru_threshold);
            }
        }
        if processed_keys != 0 && self.processed_keys_threshold != 0 && processed_keys >= self.processed_keys_threshold {
            return format!("ProcessedKeys = {processed_keys}({})", self.processed_keys_threshold);
        }
        String::new()
    }

    /// Go `ResetTotalProcessedKeys`.
    pub fn reset_total_processed_keys(&self) {
        self.total_processed_keys.store(0, Ordering::SeqCst);
    }
}

const COP_DEADLINE: &str = "Coprocessor task terminated due to exceeding the deadline";

/// Go `isCopDeadlineError`.
pub(crate) fn is_cop_deadline_error(err: Option<&str>) -> bool {
    err.is_some_and(|err| err.starts_with(COP_DEADLINE))
}

/// Go `req.ResourceControlContext`, created when absent.
pub(crate) fn resource_control_context(req: &mut kvrpcpb::Context) -> &mut kvrpcpb::ResourceControlContext {
    req.resource_control_context.get_or_insert_with(Default::default)
}

impl tidb_kv::RunawayChecker for Checker {
    fn before_executor(&self) -> Result<String, TerrorError> {
        Checker::before_executor(self)
    }

    fn before_cop_request(&self, req: &mut kvrpcpb::Context) -> Result<(), TerrorError> {
        Checker::before_cop_request(self, req)
    }

    fn check_thresholds(&self, ru_detail: Option<&RuDetails>, process_keys: i64, err: Option<&str>) -> Option<TerrorError> {
        Checker::check_thresholds(self, ru_detail, process_keys, err)
    }

    fn reset_total_processed_keys(&self) {
        Checker::reset_total_processed_keys(self);
    }

    fn check_action(&self) -> rmpb::RunawayAction {
        Checker::check_action(self)
    }

    fn check_rule_kill_action(&self) -> (String, bool) {
        Checker::check_rule_kill_action(self)
    }
}

impl tidb_kv::DmlRunawayChecker for Checker {
    fn set_prior_write_ru(&self, ru: &RuDetails) {
        Checker::set_prior_write_ru(self, ru);
    }

    fn new_write_checker(
        self: Arc<Self>,
        ctx: &Arc<tidb_kv::CancelHandle>,
        ru: Arc<RuDetails>,
        cancel: Box<dyn FnOnce() + Send>,
        watch_group: String,
    ) -> Arc<dyn tidb_kv::WriteRunawayChecker> {
        Arc::new(crate::WriteChecker::new(self, ctx, ru, Some(cancel), watch_group))
    }
}
