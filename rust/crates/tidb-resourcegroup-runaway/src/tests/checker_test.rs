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

//! Go `checker_test.go`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::DateTime;
use tidb_kv::{RunawayChecker as _, WriteRunawayChecker as _};
use tikv_client::{CommitCost, RuDetails};

use super::*;

const COP_DEADLINE: &str = "Coprocessor task terminated due to exceeding the deadline";

/// A checker of group `source` with `settings`, over a manager that knows the
/// groups `source` and `default`.
fn new_checker(settings: Option<rmpb::RunawaySettings>, start: DateTime<Local>) -> (Checker, Arc<FakeGroups>) {
    let groups = Arc::new(FakeGroups::default());
    groups.put("source", settings.clone());
    groups.put("default", None);
    let (manager, _) = manager(Arc::clone(&groups));
    (Checker::new(manager, "source", settings, "insert into t values (1)", "digest", "plan", start), groups)
}

fn rule(action: rmpb::RunawayAction, rule: rmpb::RunawayRule) -> rmpb::RunawaySettings {
    rmpb::RunawaySettings { rule: Some(rule), action: action as i32, ..Default::default() }
}

fn checker_with_keys(action: rmpb::RunawayAction, target: &str) -> (Checker, Arc<FakeGroups>) {
    let mut settings = rule(action, rmpb::RunawayRule { processed_keys: 100, ..Default::default() });
    settings.switch_group_name = target.to_owned();
    new_checker(Some(settings), Local::now())
}

fn write_checker(checker: Arc<Checker>, ru: RuDetails, cancel: Option<Box<dyn FnOnce() + Send>>) -> WriteChecker {
    WriteChecker::new(checker, &Arc::default(), Arc::new(ru), cancel, String::new())
}

fn provider(w: &Arc<WriteChecker>) -> tikv_client::ResourceControlContextProvider {
    let w = Arc::clone(w);
    tikv_client::ResourceControlContextProvider::new(move || w.snapshot())
}

/// Go `TestNewChecker`.
#[test]
fn new_checker_takes_the_rules_thresholds() {
    let start = Local::now();
    let (c, _) = new_checker(None, start);
    assert_eq!((c.deadline, c.ru_threshold, c.processed_keys_threshold), (None, 0, 0));
    let thresholds = rmpb::RunawayRule { exec_elapsed_time_ms: 5000, request_unit: 1000, processed_keys: 500 };
    let (c, _) = new_checker(Some(rule(rmpb::RunawayAction::NoneAction, thresholds)), start);
    assert_eq!(c.deadline, Some(start + chrono::Duration::seconds(5)));
    assert_eq!((c.ru_threshold, c.processed_keys_threshold), (1000, 500));
    let (c, _) = checker_with_keys(rmpb::RunawayAction::NoneAction, "");
    assert_eq!((c.deadline, c.processed_keys_threshold), (None, 100));
}

/// Go `TestExceedsThresholds`.
#[test]
fn exceeds_thresholds() {
    let now = Local::now();
    let (mut c, _) = new_checker(None, now);
    assert_eq!(c.exceeds_thresholds(Some(now), None, 0), "");
    c.deadline = Some(now + chrono::Duration::hours(1));
    assert_eq!(c.exceeds_thresholds(Some(now), None, 0), "");
    c.processed_keys_threshold = 100;
    assert_eq!(c.exceeds_thresholds(Some(now), None, 50), "");
    assert_eq!(c.exceeds_thresholds(Some(now), None, 100), "ProcessedKeys = 100(100)");
    c.deadline = Some(now - chrono::Duration::seconds(1));
    let cause = c.exceeds_thresholds(Some(now), None, 200);
    assert!(cause.starts_with("ElapsedTime = ") && !cause.contains("ProcessedKeys"), "{cause}");
}

/// Go `TestCheckerCheckAction`.
#[test]
fn check_action_prefers_the_watch() {
    let (c, _) = checker_with_keys(rmpb::RunawayAction::Kill, "");
    assert_eq!(c.check_action(), rmpb::RunawayAction::NoneAction);
    c.marked_by_identify_in_runaway_settings.store(true, Ordering::SeqCst);
    assert_eq!(c.check_action(), rmpb::RunawayAction::Kill);
    c.mark_runaway_by_query_watch_rule(rmpb::RunawayAction::CoolDown, "", "");
    assert_eq!(c.check_action(), rmpb::RunawayAction::CoolDown);
}

/// Go `TestGetSettingConvictIdentifier`.
#[test]
fn the_convict_is_the_watch_types() {
    let (mut c, _) = new_checker(None, Local::now());
    assert_eq!(c.get_setting_convict_identifier(), "");
    c.settings = Some(rmpb::RunawaySettings::default());
    assert_eq!(c.get_setting_convict_identifier(), "");
    for (watch, convict) in [
        (rmpb::RunawayWatchType::Plan, "plan"),
        (rmpb::RunawayWatchType::Similar, "digest"),
        (rmpb::RunawayWatchType::Exact, "insert into t values (1)"),
    ] {
        c.settings.as_mut().unwrap().watch = Some(rmpb::RunawayWatch { r#type: watch as i32, ..Default::default() });
        assert_eq!(c.get_setting_convict_identifier(), convict);
    }
}

/// Go `TestCheckThresholds`.
#[test]
fn check_thresholds() {
    let (c, _) = checker_with_keys(rmpb::RunawayAction::Kill, "");
    assert!(c.check_thresholds(None, 50, None).is_none());
    assert!(!c.is_marked_by_identify_in_runaway_settings());
    assert!(c.check_thresholds(None, 200, None).is_some());
    assert!(c.is_marked_by_identify_in_runaway_settings());
    assert_eq!(c.manager.take_runaway_queries().len(), 1);

    let (c, _) = checker_with_keys(rmpb::RunawayAction::CoolDown, "");
    assert!(c.check_thresholds(None, 200, None).is_none());
    assert!(c.is_marked_by_identify_in_runaway_settings());
    assert_eq!(c.manager.take_runaway_queries().len(), 1);
}

/// Go `TestCheckThresholds/WriteProcessedKeysAcrossReaders`.
#[test]
fn write_processed_keys_across_readers() {
    let (c, _) = checker_with_keys(rmpb::RunawayAction::Kill, "");
    let w = write_checker(Arc::new(c), RuDetails::new(), None);
    assert!(w.check_thresholds(None, 60, None).is_none());
    // The first coprocessor iterator finishes before the second starts.
    w.reset_total_processed_keys();
    let error = w.check_thresholds(None, 60, None).expect("the readers share the limit").to_string();
    assert!(error.contains("[executor:8253]") && error.contains("ProcessedKeys = 120(100)"), "{error}");
}

/// Go `TestCheckThresholds/CopSwitchGroup`.
#[test]
fn a_switch_target_is_looked_up_once() {
    for (target, want) in [("missing", "source"), ("default", "default")] {
        let (c, groups) = checker_with_keys(rmpb::RunawayAction::SwitchGroup, target);
        let check_request = |want: &str| {
            let mut req = tidb_proto::kvrpcpb::Context::default();
            req.resource_control_context.get_or_insert_with(Default::default).resource_group_name = "source".to_owned();
            c.before_cop_request(&mut req).unwrap();
            assert_eq!(req.resource_control_context.unwrap().resource_group_name, want);
        };
        check_request("source");
        assert!(c.check_thresholds(None, 200, None).is_none());
        assert_eq!(groups.1.load(Ordering::SeqCst), 0);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| check_request(want));
            }
        });
        assert_eq!(groups.1.load(Ordering::SeqCst), 1, "{target}");
    }
}

/// Go `TestCheckThresholds/MissingSwitchTargetPreservesCooldownWatch`.
#[test]
fn a_missing_switch_target_preserves_a_cooldown_watch() {
    let (c, groups) = checker_with_keys(rmpb::RunawayAction::SwitchGroup, "missing");
    c.mark_runaway_by_query_watch_rule(rmpb::RunawayAction::CoolDown, "", "");
    let w = Arc::new(write_checker(Arc::new(c), RuDetails::new(), None));
    let lookups = || groups.1.load(Ordering::SeqCst);
    assert_eq!(provider(&w).context("source").resource_group_name, "source");
    assert!(w.check_thresholds(None, 200, None).is_none());
    assert_eq!(lookups(), 0);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                let context = provider(&w).context("source");
                assert_eq!((context.resource_group_name.as_str(), context.override_priority), ("source", 1));
            });
        }
    });
    assert_eq!(lookups(), 1);
    // The watch match and the threshold crossing.
    assert_eq!(w.checker.manager.take_runaway_queries().len(), 2);
    w.finish();
    let retry = w.replay(&Arc::default(), Box::new(|| {}));
    retry.snapshot();
    assert_eq!(lookups(), 1);
}

/// Go `TestCheckRuleKillAction`.
#[test]
fn check_rule_kill_action() {
    let late = |action| {
        let elapsed = rmpb::RunawayRule { exec_elapsed_time_ms: 1, ..Default::default() };
        new_checker(Some(rule(action, elapsed)), Local::now() - chrono::Duration::seconds(1)).0
    };
    assert_eq!(new_checker(None, Local::now()).0.check_rule_kill_action(), (String::new(), false));
    let killed = late(rmpb::RunawayAction::Kill);
    let (cause, kill) = killed.check_rule_kill_action();
    assert!(cause.contains("ElapsedTime") && kill, "{cause}");
    // Already marked.
    assert_eq!(killed.check_rule_kill_action(), (String::new(), false));
    let (cause, kill) = late(rmpb::RunawayAction::CoolDown).check_rule_kill_action();
    assert!(cause.contains("ElapsedTime") && !kill, "{cause}");
    let far = rmpb::RunawayRule { exec_elapsed_time_ms: 99_999_999, ..Default::default() };
    let (c, _) = new_checker(Some(rule(rmpb::RunawayAction::Kill, far)), Local::now());
    assert_eq!(c.check_rule_kill_action(), (String::new(), false));
}

/// Go `TestWriteRunawayCommitAdmission`'s `makeChecker`: 70 of 100 request
/// units are spent, and a commit costs one per written byte.
fn admission_checker(
    action: rmpb::RunawayAction,
    cancel: Option<Box<dyn FnOnce() + Send>>,
    change: impl FnOnce(&mut Checker),
) -> Arc<WriteChecker> {
    let mut settings = rule(action, rmpb::RunawayRule { request_unit: 100, ..Default::default() });
    if action == rmpb::RunawayAction::SwitchGroup {
        settings.switch_group_name = "default".to_owned();
    }
    let (mut c, _) = new_checker(Some(settings), Local::now());
    change(&mut c);
    let mut w = write_checker(Arc::new(c), RuDetails::new_with(10.0, 60.0, Duration::ZERO), cancel);
    let mut cfg = tikv_client::pd_resource_group::controller::default_ru_config();
    (cfg.write_bytes_cost, cfg.write_base_cost, cfg.write_per_batch_base_cost) = (1.0, 0.0, 0.0);
    w.cfg = Some(Arc::new(cfg));
    Arc::new(w)
}

fn cost(bytes: f64) -> CommitCost {
    CommitCost { weighted_write_requests: 1.0, weighted_write_bytes: bytes }
}

fn write_ru(w: &WriteChecker, w_r_u: f64) {
    let consumption = rmpb::Consumption { w_r_u, ..Default::default() };
    w.ru_details.update(&consumption, Duration::ZERO);
}

/// Go `TestWriteRunawayCommitAdmission`'s size cases.
#[test]
fn an_estimated_commit_over_the_limit_is_refused() {
    for (size, refused) in [(29.0, false), (30.0, true), (31.0, true)] {
        let w = admission_checker(rmpb::RunawayAction::Kill, None, |_| {});
        let result = w.before_commit(cost(size)).map_err(|error| error.to_string());
        assert_eq!(result.is_err(), refused, "{size}: {result:?}");
        if let Err(error) = result {
            assert!(
                error.contains(&format!("Projected RU = 70.00 actual + {size:.2} estimated commit WRU (limit 100)")),
                "{error}"
            );
        }
        assert_eq!(w.ru_details.write_ru(), 60.0);
    }
}

/// Go `prior write RU survives transaction replay`.
#[test]
fn prior_write_ru_survives_transaction_replay() {
    let w = admission_checker(rmpb::RunawayAction::Kill, None, |_| {});
    w.checker.set_prior_write_ru(&RuDetails::new_with(20.0, 9.0, Duration::from_secs(1)));
    // 29 prior + 70 current.
    assert!(w.check_thresholds(None, 0, None).is_none());
    w.finish();
    let replay = w.replay(&Arc::default(), Box::new(|| {}));
    w.ru_details.update(&rmpb::Consumption { r_r_u: 1.0, ..Default::default() }, Duration::ZERO);
    let error = replay.check_thresholds(None, 0, None).expect("the limit is reached").to_string();
    assert!(error.contains(&RuDetails::new_with(31.0, 69.0, Duration::from_secs(1)).to_string()), "{error}");
    assert_eq!(w.ru_details.to_string(), RuDetails::new_with(11.0, 60.0, Duration::ZERO).to_string());
}

/// Go `cop deadline during write execution`.
#[test]
fn a_cop_deadline_during_write_execution() {
    let within = |seconds| {
        move |c: &mut Checker| c.deadline = Some(Local::now() + chrono::Duration::seconds(seconds))
    };
    let w = admission_checker(rmpb::RunawayAction::Kill, None, within(5));
    let mut req = tidb_proto::kvrpcpb::Context::default();
    w.before_cop_request(&mut req).unwrap();
    assert!((1..=5000).contains(&req.max_execution_duration_ms), "{}", req.max_execution_duration_ms);
    req.max_execution_duration_ms = 100;
    w.before_cop_request(&mut req).unwrap();
    assert_eq!(req.max_execution_duration_ms, 100);
    assert!(w.check_thresholds(None, 0, Some(COP_DEADLINE)).is_none());

    let w = admission_checker(rmpb::RunawayAction::Kill, None, within(-1));
    let error = w.check_thresholds(None, 0, Some(COP_DEADLINE)).expect("the deadline passed").to_string();
    assert!(error.contains("[executor:8253]"), "{error}");
    assert!(w.check_thresholds(None, 0, Some("storage error")).is_none());

    // A protected commit's requests take no deadline: one that ran out after
    // the admission is not applied either.
    let w = admission_checker(rmpb::RunawayAction::Kill, None, within(5));
    w.before_commit(CommitCost::default()).unwrap();
    let mut req = tidb_proto::kvrpcpb::Context::default();
    w.before_cop_request(&mut req).unwrap();
    assert_eq!(req.max_execution_duration_ms, 0);
}

/// A plain checker keeps a tighter request limit too, and an exceeded
/// deadline sets none.
#[test]
fn a_kill_deadline_keeps_a_tighter_request_limit() {
    let elapsed = rmpb::RunawayRule { exec_elapsed_time_ms: 5000, ..Default::default() };
    let (c, _) = new_checker(Some(rule(rmpb::RunawayAction::Kill, elapsed)), Local::now());
    let mut req = tidb_proto::kvrpcpb::Context { max_execution_duration_ms: 100, ..Default::default() };
    c.before_cop_request(&mut req).unwrap();
    assert_eq!(req.max_execution_duration_ms, 100);
    c.set_cop_deadline(&mut req, Local::now() + chrono::Duration::seconds(6));
    assert_eq!(req.max_execution_duration_ms, 100);
}

/// Go `dry run watch with a kill rule`.
#[test]
fn a_dry_run_watch_keeps_the_kill_rule() {
    let w = admission_checker(rmpb::RunawayAction::Kill, None, |c| {
        c.mark_runaway_by_query_watch_rule(rmpb::RunawayAction::DryRun, "", "");
    });
    assert!(w.needs_commit_estimate());
    let error = w.before_commit(cost(30.0)).unwrap_err().to_string();
    assert!(error.contains("estimated commit WRU"), "{error}");
}

/// Go `cancellation stays armed during commit preparation`.
#[test]
fn cancellation_stays_armed_during_commit_preparation() {
    for protected in [false, true] {
        let w = admission_checker(rmpb::RunawayAction::Kill, Some(Box::new(|| {})), |_| {});
        if protected {
            w.before_commit(CommitCost::default()).unwrap();
        }
        write_ru(&w, 31.0);
        w.check_rule_kill_action();
        assert_eq!(w.execution().is_cancelled(), !protected);
        w.finish();
    }
}

/// Go `normalized write sample with an exact rule`.
#[test]
fn a_normalized_write_sample_with_an_exact_rule() {
    let w = admission_checker(rmpb::RunawayAction::DryRun, None, |c| {
        c.settings.as_mut().unwrap().watch =
            Some(rmpb::RunawayWatch { r#type: rmpb::RunawayWatchType::Exact as i32, ..Default::default() });
        c.sample_sql = Some("insert into t values ( ? )".to_owned());
    });
    w.checker.mark_runaway_by_query_watch_rule(rmpb::RunawayAction::DryRun, "", "");
    assert_eq!(w.checker.manager.take_runaway_queries()[0].sample_text, "insert into t values ( ? )");
    assert_eq!(w.checker.get_setting_convict_identifier(), "insert into t values (1)");
}

/// Go's loop over the actions that only change the later batches.
#[test]
fn an_action_changes_the_batches_after_the_admission() {
    for action in [rmpb::RunawayAction::SwitchGroup, rmpb::RunawayAction::CoolDown, rmpb::RunawayAction::DryRun] {
        let w = admission_checker(action, None, |_| {});
        let old = provider(&w).context("source");
        w.before_commit(CommitCost::default()).unwrap();
        write_ru(&w, 30.0);
        let current = provider(&w).context("source");
        assert_eq!((old.resource_group_name.as_str(), old.override_priority), ("source", 0));
        let want = match action {
            rmpb::RunawayAction::SwitchGroup => ("default", 0),
            rmpb::RunawayAction::CoolDown => ("source", 1),
            _ => ("source", 0),
        };
        assert_eq!((current.resource_group_name.as_str(), current.override_priority), want, "{action:?}");
        w.finish();
        assert_eq!(w.checker.manager.take_runaway_queries().len(), 1);
    }
}

/// Go: the queued background check on either side of the commit boundary.
#[test]
fn a_background_kill_never_crosses_the_admission() {
    let signals = Arc::new(AtomicUsize::new(0));
    let counting = |signals: &Arc<AtomicUsize>| -> Option<Box<dyn FnOnce() + Send>> {
        let signals = Arc::clone(signals);
        Some(Box::new(move || {
            signals.fetch_add(1, Ordering::SeqCst);
        }))
    };
    for commit_first in [false, true] {
        signals.store(0, Ordering::SeqCst);
        let w = admission_checker(rmpb::RunawayAction::Kill, counting(&signals), |_| {});
        if commit_first {
            w.before_commit(CommitCost::default()).unwrap();
        }
        write_ru(&w, 30.0);
        assert_eq!(w.check_rule_kill_action(), (String::new(), false));
        assert_eq!(signals.load(Ordering::SeqCst), usize::from(!commit_first));
        assert_eq!(w.before_commit(CommitCost::default()).is_ok(), commit_first);
    }
    for _ in 0..30 {
        signals.store(0, Ordering::SeqCst);
        let w = admission_checker(rmpb::RunawayAction::Kill, counting(&signals), |_| {});
        let admitted = std::thread::scope(|scope| {
            scope.spawn(|| {
                write_ru(&w, 30.0);
                w.check_rule_kill_action();
            });
            w.before_commit(CommitCost::default()).is_ok()
        });
        assert_eq!(signals.load(Ordering::SeqCst), usize::from(!admitted));
    }
}

/// Go `oversized exact watch`.
#[test]
fn an_oversized_exact_watch_is_not_truncated() {
    const LIMIT: usize = (1 << 16) - 1;
    let prefix = "a".repeat(LIMIT - 1);
    let sql = format!("{prefix}\u{754c}");
    let w = admission_checker(rmpb::RunawayAction::DryRun, None, |c| {
        c.settings.as_mut().unwrap().watch =
            Some(rmpb::RunawayWatch { r#type: rmpb::RunawayWatchType::Exact as i32, ..Default::default() });
        c.original_sql.clone_from(&sql);
    });
    write_ru(&w, 31.0);
    w.finish();
    assert_eq!(w.checker.manager.take_runaway_queries()[0].sample_text, prefix);
    let watch = QuarantineRecord { watch_text: sql, ..QuarantineRecord::default() };
    assert_eq!(w.checker.manager.add_runaway_watch(&watch).unwrap_err(), "watch text exceeds the 65535-byte limit");
}
