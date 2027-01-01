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

//! Transcreation of Go `pkg/util/memory/action.go`.

use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, LazyLock};

use tidb_goruntime::sync::Mutex;

use tidb_mysql::errors::FormatArg;
use tidb_terror::TerrorError;
use tidb_errno::errcode;

use super::tracker::lock_unpoison;
use super::Tracker;
use tidb_sqlkiller::{KillSignal, SqlKiller};

/// A shared action handle (Go's `ActionOnExceed` interface value).
pub type ArcAction = Arc<dyn ActionOnExceed + Send + Sync>;

/// Default OOM action priorities (Go's iota block).
pub const DEF_PANIC_PRIORITY: i64 = 0;
/// `DefLogPriority`.
pub const DEF_LOG_PRIORITY: i64 = 1;
/// `DefSpillPriority`.
pub const DEF_SPILL_PRIORITY: i64 = 2;
/// `DefCursorFetchSpillPriority`: higher than a normal spill because it can
/// release much more memory later at lower execution cost.
pub const DEF_CURSOR_FETCH_SPILL_PRIORITY: i64 = 3;
/// `DefRateLimitPriority`.
pub const DEF_RATE_LIMIT_PRIORITY: i64 = 4;

/// `errMemExceedThreshold` (Go `action.go`).
static ERR_MEM_EXCEED_THRESHOLD: LazyLock<TerrorError> =
    LazyLock::new(|| tidb_dbterror::CLASS_UTIL.new_std(errcode::ErrMemExceedThreshold));

/// The action taken when memory usage exceeds a quota (Go `ActionOnExceed`).
/// Implementors must be thread-safe.
pub trait ActionOnExceed {
    /// Called when the corresponding tracker exceeds its quota.
    fn action(&self, t: &Arc<Tracker>);
    /// Sets the fallback triggered once this action has already acted.
    fn set_fallback(&self, a: Option<ArcAction>);
    /// Gets the fallback action, skipping finished links (Go `GetFallback`).
    fn get_fallback(&self) -> Option<ArcAction>;
    /// The action's priority.
    fn get_priority(&self) -> i64;
    /// Marks the action finished.
    fn set_finished(&self);
    /// Whether the action is finished.
    fn is_finished(&self) -> bool;
}

/// Go `actionWithPriority`: a transparent action wrapper that changes only
/// the fallback-chain priority.
pub struct ActionWithPriority {
    action: ArcAction,
    priority: i64,
}

impl ActionWithPriority {
    /// Go `NewActionWithPriority`.
    pub fn new(action: ArcAction, priority: i64) -> Self {
        Self { action, priority }
    }
}

impl ActionOnExceed for ActionWithPriority {
    fn action(&self, tracker: &Arc<Tracker>) {
        self.action.action(tracker);
    }

    fn set_fallback(&self, action: Option<ArcAction>) {
        self.action.set_fallback(action);
    }

    fn get_fallback(&self) -> Option<ArcAction> {
        self.action.get_fallback()
    }

    fn get_priority(&self) -> i64 {
        self.priority
    }

    fn set_finished(&self) {
        self.action.set_finished();
    }

    fn is_finished(&self) -> bool {
        self.action.is_finished()
    }
}

/// Manages the fallback chain for every action (Go `BaseOOMAction`).
#[derive(Default)]
pub struct BaseOomAction {
    fallback: Mutex<Option<ArcAction>>,
    finished: AtomicBool,
}

impl BaseOomAction {
    /// Go `SetFallback`.
    pub fn set_fallback(&self, a: Option<ArcAction>) {
        *lock_unpoison(&self.fallback) = a;
    }

    /// Go `SetFinished`.
    pub fn set_finished(&self) {
        self.finished.store(true, SeqCst);
    }

    /// Go `IsFinished`.
    pub fn is_finished(&self) -> bool {
        self.finished.load(SeqCst)
    }

    /// Go `GetFallback`: drops finished links before returning.
    pub fn get_fallback(&self) -> Option<ArcAction> {
        let mut fallback = lock_unpoison(&self.fallback);
        while let Some(a) = fallback.clone() {
            if !a.is_finished() {
                return Some(a);
            }
            *fallback = a.get_fallback();
        }
        None
    }

    /// Go `TriggerFallBackAction`.
    pub fn trigger_fall_back_action(&self, tracker: &Arc<Tracker>) {
        if let Some(fallback) = self.get_fallback() {
            fallback.action(tracker);
        }
    }
}

/// Go `LogOnExceed.SetLogHook`'s and `PanicOnExceed.SetLogHook`'s hook: the
/// domain's `ExpensiveQueryHandle().LogOnQueryExceedMemQuota`, called with the
/// connection ID instead of the action's own log line.
pub type LogHook = Arc<dyn Fn(u64) + Send + Sync>;

/// Logs a warning only once when memory usage exceeds the quota (Go
/// `LogOnExceed`).
#[derive(Default)]
pub struct LogOnExceed {
    base: BaseOomAction,
    /// The connection ID passed to the log hook.
    pub conn_id: u64,
    /// Go `SetLogHook`.
    pub log_hook: Option<LogHook>,
    mutex: Mutex<()>,
    acted: AtomicBool,
}

impl ActionOnExceed for LogOnExceed {
    fn action(&self, t: &Arc<Tracker>) {
        let _guard = lock_unpoison(&self.mutex);
        if !self.acted.swap(true, SeqCst) {
            match &self.log_hook {
                None => tidb_logutil::bg_logger().warn(
                    "memory exceeds quota",
                    &[tidb_logutil::zap_error(mem_exceed_error(t))],
                ),
                Some(hook) => hook(self.conn_id),
            }
        }
    }

    fn set_fallback(&self, a: Option<ArcAction>) {
        self.base.set_fallback(a);
    }
    fn get_fallback(&self) -> Option<ArcAction> {
        self.base.get_fallback()
    }
    fn get_priority(&self) -> i64 {
        DEF_LOG_PRIORITY
    }
    fn set_finished(&self) {
        self.base.set_finished();
    }
    fn is_finished(&self) -> bool {
        self.base.is_finished()
    }
}

/// Kills the statement when memory usage exceeds the quota (Go
/// `PanicOnExceed`). Go panics with the kill error, which the executor's
/// recover turns back into the statement's error; here [`Tracker::consume`]
/// returns it.
pub struct PanicOnExceed {
    base: BaseOomAction,
    /// The query killer receiving `QueryMemoryExceeded`.
    pub killer: Arc<SqlKiller>,
    /// The connection ID passed to the log hook.
    pub conn_id: u64,
    /// Go `SetLogHook`.
    pub log_hook: Option<LogHook>,
    mutex: Mutex<()>,
    acted: AtomicBool,
}

impl PanicOnExceed {
    /// Creates the action around a killer.
    pub fn new(killer: Arc<SqlKiller>, conn_id: u64, log_hook: Option<LogHook>) -> Self {
        PanicOnExceed {
            base: BaseOomAction::default(),
            killer,
            conn_id,
            log_hook,
            mutex: Mutex::new(()),
            acted: AtomicBool::new(false),
        }
    }

    /// Whether a quota was exceeded.
    pub fn acted(&self) -> bool {
        self.acted.load(SeqCst)
    }
}

impl ActionOnExceed for PanicOnExceed {
    fn action(&self, t: &Arc<Tracker>) {
        let _guard = lock_unpoison(&self.mutex);
        if !self.acted() {
            match &self.log_hook {
                None => tidb_logutil::bg_logger().warn(
                    "memory exceeds quota",
                    &[
                        tidb_log::Field::uint("conn", t.session_id()),
                        tidb_logutil::zap_error(mem_exceed_error(t)),
                    ],
                ),
                Some(hook) => hook(self.conn_id),
            }
        }
        self.acted.store(true, SeqCst);
        self.killer.send_kill_signal(KillSignal::QueryMemoryExceeded);
    }

    fn set_fallback(&self, a: Option<ArcAction>) {
        self.base.set_fallback(a);
    }
    fn get_fallback(&self) -> Option<ArcAction> {
        self.base.get_fallback()
    }
    fn get_priority(&self) -> i64 {
        DEF_PANIC_PRIORITY
    }
    fn set_finished(&self) {
        self.base.set_finished();
    }
    fn is_finished(&self) -> bool {
        self.base.is_finished()
    }
}

/// Formats Go's `errMemExceedThreshold.GenWithStackByArgs(label, consumed,
/// limit, tree)`.
pub fn mem_exceed_error(t: &Arc<Tracker>) -> TerrorError {
    let template = ERR_MEM_EXCEED_THRESHOLD.message().to_string();
    ERR_MEM_EXCEED_THRESHOLD.fast_gen(
        &template,
        &[
            FormatArg::from(t.label()),
            FormatArg::from(t.bytes_consumed()),
            FormatArg::from(t.get_bytes_limit()),
            FormatArg::from(t.tree_string().as_str()),
        ],
    )
}

#[cfg(test)]
mod tests {
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    /// Source: `pkg/util/memory/tracker_test.go::TestErrorCode`.
    #[test]
    fn test_error_code() {
        assert_eq!(
            ERR_MEM_EXCEED_THRESHOLD.to_sql_error().code,
            errcode::ErrMemExceedThreshold
        );
    }

    /// Go `LogOnExceed.Action` logs through `logutil.BgLogger()`, which is
    /// `log.L()`: a test that replaces the global logger (`oomtest`'s
    /// `registerHook`: `log.ReplaceGlobals(zap.New(hookCore), props)`) sees
    /// the entry, once.
    #[test]
    fn log_action_logs_through_the_global_logger() {
        let (observer, logs) = tidb_logutil::observer::new(tidb_log::Level::Warn);
        let restore = tidb_log::replace_globals(observer);
        let action = LogOnExceed::default();
        let tracker = Tracker::new(1, 1);
        action.action(&tracker);
        action.action(&tracker);
        restore.restore();
        assert_eq!(logs.filter_message("memory exceeds quota").len(), 1);
    }

    /// Source: `pkg/util/memory/action.go::LogOnExceed.Action` marks `acted`
    /// before invoking the hook and releases its mutex during panic unwind.
    #[test]
    fn log_action_remains_usable_after_hook_panic() {
        let mut action = LogOnExceed::default();
        action.log_hook = Some(Arc::new(|_| panic!("injected log hook panic")));
        let tracker = Tracker::new(1, 1);

        assert!(catch_unwind(AssertUnwindSafe(|| action.action(&tracker))).is_err());
        assert!(catch_unwind(AssertUnwindSafe(|| action.action(&tracker))).is_ok());
    }

    /// Source: `pkg/util/memory/action.go::PanicOnExceed.Action` leaves
    /// `acted` false when its hook panics, unlocks during unwind, and retries
    /// the hook on the next call.
    #[test]
    fn panic_action_retries_after_hook_panic() {
        let calls = Arc::new(AtomicUsize::new(0));
        let hook_calls = Arc::clone(&calls);
        let hook = Arc::new(move |_| {
            if hook_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                panic!("injected log hook panic");
            }
        });
        let action = PanicOnExceed::new(Arc::new(SqlKiller::default()), 1, Some(hook));
        let tracker = Tracker::new(1, 1);

        assert!(catch_unwind(AssertUnwindSafe(|| action.action(&tracker))).is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(!action.acted());
        for _ in 0..2 {
            action.action(&tracker);
            assert_eq!(calls.load(Ordering::SeqCst), 2);
            assert_eq!(action.killer.get_kill_signal(), KillSignal::QueryMemoryExceeded);
        }
    }
}
