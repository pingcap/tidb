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

//! Go `SessionVars.RecordRelevantOptVarsAndFixes`, `RelevantOptVars` and
//! `RelevantOptFixes` with `ResetRelevantOptVarsAndFixes`,
//! `RecordRelevantOptVar` and `RecordRelevantOptFix`: while a statement is
//! optimized for `EXPLAIN EXPLORE`'s plan generation or for `EXPLAIN
//! FORMAT='vars'`, every optimizer variable and fix control the optimizer
//! consults is recorded.
//!
//! Go's planner reaches them through `sctx.GetSessionVars()` wherever it
//! reads the variable; this planner receives the variables' values as plain
//! data, so the record is kept for the planning thread: [`record_scope`]
//! starts it (Go `ResetRelevantOptVarsAndFixes(true)`) and its guard ends it
//! (`ResetRelevantOptVarsAndFixes(false)`). Optimization runs on the calling
//! thread, as Go's does on the session's goroutine.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

/// What a statement's optimization consulted, in Go's sorted order.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RelevantOpts {
    /// Go `RelevantOptVars`.
    pub vars: BTreeSet<String>,
    /// Go `RelevantOptFixes`: each fix with the defaults it was read with. A
    /// fix control has no registered default, and two places may read one
    /// with different defaults.
    pub fixes: BTreeMap<u64, BTreeSet<&'static str>>,
}

tidb_goruntime::goroutine_local! {
    static RECORDING: RefCell<Option<RelevantOpts>> = const { RefCell::new(None) };
}

/// The recording [`record_scope`] started; dropping it stops recording.
pub struct RecordScope {
    previous: Option<RelevantOpts>,
}

impl RecordScope {
    /// What was recorded so far.
    #[must_use]
    pub fn recorded(&self) -> RelevantOpts {
        RECORDING.with(|recording| recording.borrow().clone().unwrap_or_default())
    }
}

impl Drop for RecordScope {
    fn drop(&mut self) {
        RECORDING.with(|recording| *recording.borrow_mut() = self.previous.take());
    }
}

/// Go `ResetRelevantOptVarsAndFixes(true)`: records from now until the
/// returned scope is dropped (`ResetRelevantOptVarsAndFixes(false)`).
#[must_use]
pub fn record_scope() -> RecordScope {
    RecordScope {
        previous: RECORDING.with(|recording| recording.borrow_mut().replace(RelevantOpts::default())),
    }
}

/// Go `SessionVars.RecordRelevantOptVar`.
pub fn record_relevant_opt_var(var_name: &str) {
    RECORDING.with(|recording| {
        if let Some(recorded) = recording.borrow_mut().as_mut() {
            recorded.vars.insert(var_name.to_owned());
        }
    });
}

/// Go `SessionVars.RecordRelevantOptFix`: `default` is what the caller uses
/// when the fix is not set in `tidb_opt_fix_control`.
pub fn record_relevant_opt_fix(fix_id: u64, default: &'static str) {
    RECORDING.with(|recording| {
        if let Some(recorded) = recording.borrow_mut().as_mut() {
            recorded.fixes.entry(fix_id).or_default().insert(default);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_only_inside_a_scope() {
        record_relevant_opt_var("outside");
        let scope = record_scope();
        record_relevant_opt_var("tidb_opt_b");
        record_relevant_opt_var("tidb_opt_a");
        record_relevant_opt_var("tidb_opt_a");
        record_relevant_opt_fix(52869, "ON");
        record_relevant_opt_fix(44855, "ON");
        record_relevant_opt_fix(44855, "OFF");
        record_relevant_opt_fix(44855, "ON");
        assert_eq!(
            scope.recorded(),
            RelevantOpts {
                vars: ["tidb_opt_a".to_owned(), "tidb_opt_b".to_owned()].into(),
                fixes: [(44855, ["OFF", "ON"].into()), (52869, ["ON"].into())].into(),
            }
        );
        drop(scope);
        record_relevant_opt_var("after");
        assert_eq!(record_scope().recorded(), RelevantOpts::default());
    }
}
