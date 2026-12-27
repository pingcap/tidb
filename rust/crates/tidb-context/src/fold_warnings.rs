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

//! The constant fold's warnings on their way to the statement. Go's
//! `FoldConstant` evaluates with the statement's `BuildContext`, so a fold
//! warning lands in `StmtCtx.warnings` directly; this tier folds against a
//! sessionless context and hands the warnings over through this per-thread
//! buffer, which the statement drains (`StmtContext::drain_fold_warnings`).

use std::sync::atomic::{AtomicUsize, Ordering};

tidb_goruntime::goroutine_local! {
    /// Warnings the constant-fold evaluation raised, stashed for the caller
    /// that owns the statement's warning buffer. The fold evaluates
    /// column-free expressions against a sessionless context whose
    /// `append_warning` would otherwise drop go's per-statement warnings
    /// (`ADDDATE('abc', INTERVAL 1 DAY)` warns `Incorrect datetime value:
    /// 'abc'` on an empty table).
    static FOLD_WARNINGS: std::cell::RefCell<Vec<crate::SqlWarn>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Records one fold-time warning into this thread's stash.
pub fn record_fold_warning(code: u16, message: &str) {
    record_fold_sql_warn(crate::SqlWarn::with_code(
        crate::WarningLevel::Warning,
        code,
        message,
    ));
}

/// Records one fold-time warning, error and all, into this thread's stash.
pub fn record_fold_sql_warn(warning: crate::SqlWarn) {
    FOLD_WARNINGS.with(|warnings| warnings.borrow_mut().push(warning));
    PENDING.fetch_add(1, Ordering::Relaxed);
}

/// Records the warning of `error`, which keeps its identity.
pub fn record_fold_error(error: tidb_mysql::errors::SqlError) {
    record_fold_sql_warn(crate::SqlWarn::from_error(
        crate::WarningLevel::Warning,
        error.code,
        error.message,
        error.identity,
    ));
}

/// The warnings stashed on every goroutine together: never zero while any
/// goroutine holds one (each adds its own before and removes its own after),
/// so a zero read lets a statement with nothing stashed -- every cached
/// execution -- skip the goroutine-local lookup. A goroutine that ends with
/// warnings stashed leaves the count high, which only costs the lookup.
static PENDING: AtomicUsize = AtomicUsize::new(0);

fn none_pending() -> bool {
    PENDING.load(Ordering::Relaxed) == 0
}

/// The current stash depth, so a failed fold attempt can roll its own
/// diagnostics back ([`truncate_fold_warnings`]).
#[must_use]
pub fn fold_warnings_len() -> usize {
    if none_pending() {
        return 0;
    }
    FOLD_WARNINGS.with(|warnings| warnings.borrow().len())
}

/// Rolls the stash back to `len`: a fold attempt whose evaluation FAILED
/// must leave no diagnostics behind -- go's foldConstant keeps the original
/// expression and the EXECUTION re-evaluates it, re-emitting each warning
/// exactly once. Keeping the failed attempt's warnings multiplied every
/// statement-error warning (fold + scalar exec + chunk exec).
pub fn truncate_fold_warnings(len: usize) {
    if none_pending() {
        return;
    }
    FOLD_WARNINGS.with(|warnings| {
        let mut warnings = warnings.borrow_mut();
        PENDING.fetch_sub(warnings.len().saturating_sub(len), Ordering::Relaxed);
        warnings.truncate(len);
    });
}

/// Drains this thread's fold warnings. The statement driver calls this right
/// after planning, forwarding the pairs into the statement's warning buffer
/// so `SHOW WARNINGS` and the OK packet's count see them.
#[must_use]
pub fn take_fold_warnings() -> Vec<crate::SqlWarn> {
    if none_pending() {
        return Vec::new();
    }
    let taken = FOLD_WARNINGS.with(std::cell::RefCell::take);
    PENDING.fetch_sub(taken.len(), Ordering::Relaxed);
    taken
}

/// A stash of its own for work inside a statement that has a statement
/// context of its own in Go, or whose warnings Go does not report: restricted
/// SQL run while the outer statement plans, a PREPARE's plan, a view's body
/// built for its columns. The outer statement's warnings are set aside while
/// this value lives; dropping it discards what the inner work left and puts
/// them back.
#[must_use]
pub struct OwnFoldWarnings(Vec<crate::SqlWarn>);

impl OwnFoldWarnings {
    /// Sets the outer statement's warnings aside.
    pub fn new() -> Self {
        Self(take_fold_warnings())
    }
}

impl Default for OwnFoldWarnings {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for OwnFoldWarnings {
    fn drop(&mut self) {
        restore_fold_warnings(std::mem::take(&mut self.0));
    }
}

/// Replaces this thread's stash with `saved`.
fn restore_fold_warnings(saved: Vec<crate::SqlWarn>) {
    if saved.is_empty() && none_pending() {
        return;
    }
    let added = saved.len();
    let removed = FOLD_WARNINGS.with(|warnings| std::mem::replace(&mut *warnings.borrow_mut(), saved).len());
    // Add before removing: the count never drops below what is stashed.
    PENDING.fetch_add(added, Ordering::Relaxed);
    PENDING.fetch_sub(removed, Ordering::Relaxed);
}
