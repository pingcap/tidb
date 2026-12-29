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

//! Go `pkg/planner/core/calc_found_rows.go`: where `SQL_CALC_FOUND_ROWS` is
//! allowed, which SELECT shapes have a native count plan, and the
//! `tidb_enable_noop_functions` fallback for the others. The count plan
//! itself is [`crate::plan_builder::PlanBuilder::build_select_with_found_rows`].

use std::any::Any;

use tidb_ast::{
    AdminStmt, DdlStmt, DmlStmt, Expr, OrderItem, PlanReplayerStmt, PlanReplayerTarget,
    QueryStmt, SelectStmt, SetOprStmt, SetOprTermBody, Stmt, Visitable, Visitor,
};
use tidb_planner_core_base::PlanError;
use tidb_variable::set_hooks::NoopFuncsMode;

/// What Go `handleUnsupportedCalcFoundRows` did with a valid
/// `SQL_CALC_FOUND_ROWS` placement that has no native count plan.
pub(crate) enum UnsupportedCalcFoundRows {
    /// `ON` / `WARN`: `IgnoreCalcFoundRows`, with `WARN`'s noop warning.
    Ignore(Option<PlanError>),
}

/// Go `handleUnsupportedCalcFoundRows`: applies `tidb_enable_noop_functions`
/// when a valid placement has no native count plan. The caller sets
/// `IgnoreCalcFoundRows` and records the warning at most once per statement
/// (planning can preprocess or revalidate the same statement more than once).
///
/// # Errors
///
/// `err` itself under `OFF`.
pub(crate) fn handle_unsupported_calc_found_rows(
    mode: NoopFuncsMode,
    err: PlanError,
) -> Result<UnsupportedCalcFoundRows, PlanError> {
    match mode {
        NoopFuncsMode::On => Ok(UnsupportedCalcFoundRows::Ignore(None)),
        NoopFuncsMode::Warn => Ok(UnsupportedCalcFoundRows::Ignore(Some(PlanError::from(
            tidb_expr::expression_errors::ERR_FUNCTIONS_NOOP_IMPL
                .fast_gen_by_args(&["SQL_CALC_FOUND_ROWS".into()]),
        )))),
        NoopFuncsMode::Off => Err(err),
    }
}

/// The refusal of syntax the planner has no plan for (MySQL 1235).
pub(crate) fn not_supported_yet(reason: &str) -> PlanError {
    PlanError::from(tidb_plannererrors::ERR_NOT_SUPPORTED_YET.gen_with_stack_by_args(&[reason.into()]))
}

fn cant_use_option_here() -> PlanError {
    PlanError::from(
        tidb_plannererrors::ERR_CANT_USE_OPTION_HERE.gen_with_stack_by_args(&["SQL_CALC_FOUND_ROWS".into()]),
    )
}

/// Go `newFoundRowsPreprocessor`'s two answers: the SELECT where the
/// modifier is allowed (by address, as Go compares nodes), and why that
/// placement has no native count plan.
#[derive(Default)]
pub(crate) struct FoundRowsPlacement {
    /// Go `allowedSelect`.
    pub(crate) allowed_select: Option<*const SelectStmt>,
    /// Go `unsupportedReason`.
    pub(crate) unsupported_reason: Option<&'static str>,
}

impl FoundRowsPlacement {
    /// Go `newFoundRowsPreprocessor(node, p)`.
    pub(crate) fn new(stmt: &Stmt) -> Self {
        let mut query = stmt;
        if let Stmt::Admin(admin) = stmt {
            if let AdminStmt::Explain(explain) = &**admin {
                if let Some(inner) = explain.statement() {
                    query = inner;
                }
            }
        }
        let allowed_select = find_sql_calc_found_rows_allowed_select(query).map(std::ptr::from_ref);
        let top_level = match query {
            Stmt::Query(q) => match &**q {
                QueryStmt::Select(select) => Some(std::ptr::from_ref::<SelectStmt>(select)),
                QueryStmt::SetOpr(_) => None,
            },
            _ => None,
        };
        let unsupported_reason = (allowed_select != top_level || top_level.is_none()).then(|| {
            if matches!(query, Stmt::Query(q) if matches!(&**q, QueryStmt::SetOpr(_))) {
                "SQL_CALC_FOUND_ROWS with set operations"
            } else {
                "SQL_CALC_FOUND_ROWS outside a top-level SELECT"
            }
        });
        Self {
            allowed_select,
            unsupported_reason,
        }
    }

    /// Go `foundRowsPreprocessor.checkSelect`.
    ///
    /// # Errors
    ///
    /// `ErrCantUseOptionHere` for a misplaced modifier, or the unsupported
    /// shape's error under `tidb_enable_noop_functions = OFF`.
    pub(crate) fn check_select(
        &self,
        mode: impl FnOnce() -> NoopFuncsMode,
        stmt: &SelectStmt,
    ) -> Result<Option<UnsupportedCalcFoundRows>, PlanError> {
        // TABLE and VALUES also use SelectStmt, but never carry the modifier.
        if !stmt.calc_found_rows {
            return Ok(None);
        }
        if self.allowed_select != Some(std::ptr::from_ref(stmt)) {
            return Err(cant_use_option_here());
        }
        if let Some(reason) = self.unsupported_reason {
            return handle_unsupported_calc_found_rows(mode(), not_supported_yet(reason)).map(Some);
        }
        check_found_rows_select(mode(), stmt)
    }
}

/// Go `findSQLCalcFoundRowsAllowedSelect`: the SELECT where the modifier is
/// allowed, including statements whose counting semantics are not yet
/// supported.
fn find_sql_calc_found_rows_allowed_select(stmt: &Stmt) -> Option<&SelectStmt> {
    fn query(q: &QueryStmt) -> Option<&SelectStmt> {
        match q {
            QueryStmt::Select(select) => Some(select),
            QueryStmt::SetOpr(set_opr) => set_opr_first(set_opr),
        }
    }
    fn set_opr_first(set_opr: &SetOprStmt) -> Option<&SelectStmt> {
        match &set_opr.terms.first()?.body {
            SetOprTermBody::Select(select) => Some(select),
            SetOprTermBody::Nested(nested) => set_opr_first(nested),
        }
    }
    match stmt {
        Stmt::Query(q) => query(q),
        Stmt::Admin(admin) => match &**admin {
            AdminStmt::Explain(explain) => find_sql_calc_found_rows_allowed_select(explain.statement()?),
            AdminStmt::Trace(trace) => find_sql_calc_found_rows_allowed_select(&trace.statement),
            AdminStmt::PlanReplayer(replayer) => match &**replayer {
                PlanReplayerStmt::Dump { target, .. } => match &**target {
                    PlanReplayerTarget::Statement(inner) => find_sql_calc_found_rows_allowed_select(inner),
                    _ => None,
                },
                _ => None,
            },
            _ => None,
        },
        Stmt::Dml(dml) => match &**dml {
            DmlStmt::Insert(insert) => insert.source.as_deref().and_then(query),
            _ => None,
        },
        Stmt::Ddl(ddl) => match &**ddl {
            DdlStmt::CreateView(view) => query(&view.query),
            _ => None,
        },
        _ => None,
    }
}

/// Go `checkFoundRowsSelect`.
fn check_found_rows_select(
    mode: NoopFuncsMode,
    stmt: &SelectStmt,
) -> Result<Option<UnsupportedCalcFoundRows>, PlanError> {
    let mut select = stmt.clone();
    let outer = std::ptr::from_ref::<SelectStmt>(&select);
    check_found_rows_ast(mode, &mut select, Some(outer))
}

/// Go `checkFoundRowsView`: an expanded view definition, checked as an
/// inner query.
///
/// # Errors
///
/// A rejected shape's error under `tidb_enable_noop_functions = OFF`.
pub(crate) fn check_found_rows_view(
    mode: NoopFuncsMode,
    view: &QueryStmt,
) -> Result<Option<UnsupportedCalcFoundRows>, PlanError> {
    let mut view = view.clone();
    check_found_rows_ast(mode, &mut view, None)
}

/// Go `checkFoundRowsAST`.
fn check_found_rows_ast<N: Visitable>(
    mode: NoopFuncsMode,
    node: &mut N,
    outer_select: Option<*const SelectStmt>,
) -> Result<Option<UnsupportedCalcFoundRows>, PlanError> {
    let mut checker = FoundRowsChecker {
        outer_select,
        outer_order_by: None,
        depth: 0,
        outer_order: false,
        err: None,
    };
    node.accept(&mut checker);
    match checker.err {
        None => Ok(None),
        Some(Checked::NotSupportedYet(err)) => handle_unsupported_calc_found_rows(mode, err).map(Some),
        Some(Checked::Other(err)) => Err(err),
    }
}

enum Checked {
    NotSupportedYet(PlanError),
    Other(PlanError),
}

/// Go `foundRowsChecker`: rejects unsupported SELECT shapes and known
/// non-repeatable expressions. ORDER BY RAND() is permitted only in the
/// outer query: dropping that ordering from the count does not change which
/// rows are counted.
struct FoundRowsChecker {
    /// Go `outerSelect`: the top-level SELECT carrying SQL_CALC_FOUND_ROWS,
    /// `None` when checking an expanded view body.
    outer_select: Option<*const SelectStmt>,
    /// The outer SELECT's ORDER BY items, by address range (Go compares the
    /// `OrderByClause` node).
    outer_order_by: Option<(usize, usize)>,
    depth: i32,
    outer_order: bool,
    err: Option<Checked>,
}

impl FoundRowsChecker {
    fn in_outer_order_by(&self, item: &OrderItem) -> bool {
        let address = std::ptr::from_ref(item) as usize;
        self.outer_order_by
            .is_some_and(|(start, end)| (start..end).contains(&address))
    }
}

impl Visitor for FoundRowsChecker {
    fn enter(&mut self, node: &mut dyn Any) -> bool {
        if self.err.is_some() {
            return true;
        }
        let mut reason = None;
        if let Some(select) = node.downcast_ref::<SelectStmt>() {
            self.depth += 1;
            let is_outer = self.outer_select == Some(std::ptr::from_ref(select));
            if is_outer {
                let start = select.order_by.as_ptr() as usize;
                self.outer_order_by =
                    Some((start, start + select.order_by.len() * std::mem::size_of::<OrderItem>()));
            }
            if self.outer_select.is_some() && !is_outer && select.calc_found_rows {
                self.err = Some(Checked::Other(cant_use_option_here()));
                return true;
            } else if select.lock.is_some() {
                reason = Some("SQL_CALC_FOUND_ROWS with locking reads");
            } else if select.into_outfile.is_some() {
                reason = Some("SQL_CALC_FOUND_ROWS with SELECT INTO");
            }
        } else if let Some(item) = node.downcast_ref::<OrderItem>() {
            if self.in_outer_order_by(item) {
                self.outer_order = true;
            }
        } else if let Some(expr) = node.downcast_ref::<Expr>() {
            match expr {
                Expr::Window { .. } => reason = Some("SQL_CALC_FOUND_ROWS with window functions"),
                Expr::Assign { .. } => reason = Some("SQL_CALC_FOUND_ROWS with variable assignments"),
                Expr::Func { name, args, .. } => match name.to_ascii_lowercase().as_str() {
                    "rand" => {
                        if !self.outer_order || self.depth != 1 {
                            reason = Some("SQL_CALC_FOUND_ROWS with random expressions outside outer ORDER BY");
                        }
                    }
                    "uuid" | "uuid_v4" | "uuid_v7" | "uuid_short" | "sysdate" | "sleep" | "benchmark"
                    | "get_lock" | "is_free_lock" | "is_used_lock" | "release_lock" | "release_all_locks"
                    | "nextval" | "lastval" | "setval" | "setvar" | "random_bytes" | "embed_text" => {
                        reason = Some("SQL_CALC_FOUND_ROWS with non-repeatable expressions");
                    }
                    "last_insert_id" if !args.is_empty() => {
                        reason = Some("SQL_CALC_FOUND_ROWS with session-state changes");
                    }
                    _ => {}
                },
                _ => {}
            }
        }
        if let Some(reason) = reason {
            self.err = Some(Checked::NotSupportedYet(not_supported_yet(reason)));
        }
        self.err.is_some()
    }

    fn leave(&mut self, node: &mut dyn Any) -> bool {
        if node.is::<SelectStmt>() {
            self.depth -= 1;
        }
        if let Some(item) = node.downcast_ref::<OrderItem>() {
            if self.in_outer_order_by(item) {
                self.outer_order = false;
            }
        }
        self.err.is_none()
    }
}

/// Go `revalidateSQLCalcFoundRows`: re-applies `tidb_enable_noop_functions`
/// for a prepared or cached statement whose AST was preprocessed in an
/// earlier mode. A statement whose own preprocess already fell back this
/// time is not checked again, so its noop warning is recorded once.
///
/// # Errors
///
/// A misplaced modifier, or an unsupported shape's error under
/// `tidb_enable_noop_functions = OFF`.
#[inline(never)]
pub fn revalidate_sql_calc_found_rows(
    stmt: &Stmt,
    ctx: &tidb_sessionctx::StmtContext,
) -> Result<(), PlanError> {
    if ctx.ignore_calc_found_rows() {
        return Ok(());
    }
    let placement = FoundRowsPlacement::new(stmt);
    let Some(allowed) = placement.allowed_select else {
        return Ok(());
    };
    let Some(select) = find_sql_calc_found_rows_allowed_select(stmt) else {
        return Ok(());
    };
    debug_assert!(std::ptr::eq(select, allowed));
    if !select.calc_found_rows {
        return Ok(());
    }
    if let Some(unsupported) = placement.check_select(|| ctx.noop_funcs_mode(), select)? {
        unsupported.apply(ctx);
    }
    Ok(())
}

impl UnsupportedCalcFoundRows {
    /// Ignores the statement's SQL_CALC_FOUND_ROWS, with its warning once.
    pub(crate) fn apply(self, ctx: &tidb_sessionctx::StmtContext) {
        let Self::Ignore(warning) = self;
        ctx.set_ignore_calc_found_rows();
        if let Some(warning) = warning {
            ctx.append_warning_once_parts(
                tidb_expr::expression_errors::ERR_FUNCTIONS_NOOP_IMPL.code().value() as u16,
                warning.message(),
            );
        }
    }
}
