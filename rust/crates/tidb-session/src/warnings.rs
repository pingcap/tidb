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

//! The statement warning buffer, which Go keeps in `StmtCtx.warnings` and
//! `SHOW WARNINGS` / `SHOW ERRORS` report.
//!
//! The buffer belongs to the statement before the one running, which is why the
//! statements that REPORT it must be handed the previous statement's entries --
//! see [`reports_warnings`].

use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
use tidb_executor::compiler::PrepareExec;
use std::borrow::Cow;

use tidb_ast::{AdminStmt, Stmt};
use tidb_datatype::Datum;

use crate::{DriverError, Session};

/// A statement warning, Go's `contextutil.SQLWarn`: the level and the error
/// `StmtCtx` keeps, which `SHOW WARNINGS` reports as `Level | Code | Message`.
use tidb_context::SqlWarn;

/// `StmtCtx.warnings[i].Level`: Go's `contextutil.WarnLevelWarning`,
/// `WarnLevelError` and `WarnLevelNote` (`pkg/util/context/warn.go`), reached
/// through `StmtCtx.AppendWarning` / `AppendError` / `AppendNote`.
use tidb_context::WarningLevel;

/// Go `handleQuery`'s `parserWarns`: the parser's warnings of a COM_QUERY
/// text, which its last statement's context gets (`handleStmt` appends them
/// for `lastStmt` only).
#[derive(Debug, Default)]
pub(crate) struct MultiStatements {
    /// How many statements of the text are still to start.
    pub(crate) left: usize,
    /// The parser's warnings of the whole text, then 8130 when
    /// `tidb_multi_statement_mode` warns.
    pub(crate) parse_warnings: Vec<SqlWarn>,
    /// Go `SessionVars.DurationParse`: the one parse all the text's
    /// statements report.
    parse_duration: std::time::Duration,
}

/// Whether the statement reports the warning buffer, and so must be handed the
/// previous statement's entries instead of an empty buffer.
///
/// Go decides this on the parsed node: `ResetContextOfStmt` takes an
/// `ast.StmtNode`, builds a fresh `StatementContext`, and for exactly
/// `ShowWarnings`, `ShowErrors`, and `ShowSessionStates` copies the outgoing
/// context's entries into it (`pkg/executor/select.go`, `case *ast.ShowStmt`).
/// This mirrors that set. `SHOW COUNT(*) WARNINGS` parses to `ShowWarnings`
/// with `CountWarningsOrErrors`, so it needs no separate spelling.
pub(crate) fn reports_warnings(stmt: &Stmt) -> bool {
    let Stmt::Admin(admin) = stmt else {
        return false;
    };
    match &**admin {
        AdminStmt::Show(show) => matches!(
            show.tp,
            tidb_ast::ShowStmtType::Warnings
                | tidb_ast::ShowStmtType::Errors
                | tidb_ast::ShowStmtType::SessionStates
        ),
        _ => false,
    }
}

impl Session {
    /// The one door onto the statement's warning buffer.
    ///
    /// Go has a single sink: every `AppendWarning`/`AppendNote`/`AppendError`
    /// on `StmtCtx` reaches one `StaticWarnHandler`
    /// (`pkg/util/context/warn.go`). Keeping one door here is what lets a rule
    /// that belongs to the buffer -- its retention limit, its ordering --
    /// live in one place rather than at each caller.
    ///
    /// That rule is Go's retention limit: `StaticWarnHandler` stops appending
    /// once the buffer holds `math.MaxUint16` entries,
    /// since the count it publishes is a `uint16`.
    pub(crate) fn append_warning(&mut self, level: WarningLevel, code: u16, message: String) {
        self.append_sql_warning(SqlWarn::with_code(level, code, message));
    }

    /// Go's error door (`driver_tidb.go:376`): a statement's error is also
    /// appended to the warning buffer at `level`, error and all.
    pub(crate) fn append_driver_error(&mut self, level: WarningLevel, error: &DriverError) {
        let reported = error.clone().to_mysql_error();
        self.append_sql_warning(SqlWarn::from_error(
            level,
            reported.code,
            reported.message,
            reported.identity,
        ));
    }

    /// [`Self::append_warning`] of a warning kept with its error.
    pub(crate) fn append_sql_warning(&mut self, warning: SqlWarn) {
        if self.warnings.len() >= u16::MAX as usize {
            return;
        }
        self.warnings.push(warning);
    }

    /// Takes back the `Error` row the statement pipeline filed for a failure
    /// the statement owner then replaced: a lock that failed inside execution
    /// reaches the pipeline as a storage error, while Go's
    /// `handlePessimisticLockError` consumes that error (a retry) or returns
    /// the lock error itself, which `TiDBContext.ExecuteStmt` files once.
    pub fn retract_statement_failure(&mut self, code: u16, message: &str) {
        if let Some(position) = self.warnings.iter().rposition(|warning| {
            warning.warning_level() == WarningLevel::Error
                && warning.code() == code
                && warning.message() == message
        }) {
            self.warnings.remove(position);
        }
    }

    /// Files the error an `IF EXISTS` / `IF NOT EXISTS` clause swallowed as
    /// Go's `Note`.
    ///
    /// Go writes it that way too: `dropTableObject` hands
    /// `StmtCtx.AppendNote` the very `ErrBadTable` it would otherwise have
    /// returned (`pkg/ddl/executor.go`), so the note's code and text are the
    /// suppressed error's, never a second string that can drift from it.
    pub(crate) fn append_suppressed(&mut self, error: DriverError) {
        self.append_driver_error(WarningLevel::Note, &error);
    }

    /// Moves what evaluation recorded into the statement's warning buffer.
    /// Drains a lowering/probe context's warnings into this session's
    /// buffer — the cluster DDL route's half of Go's one warning handler:
    /// Go appends `errCheckConstraintIsOff`-style DDL warnings to the SAME
    /// session `StmtContext` the statement runs under, while this stack
    /// lowers cluster DDL in a context of its own that would otherwise drop
    /// them (the seam gap named at the CHECK arm of `table_info_build`).
    pub fn drain_context_warnings(&mut self, ctx: &tidb_sessionctx::StmtContext) {
        self.drain_eval_warnings(ctx);
    }

    pub(crate) fn drain_eval_warnings(&mut self, ctx: &tidb_sessionctx::StmtContext) {
        // The constant-fold stash travels thread-locally and a RecordSet's
        // finish would otherwise be its only drain -- statements that ERROR
        // before producing one (FORMAT('x', 'y')'s 1582) would leave their
        // fold-time warnings for the NEXT statement's drain to mis-attribute.
        ctx.drain_fold_warnings();
        for warning in ctx.take_warnings() {
            // NOTE: the DDL lowering files LEGITIMATE Error-level rows here
            // (the 1846 algorithm refusal, the 8200 WITHOUT VALIDATION
            // warning -- oracle g-alter) on statements that SUCCEED, so this
            // drain must not blanket-drop Error level. The fatal-eval case
            // (the statement failing WITH the same error: g-group's 3158)
            // dedups at the error door's retain filter instead.
            self.append_sql_warning(warning);
        }
        self.statement_handles.extra_warnings.append(&mut ctx.take_extra_warnings());
    }

    /// What the executor left in its statement's `StmtCtx` (Go
    /// `SetMessage`, `AddAffectedRows`), a failed one's included.
    pub(crate) fn publish_statement_info(&mut self, ctx: &tidb_sessionctx::StmtContext) {
        self.statement_message = ctx.message();
        self.statement_affected_rows = ctx.affected_rows();
    }

    /// What planning for the plan cache warned of, before the execution's own
    /// statement context began.
    pub(crate) fn append_planning_warnings(&mut self, mut planning: tidb_planner::plan_cache::PlanningWarnings) {
        for warning in planning.warnings {
            self.append_sql_warning(warning);
        }
        self.statement_handles.extra_warnings.append(&mut planning.extra_warnings);
    }

    /// Moves the thread's constant-fold stash into the statement warning
    /// list: the error doors' drain (a statement that fails before producing
    /// a record set reports its fold-time warnings beside the error, in the
    /// order go's buffer carries them -- the fold rows first, the error row
    /// last).
    pub fn drain_fold_stash(&mut self) {
        for warning in tidb_context::fold_warnings::take_fold_warnings() {
            self.append_sql_warning(warning);
        }
    }

    /// Records a warning raised by a cluster-routed statement after it has
    /// bypassed the ordinary session executor.
    pub fn append_routed_warning(&mut self, code: u16, message: String) {
        self.append_warning(WarningLevel::Warning, code, message);
    }

    /// Records a NOTE raised by a cluster-routed statement: go raises every
    /// `IF [NOT] EXISTS` suppression with `StmtCtx.AppendNote`, so
    /// `CREATE DATABASE IF NOT EXISTS db` on an existing db leaves
    /// `Note | 1007 | Can't create database 'db'; database exists`.
    pub fn append_routed_note(&mut self, code: u16, message: String) {
        self.append_warning(WarningLevel::Note, code, message);
    }

    /// The warnings the last statement produced.
    #[must_use]
    pub fn warnings(&self) -> &[SqlWarn] {
        &self.warnings
    }

    /// Drops the warnings appended after the first `len`, for a caller that
    /// ran a step whose warnings belong to a later statement (routing done at
    /// PREPARE whose warnings Go raises at EXECUTE).
    pub fn truncate_warnings(&mut self, len: usize) {
        self.warnings.truncate(len);
    }

    /// Parses one statement at a statement boundary, giving it the fresh
    /// warning state Go's `ResetContextOfStmt` builds.
    ///
    /// Every front-end door that starts a statement comes through here, so the
    /// buffer `SHOW WARNINGS` reports and the count the OK/EOF packet carries
    /// have exactly one lifetime. Calling it twice for the same statement is
    /// what a front end that parses before dispatching does, and it lands on
    /// the same state both times: the inherit hands back precisely what the
    /// take removed.
    ///
    /// Taking the buffer before the parse keeps a statement that fails to
    /// parse clearing it, which is what Go's failed parse does by never
    /// reaching the copy.
    /// Go `session.Parse`: every statement of `sql` under the session's
    /// sql_mode and parser switches, without starting a statement.
    pub fn parse_statements(&mut self, sql: &str) -> Result<Vec<Stmt>, DriverError> {
        // Go `Parse`: "Load the session variables to the context. This is
        // necessary for the parser to get the current sql_mode."
        self.load_common_global_variables_if_needed()?;
        tidb_parser::parse_multi_with_sql_mode_and_config(
            sql,
            self.scanner_sql_mode(),
            self.vars.build_parser_config(),
        )
        .map_err(|error| tidb_executor::stmt_ctx_build::syntax_error(error, sql))
    }

    /// The statement boundary every command opens before its statement is
    /// known. Answers the previous statement's warnings.
    fn open_statement_boundary(&mut self) -> Result<Vec<SqlWarn>, DriverError> {
        // Go `Parse`: "Load the session variables to the context. This is
        // necessary for the parser to get the current sql_mode."
        self.load_common_global_variables_if_needed()?;
        // Text SET/control routes can bypass begin_statement_execution.
        // Retire their predecessor before evaluating the new command.
        if let Some(previous) = self.statement_result_authority.get_mut().take() {
            previous.statement_memory().finish_statement();
        }
        self.in_execute = false;
        self.executing_preprocessed = false;
        self.vars.set_prepared_charset_info(None);
        self.context_of_stmt_reset = false;
        self.statement_boundary_open = true;
        self.parse_warnings = None;
        self.reset_plan_cache_tracker();
        self.pending_observation_parse = None;
        Ok(std::mem::take(&mut self.warnings))
    }

    /// The failed parse's log, which Go `ParseWithParams` cuts to 500 bytes
    /// of an internal statement.
    #[cold]
    fn log_parse_failure(&self, sql: &str, error: &DriverError) {
        let mut end = if self.vars.restricted_sql { sql.len().min(500) } else { sql.len() };
        while !sql.is_char_boundary(end) {
            end -= 1;
        }
        self.logger().warn(
            "parse SQL failed",
            &[
                tidb_logutil::zap_error(error.clone().to_mysql_error().error_string()),
                tidb_log::Field::string("SQL", tidb_redact::string(self.vars.enable_redact_log(), &sql[..end])),
            ],
        );
    }

    /// [`Self::parse_at_statement_boundary`] for a statement that exists as a
    /// tree (Go `ExecuteStmt` of a built node); `sql` is its text.
    pub fn reset_context_of_parsed_stmt(&mut self, sql: &str, stmt: &Stmt) -> Result<(), DriverError> {
        self.open_parsed_statement(sql, stmt, std::time::Duration::ZERO)
    }

    fn open_parsed_statement(&mut self, sql: &str, stmt: &Stmt, parse_duration: std::time::Duration) -> Result<(), DriverError> {
        let previous = self.open_statement_boundary()?;
        // A control statement never reaches `begin_statement_execution`.
        self.vars.stmt_ctx_task_id += 1;
        self.record_observation_parse(sql, parse_duration);
        self.observe_statement_node(stmt, false);
        self.reset_text_prepared_params(stmt);
        self.install_statement_warning_state(stmt, previous);
        Ok(())
    }

    /// Go `session.Parse` of one COM_QUERY text: its statements, each with
    /// its own source text (Go `OriginalText`), parsed ONCE under the settings
    /// the text arrived with. A text of whitespace, comments or bare
    /// semicolons holds none. [`Self::begin_parsed_statement`] starts each.
    ///
    /// # Errors
    ///
    /// The text does not parse; the error is in the warning buffer (Go
    /// `StmtCtx.AppendError`).
    pub fn parse_command<'a>(&mut self, sql: &'a str) -> Result<Vec<(Cow<'a, str>, Stmt)>, DriverError> {
        Self::check_sql_regexp_dump_trigger(sql);
        // Go `handleQuery` clears `InMultiStmts` for every COM_QUERY and sets
        // it for a text of several statements.
        self.vars.in_multi_stmts = false;
        self.finish_multi_statements();
        // Go `Parse`: "Load the session variables to the context. This is
        // necessary for the parser to get the current sql_mode."
        self.load_common_global_variables_if_needed()?;
        let config = self.vars.build_parser_config();
        let parse_started = std::time::Instant::now();
        let (statements, diagnostics) =
            match tidb_parser::parse_multi_with_sql_mode_config_and_warnings(sql, self.scanner_sql_mode(), config) {
                Ok(parsed) => parsed,
                Err(error) => {
                    let error = tidb_executor::stmt_ctx_build::syntax_error(error, sql);
                    self.log_parse_failure(sql, &error);
                    self.open_statement_boundary()?;
                    self.record_parse_failure(&error);
                    return Err(error);
                }
            };
        let parse_duration = parse_started.elapsed();
        tidb_metrics::session::observe_parse_duration(parse_duration.as_secs_f64(), self.vars.restricted_sql);
        // Go `sessVars.InMultiStmts = len(stmts) > 1`, before the capability
        // check: a refused multi-statement text is one too.
        self.vars.in_multi_stmts = statements.len() > 1;
        let mut parse_warnings: Vec<SqlWarn> = diagnostics.into_iter().map(parser_warning).collect();
        let left = statements.len();
        let statements = statements
            .into_iter()
            .map(|mut stmt| {
                let text = if left == 1 {
                    Cow::Borrowed(sql)
                } else {
                    Cow::Owned(tidb_parser::carry_client_sql(stmt.original_text(), config.charset_client).into_owned())
                };
                parse_warnings.extend(decimal_literal_warnings(&text, &mut stmt).into_iter().map(decimal_warning));
                (text, stmt)
            })
            .collect();
        self.multi_statements = MultiStatements { left, parse_warnings, parse_duration };
        Ok(statements)
    }

    /// Starts the next statement of [`Self::parse_command`]'s text (Go
    /// `ExecuteStmt`'s `ResetContextOfStmt`; `handleStmt` appends the parser's
    /// warnings to the last statement only).
    ///
    /// # Errors
    ///
    /// The global variables cannot be read.
    pub fn begin_parsed_statement(&mut self, sql: &str, stmt: &Stmt) -> Result<(), DriverError> {
        self.open_parsed_statement(sql, stmt, self.multi_statements.parse_duration)?;
        self.multi_statements.left = self.multi_statements.left.saturating_sub(1);
        let parsed = if self.multi_statements.left == 0 {
            std::mem::take(&mut self.multi_statements.parse_warnings)
        } else {
            Vec::new()
        };
        self.append_parse_warnings(parsed);
        Ok(())
    }

    /// Go's connection appends the parser's warnings after the statement
    /// has run (`handleStmt`); they are recorded here and moved behind the
    /// execution's own warnings when the statement completes.
    fn append_parse_warnings(&mut self, parsed: impl IntoIterator<Item = SqlWarn>) {
        let start = self.warnings.len();
        for warning in parsed {
            self.append_sql_warning(warning);
        }
        let parsed = self.warnings[start..].to_vec();
        self.statement_parse_warnings.clone_from(&parsed);
        self.parse_warnings = (!parsed.is_empty()).then_some((start, parsed));
    }

    /// Go `session.Parse` of one statement, after loading the common global
    /// variables.
    pub fn parse_at_statement_boundary(&mut self, sql: &str) -> Result<Stmt, DriverError> {
        Self::check_sql_regexp_dump_trigger(sql);
        let previous = self.open_statement_boundary()?;
        let parse_started = std::time::Instant::now();
        let (mut stmt, parse_warnings) = match tidb_parser::parse_with_sql_mode_config_and_warnings(
            sql,
            self.scanner_sql_mode(),
            self.vars.build_parser_config(),
        ) {
            Ok(output) => (output.statement, output.warnings),
            Err(error) => {
                // The parse-failure door maps the error; the diagnostics
                // a failed parse carried are dropped (go's failed parse
                // never reaches the warning copy either).
                let mapped = tidb_executor::stmt_ctx_build::syntax_error(error, sql);
                self.log_parse_failure(sql, &mapped);
                return Err(mapped);
            }
        };
        let parse_duration = parse_started.elapsed();
        tidb_metrics::session::observe_parse_duration(parse_duration.as_secs_f64(), self.vars.restricted_sql);
        self.record_observation_parse(sql, parse_duration);
        self.observe_statement_node(&stmt, false);
        self.reset_text_prepared_params(&stmt);
        self.install_statement_warning_state(&stmt, previous);
        // go's recoverable parser diagnostics land as warning rows AFTER the
        // context reset: the `[parser:8061]`-prefixed hint refusals decode
        // into their class code with the remainder as the message (oracle:
        // `SELECT /*+ WRONG_HINT_SYNTAX(xyz) */ ...` warns 8061).
        let decimals = decimal_literal_warnings(sql, &mut stmt);
        self.append_parse_warnings(
            parse_warnings.into_iter().map(parser_warning).chain(decimals.into_iter().map(decimal_warning)),
        );
        Ok(stmt)
    }

    /// Go `clientConn.handleQuery` re-running a statement that failed before
    /// any row reached the client (`StmtActionRetryReady`, or the TiFlash
    /// fallback): `handleStmt` resets the statement context and, once the
    /// statement has run, appends `warns` -- the parser's warnings, then the
    /// fallback's error at the Error level -- behind its own.
    pub fn reopen_statement_boundary(
        &mut self,
        fallback_error: Option<&tidb_terror::MysqlError>,
    ) {
        let mut carried = self.statement_parse_warnings.clone();
        carried.extend(fallback_error.map(|error| {
            SqlWarn::from_error(WarningLevel::Error, error.code, error.message.clone(), error.identity)
        }));
        self.warnings.clone_from(&carried);
        self.parse_warnings = (!carried.is_empty()).then_some((0, carried));
        self.statement_boundary_open = true;
    }

    /// Go `StatementContext.AppendError(prevErr)`: the binary protocol's TiFlash
    /// fallback files the timeout after its re-run.
    pub fn append_statement_error(&mut self, error: &tidb_terror::MysqlError) {
        self.append_sql_warning(SqlWarn::from_error(
            WarningLevel::Error,
            error.code,
            error.message.clone(),
            error.identity,
        ));
    }

    /// Go `delete(IsolationReadEngines, kv.TiFlash)` around the fallback's
    /// re-run, and its restoring `IsolationReadEngines[kv.TiFlash]` after.
    pub fn set_tiflash_fallback(&mut self, on: bool) {
        self.tiflash_fallback = on;
    }

    /// Go `clientConn.handleQuery`: a TiFlash server timeout falls back to
    /// TiKV when `tidb_allow_fallback_to_tikv` names TiFlash.
    #[must_use]
    pub fn tiflash_fallback_allowed(&self, code: u16) -> bool {
        code == tidb_errno::errcode::ErrTiFlashServerTimeout
            && self
                .vars
                .system_value(tidb_vardef::tidb_vars::TIDB_ALLOW_FALLBACK_TO_TIKV)
                .is_ok_and(|value| {
                    value.split(',').any(|engine| engine.trim().eq_ignore_ascii_case("tiflash"))
                })
    }

    /// Go `clientConn.handleStmt`: the parser's warnings follow the warnings
    /// the statement itself raised, once it has succeeded; a statement that
    /// failed returns before `AppendWarnings`, so its context never holds
    /// them (captured: an ascii client's `SELECT é`, whose identifier warns
    /// 1300 as `?`, shows only its 1054). A buffer the statement rebuilt keeps
    /// what it holds.
    pub(crate) fn move_parse_warnings_behind_execution(&mut self, succeeded: bool) {
        let Some((start, parsed)) = self.parse_warnings.take() else {
            return;
        };
        let end = start + parsed.len();
        if self.warnings.get(start..end) == Some(parsed.as_slice()) {
            self.warnings.drain(start..end);
            if succeeded {
                self.warnings.extend(parsed);
            }
        }
    }

    /// [`Self::parse_at_statement_boundary`]'s boundary for a text statement
    /// the front end already parsed: Go parses a command once
    /// (`session.ParseSQL`) and every later step reads that node.
    pub(crate) fn begin_text_statement_boundary(&mut self, stmt: &Stmt) {
        self.observe_statement_node(stmt, false);
        // The front end's own parse already opened the boundary
        // (`parse_at_statement_boundary`); a second open would take the
        // (already-empty) buffer and reset the counts the first boundary
        // snapshotted — go's `ResetContextOfStmt` runs once per statement.
        if self.statement_boundary_open {
            self.statement_boundary_open = false;
            self.reset_text_prepared_params(stmt);
            self.warn_routed_uncacheable_reason();
            return;
        }
        if !self.binary_prepared_execution {
            self.executing_preprocessed = false;
            self.vars.set_prepared_charset_info(None);
        }
        self.reset_text_prepared_params(stmt);
        self.reset_plan_cache_tracker();
        let previous = std::mem::take(&mut self.warnings);
        self.install_statement_warning_state(stmt, previous);
        self.warn_routed_uncacheable_reason();
    }

    /// Go `GetPlanFromPlanCache` warns of the reason PREPARE recorded, for an
    /// EXECUTE that runs its statement as its text would.
    fn warn_routed_uncacheable_reason(&mut self) {
        if let Some(reason) = self.routed_uncacheable_reason.clone() {
            self.warn_skip_prepared_plan_cache(&reason);
        }
    }

    /// Go `ResetContextOfStmt`: a missing EXECUTE fails before PlanCacheParams.Reset.
    fn reset_text_prepared_params(&mut self, stmt: &Stmt) {
        if matches!(stmt, Stmt::Session(s) if matches!(s.as_ref(), tidb_ast::SessionStmt::Execute { name, .. } if !self.prepared_statements.contains_key(name)))
        {
            return;
        }
        // An EXECUTE routed by its statement's kind carries its values on
        // the statement's markers.
        self.prepared_params = if self.binary_prepared_execution {
            tidb_executor::bound_parameter_values(stmt).ok().flatten()
        } else {
            None
        };
    }

    /// Starts a statement boundary for an AST retained by PREPARE.
    pub(crate) fn begin_prepared_statement_boundary(
        &mut self,
        stmt: &Stmt,
        parameters: Option<std::sync::Arc<[Datum]>>,
    ) {
        self.begin_prepared_statement_boundary_retained(stmt, parameters, None);
    }

    /// [`Self::begin_prepared_statement_boundary`] for `stmt` that is the
    /// statement PREPARE retained (`retained`).
    pub(crate) fn begin_prepared_statement_boundary_retained(
        &mut self,
        stmt: &Stmt,
        parameters: Option<std::sync::Arc<[Datum]>>,
        retained: Option<&std::sync::Arc<Stmt>>,
    ) {
        self.observe_statement_node_retained(stmt, true, retained);
        self.prepared_params = parameters;
        // Go's `ResetContextOfStmt` runs once per statement: a binary EXECUTE
        // opened this boundary before its plan-cache lookup.
        if std::mem::take(&mut self.statement_boundary_open) {
            return;
        }
        let previous = std::mem::take(&mut self.warnings);
        self.install_statement_warning_state(stmt, previous);
    }

    /// The statement boundary for a cluster-routed statement, which bypasses
    /// the ordinary run path: the previous statement's warnings go, and the
    /// routed statement is never SHOW WARNINGS.
    pub fn begin_routed_statement_warnings(&mut self) {
        self.restore_statement_variables();
        // Go's `ResetContextOfStmt` runs once per statement. A text statement
        // the front end parsed already reset here
        // (`parse_at_statement_boundary`), and the buffer now holds the
        // parser's own warnings for it, which the statement must keep.
        if !std::mem::take(&mut self.statement_boundary_open) {
            self.reset_plan_cache_tracker();
            self.reset_statement_outcome();
            self.snapshot_previous_warning_counts();
            self.warnings.clear();
            self.in_show_warning = false;
        }
        self.warn_routed_uncacheable_reason();
    }

    /// The end of a routed statement: Go's `clientConn.handleStmt` appends
    /// the parser's warnings after the statement's own, and the boundary the
    /// parse opened closes with the statement.
    pub(crate) fn finish_routed_statement_warnings(&mut self, succeeded: bool) {
        self.statement_boundary_open = false;
        self.move_parse_warnings_behind_execution(succeeded);
    }

    /// The boundary of a SELECT the plan cache answered, with the EXECUTE's
    /// `parameters`.
    pub(crate) fn begin_cached_prepared_query_boundary(&mut self, parameters: std::sync::Arc<[Datum]>) {
        self.restore_statement_variables();
        self.prepared_params = Some(parameters);
        // Go's `ResetContextOfStmt` runs once per statement: a binary EXECUTE
        // opened this boundary before its plan-cache lookup.
        if std::mem::take(&mut self.statement_boundary_open) {
            return;
        }
        if let Some(previous) = self.statement_result_authority.get_mut().take() {
            // Retire before installing the next root action, even when a
            // retained authority delays Drop beyond the statement boundary.
            previous.statement_memory().finish_statement();
        }
        self.reset_statement_outcome();
        self.snapshot_previous_warning_counts();
        self.warnings.clear();
        self.in_show_warning = false;
    }

    /// Go `PrepareExec.Next` of the binary protocol (`needReset`): parses
    /// `sql` and, once it is one statement, opens that statement's context.
    /// The next statement therefore reads the PREPARE's own warnings, plan
    /// origin and row count, not those of the statement before it.
    pub(crate) fn parse_and_reset_context_to_prepare(&mut self, sql: &str) -> Result<Stmt, DriverError> {
        use tidb_executor::compiler::prepared::PrepareExec as _;
        let warnings_before_parse = self.warnings.len();
        let config = self.vars.build_parser_config();
        let stmt = self.parse_statement_to_prepare(sql, config).inspect_err(|_| {
            // Go keeps only what the failed parse itself warned of.
            if self.warnings.len() > warnings_before_parse {
                self.warnings.drain(..warnings_before_parse);
            }
        })?;
        let previous = std::mem::take(&mut self.warnings);
        self.install_statement_warning_state(&stmt, previous);
        self.statement_runaway = std::sync::Arc::default();
        self.reset_plan_cache_tracker();
        self.promote_plan_origin();
        // Go's next `PrevAffectedRows`, from the bits set for `stmt`, which
        // affected nothing.
        let is_select = crate::classify::statement_kind_of(&stmt) == crate::classify::StatementKind::Select;
        self.vars.prev_row_count = if is_select { -1 } else { 0 };
        Ok(stmt)
    }

    /// Go `handleStmtFetch`: `ClearAlloc`, and no warnings or counts of the
    /// statement before.
    pub fn reset_context_to_fetch(&mut self) {
        self.use_chunk_alloc.store(false, std::sync::atomic::Ordering::Relaxed);
        self.warnings.clear();
        self.vars.sys_warning_count = 0;
        self.vars.sys_error_count = 0;
    }

    fn install_statement_warning_state(&mut self, stmt: &Stmt, mut previous: Vec<SqlWarn>) {
        self.restore_statement_variables();
        // Go restores before it replaces `StmtCtx`: the warnings of that are
        // the ending statement's.
        previous.append(&mut self.warnings);
        // Go `ResetContextOfStmt` resolves an EXECUTE's prepared statement
        // (`GetPreparedStmt`) before it counts the previous warnings and
        // installs the new statement context, so an unknown name fails with
        // the previous statement's warnings and counts still in place, and
        // its 8111 joins them (`SELEC 1; EXECUTE nonexist; SHOW WARNINGS`
        // lists both errors).
        if let Stmt::Session(session_stmt) = stmt {
            if let tidb_ast::SessionStmt::Execute { name, .. } = session_stmt.as_ref() {
                if self.prepared_statement_sql(name).is_none() {
                    self.warnings = previous;
                    self.in_show_warning = false;
                    return;
                }
            }
        }
        // Go `HandleNonTransactionalDML` resets no context for the BATCH
        // itself, only for the statements it runs.
        if matches!(stmt, Stmt::Dml(dml) if matches!(dml.as_ref(), tidb_ast::DmlStmt::Batch(_))) {
            self.warnings = previous;
            self.in_show_warning = false;
            return;
        }
        self.reset_statement_outcome();
        self.set_previous_warning_counts(&previous);
        // go `clientConn.handleLoadData`: a LOCAL load without the client
        // capability refuses BEFORE any statement context reset, so the
        // warning buffer keeps the PREVIOUS statement's rows (oracle:
        // `LOAD DATA LOCAL INFILE ...` answers 1148 with the prior
        // statement's 8154 still in SHOW WARNINGS).
        if !self.local_infile_accepted
            && matches!(
                stmt,
                Stmt::Dml(dml)
                    if matches!(
                        dml.as_ref(),
                        tidb_ast::DmlStmt::LoadData(load) if load.local
                    )
            )
        {
            self.warnings = previous;
            self.in_show_warning = false;
            return;
        }
        self.in_show_warning = reports_warnings(stmt);
        if self.in_show_warning {
            self.warnings = previous;
        }
    }

    /// Go `ResetContextOfStmt`: the new `StmtCtx` has affected nothing and
    /// says nothing.
    fn reset_statement_outcome(&mut self) {
        self.statement_message.clear();
        self.statement_affected_rows = 0;
        self.vars.statement_insert_id = 0;
    }

    /// Restores the preceding SET_VAR overlay at Go's ResetContextOfStmt
    /// boundary. Front ends that select a cached plan or read snapshot before
    /// entering execution call this after parsing, before those decisions.
    /// Finish/Close continue to use the producing statement's variables.
    pub fn restore_statement_variables(&mut self) {
        let restored = std::mem::take(&mut self.set_var_hint_restore);
        if restored.is_empty() {
            self.vars.restore_set_var_hints(restored);
            return;
        }
        let names: Vec<String> = restored.iter().map(|(name, _)| name.clone()).collect();
        self.vars.restore_set_var_hints(restored);
        // Go restores through `SetSystemVar`, whose `Validation` warns into
        // the statement that is ending.
        for name in &names {
            self.vars.validate_restored_system_var(name);
        }
        self.take_var_warnings();
    }

    /// Go `ResetContextOfStmt`'s new `StmtCtx` carries a fresh
    /// `PlanCacheTracker`: no refusal reason recorded yet. It runs where a
    /// statement starts, before its plan is chosen; the boundaries a cached
    /// prepared plan opens after planning keep what planning recorded, as
    /// they keep its warnings.
    pub(crate) fn reset_plan_cache_tracker(&mut self) {
        self.statement_plan_cache_unqualified
            .write()
            .clear();
    }

    /// Go `ResetContextOfStmt`'s
    /// `errCount, warnCount := vars.StmtCtx.NumErrorWarnings()` followed by
    /// the two assignments to `vars.SysErrorCount` / `vars.SysWarningCount`,
    /// for the boundaries that discard the buffer without taking it first.
    fn snapshot_previous_warning_counts(&mut self) {
        let previous = std::mem::take(&mut self.warnings);
        self.set_previous_warning_counts(&previous);
        self.warnings = previous;
    }

    /// Go's `NumErrorWarnings`: the error count is the ERROR-level entries,
    /// the warning count is every entry.
    fn set_previous_warning_counts(&mut self, previous: &[SqlWarn]) {
        self.vars.sys_warning_count = previous.len();
        self.vars.sys_error_count = previous
            .iter()
            .filter(|warning| warning.warning_level() == WarningLevel::Error)
            .count();
    }

    /// Go `sysvar.go`'s `GetSession` hook on `warning_count`, which returns
    /// `s.SysWarningCount`.
    #[must_use]
    pub(crate) fn sys_warning_count(&self) -> usize {
        self.vars.sys_warning_count
    }


    /// Go `SessionVars.GetPreparedStmtByName`: the statement a text PREPARE
    /// named `name` parsed.
    #[must_use]
    pub fn prepared_stmt_by_name(&self, name: &str) -> Option<&Stmt> {
        self.prepared_statements.get(name).map(|prepared| prepared.ast.statement())
    }

    /// Go `clientConn.initResultEncoder`'s read:
    /// `GetSessionOrGlobalSystemVar(CharacterSetResults)`, the charset every
    /// column definition's identifiers and every string cell of a result set
    /// go out in. The empty string is Go's unset state.
    #[must_use]
    pub fn result_charset(&self) -> Cow<'_, str> {
        // Read for every result (Go `initResultEncoder`, one
        // `GetSessionOrGlobalSystemVar` probe per command). Only the
        // name-to-index step is cached; the value read is unchanged.
        static INDEX: tidb_variable::sysvar::StaticSysVarIndex =
            tidb_variable::sysvar::StaticSysVarIndex::new("character_set_results");
        self.vars
            .system_value_at(INDEX.get())
            .unwrap_or(Cow::Borrowed(""))
    }

    /// Go `clientConn.initInputEncoder`'s read of
    /// `@@character_set_client` for binary protocol string parameters.
    #[must_use]
    pub fn input_charset(&self) -> Cow<'_, str> {
        static INDEX: tidb_variable::sysvar::StaticSysVarIndex =
            tidb_variable::sysvar::StaticSysVarIndex::new("character_set_client");
        self.vars
            .system_value_at(INDEX.get())
            .unwrap_or(Cow::Borrowed("utf8mb4"))
    }

    /// The warning count the OK/EOF packet carries, which Go reads through
    /// `TiDBContext.WarningCount` in `writeOkWith` and `writeEOF`.
    ///
    /// This is the second channel `SHOW WARNINGS` does not cover: a driver
    /// learns a statement warned only from this field. It is NOT simply the
    /// buffer's length, because Go's `StatementContext.WarningCount` returns 0
    /// while `InShowWarning` is set (`pkg/sessionctx/stmtctx/stmtctx.go`) --
    /// the same three statements that inherit the buffer to REPORT it send a
    /// zero count, so a client is never told that the rows it is reading are
    /// themselves warnings.
    #[must_use]
    pub fn wire_warning_count(&self) -> u16 {
        if self.in_show_warning {
            return 0;
        }
        // `append_warning` holds the buffer at Go's `uint16` ceiling, so this
        // cannot lose a count that was actually retained.
        u16::try_from(self.warnings.len()).unwrap_or(u16::MAX)
    }
}

/// Go `util.SyntaxWarn` of one parser warning.
fn parser_warning(diagnostic: tidb_parser::HintDiagnostic) -> SqlWarn {
    // A class-less diagnostic is Go's hint refusal (8061).
    let proto = diagnostic
        .terror
        .unwrap_or(&tidb_parser::parser_errors::ERR_WARN_OPTIMIZER_HINT_PARSE_ERROR);
    SqlWarn::of(WarningLevel::Warning, proto, diagnostic.body())
}

/// Go lexer `toDecimal`: the parser's `types.ErrTruncatedWrongValue`.
fn decimal_warning(message: String) -> SqlWarn {
    SqlWarn::of(
        WarningLevel::Warning,
        &tidb_parser_types::parser_types_errors::ERR_TRUNCATED_WRONG_VALUE,
        message,
    )
}

/// Go lexer `toDecimal` (`lexer_helpers.go`): a decimal literal whose
/// integer part overflows `MyDecimal`'s word buffer warns 1292 with what
/// `FromString` parsed and is replaced by `mysql.DefaultDecimal`, which the
/// expression rewriter substitutes. An integer literal beyond uint64 already
/// lexes as a decimal (`toInt` -> `toDecimal`). Only a literal with more than
/// 81 integer digits can overflow, so text without such a run is not walked.
fn decimal_literal_warnings(sql: &str, stmt: &mut Stmt) -> Vec<String> {
    const MAX_INTEGER_DIGITS: usize = 81;
    let mut run = 0usize;
    let has_long_run = sql.bytes().any(|byte| {
        run = if byte.is_ascii_digit() { run + 1 } else { 0 };
        run > MAX_INTEGER_DIGITS
    });
    if !has_long_run {
        return Vec::new();
    }
    struct Collector(Vec<String>);
    impl tidb_ast::Visitor for Collector {
        fn enter(&mut self, node: &mut dyn std::any::Any) -> bool {
            if let Some(tidb_ast::Expr::Decimal(text)) = node.downcast_ref::<tidb_ast::Expr>() {
                let (value, error) = tidb_datatype::Decimal::parse_mysql(text);
                if matches!(error, Some(tidb_datatype::DecimalParseError::Overflow)) {
                    // The parser's catalog masks no argument.
                    self.0
                        .push(format!("Truncated incorrect DECIMAL value: '{value}'"));
                }
            }
            false
        }

        fn leave(&mut self, _node: &mut dyn std::any::Any) -> bool {
            true
        }
    }
    let mut collector = Collector(Vec::new());
    tidb_ast::Visitable::accept(stmt, &mut collector);
    collector.0
}
