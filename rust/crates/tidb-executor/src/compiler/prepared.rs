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

//! SQL-level prepared statements: `PREPARE`, `EXECUTE`, `DEALLOCATE PREPARE`.
//!
//! Mirrors `pkg/executor/prepared.go` (`PrepareExec`, `ExecuteExec`,
//! `DeallocateExec`) over the per-session store Go keeps in
//! `SessionVars.PreparedStmtNameToID` / `SessionVars.PreparedStmts`.
//!
//! # What the two sides share and where they differ
//!
//! Like Go, `PREPARE` retains the parsed statement and `EXECUTE` installs each
//! execute-time value on a cloned `?` marker before the ordinary statement
//! planner/executor runs it. SQL PREPARE and the binary protocol share
//! [`super::prepared_ast::PreparedAst`].
//!
//! * The value comes from the USER VARIABLE's datum at execute time, which is
//!   Go's `usingParam.Eval` over the `ast.VariableExpr` the parser put in the
//!   `USING` list. An unset variable is NULL, captured from TiDB:
//!   `EXECUTE st USING @never_set` returns NULL rather than failing.
//!
//! Marker-free queries validate their plans at PREPARE. Marker-bearing queries
//! still defer some planning errors until EXECUTE.

#[allow(unused_imports)]
use super::*;
use std::collections::HashMap;
use tidb_variable::user_vars::UserVarsReader;

use tidb_ast::{PrepareSource, QueryStmt, Stmt};
use tidb_datatype::Datum;
use crate::DriverError;


/// One statement a SQL `PREPARE` named: Go's `PlanCacheStmt` in
/// `SessionVars.PreparedStmts`, found through `PreparedStmtNameToID`.
#[derive(Debug, Clone)]
pub struct PreparedStatement {
    /// The statement id `PREPARE` returned to the client.
    pub id: u32,
    /// Go `PlanCacheStmt.NormalizedSQL`: computed once at `PREPARE` so
    /// `EXECUTE` does not re-normalize the prepared SQL text.
    pub normalized_sql: String,
    /// Go `PlanCacheStmt.SQLDigest`: computed once at `PREPARE`.
    pub sql_digest: tidb_parser::Digest,
    /// Go `PlanCacheStmt.StmtDB`: the current database at `PREPARE`.
    pub database: String,
    /// What `GeneratePlanCacheStmtWithAST` kept of the statement.
    pub ast: super::prepared_ast::PreparedAst,
}

/// SQL names retain their shared connection-wide prepared statement ID.
/// Keys are the spelling `PREPARE` used: TiDB's `PreparedStmtNameToID` is a
/// plain `map[string]uint32`, so lookups are case-SENSITIVE. Captured:
/// `PREPARE MyStmt FROM 'select 1'` followed by `EXECUTE mystmt` is
/// `[planner:8111]Prepared statement not found`.
pub type PreparedStore = HashMap<String, PreparedStatement>;

/// Whether this statement kind may not be prepared at all.
///
/// Go's `GeneratePlanCacheStmtWithAST` refuses `IMPORT INTO`, `LOAD DATA`,
/// `PREPARE`, `EXECUTE`, `DEALLOCATE`, a non-transactional DML and a
/// `SELECT ... INTO OUTFILE` with `ErrUnsupportedPs` -- captured:
/// `prepare pe from 'execute ob using @one'` is
/// `[executor:1295]This command is not supported in the prepared statement
/// protocol yet`, and so is `prepare stmt from "load data local infile ..."`.
pub(super) fn is_unpreparable(stmt: &Stmt) -> bool {
    match stmt {
        Stmt::Session(session) => matches!(
            &**session,
            tidb_ast::SessionStmt::Prepare { .. }
                | tidb_ast::SessionStmt::Execute { .. }
                | tidb_ast::SessionStmt::Deallocate(_)
        ),
        Stmt::Dml(dml) => matches!(
            &**dml,
            tidb_ast::DmlStmt::ImportInto(_)
                | tidb_ast::DmlStmt::LoadData(_)
                | tidb_ast::DmlStmt::Batch(_)
        ),
        Stmt::Query(query) => matches!(
            &**query,
            QueryStmt::Select(select) if select.into_outfile.is_some()
        ),
        _ => false,
    }
}

use super::prepared_ast::PreparedAstCompile as _;

/// Go `PrepareExec`, `ExecuteExec` and `DeallocateExec` (`executor/prepared.go`).
pub trait PrepareExec: super::CompilerSession {
    /// Go's PrepareExec builds the plan with each variable read as its value
    /// NOW (`rewriteVariable`); the retained statement keeps the variables,
    /// which EXECUTE binds afresh. Only the query or write validated by
    /// [`Self::check_prepare_plan`] needs the bound copy.
    fn prepare_validated_query(&mut self, statement: &Stmt) -> Result<Option<Stmt>, DriverError> {
        match statement {
            tidb_ast::Stmt::Query(_) | tidb_ast::Stmt::Dml(_) => {
                let mut bound = statement.clone();
                self.bind_variables(&mut bound)?;
                Ok(Some(bound))
            }
            _ => Ok(None),
        }
    }

    /// Go `Preprocess`'s `handleTableName` over the schema PREPARE resolves
    /// in: a statement over a missing table is refused before anything else
    /// is said about it.
    fn check_prepared_tables(
        &self,
        statement: &Stmt,
        catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    ) -> Result<(), DriverError> {
        let current_db = self.session_vars().current_db.as_str();
        for (path, _) in tidb_planner::preprocess::table_names_by_verb(statement) {
            let (database, table) = tidb_infoschema::split_table_path_pub(&path, current_db)
                .map_err(|_| DriverError::from(tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[])))?;
            catalog.table_by_name(&tidb_hack::go_to_lower(database), table)?;
        }
        Ok(())
    }

    /// Go `GeneratePlanCacheStmtWithAST`'s `StmtCacheable` and
    /// `UncacheableReason`. A refused statement warns; one prepared while the
    /// plan cache is off does not, and every EXECUTE of it reports that.
    fn plan_cache_stmt_cacheable(
        &mut self,
        statement: &mut Stmt,
        catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    ) -> Result<(), String> {
        use super::plan_cacheable_checker::PlanCacheableChecker as _;
        if !self.session_vars().enable_prepared_plan_cache() {
            return Err("plan cache is disabled".to_owned());
        }
        let cacheable = self.prepared_statement_cacheable(statement, catalog);
        if let Err(reason) = &cacheable {
            let message = format!("skip prepared plan-cache: {reason}");
            self.append_sql_warning(tidb_context::SqlWarn::with_code(tidb_context::WarningLevel::Warning, 1105, message));
        }
        cacheable
    }

    /// Go `GeneratePlanCacheStmtWithAST`'s `destBuilder.Build` over the
    /// information schema PREPARE resolves against, for the protocol PREPARE
    /// and `PREPARE ... FROM` alike. Answers the plan's result columns with
    /// its output names (Go `PrepareExec.Fields`), none for a statement that
    /// answers no rows.
    fn check_prepare_plan(
        &mut self,
        statement: &Stmt,
        validated_query: Option<&Stmt>,
        param_count: usize,
        catalog: &tidb_infoschema::SessionExtendedInfoSchema,
        planner_context: &crate::StmtContext,
    ) -> Result<crate::driver::PlannedResultColumns, DriverError> {
        // go's PrepareExec builds the plan AT PREPARE, so plan errors
        // surface here rather than at the first EXECUTE (oracle m21:
        // `PREPARE st2 FROM 'SELECT no_such_col'` answers 1054 with the
        // error row). The built plan is discarded: EXECUTE plans its own.
        // Go `GeneratePlanCacheStmtWithAST` builds this plan with every
        // marker's `Datum.SetNull()` and `InExecute = false`; an INSERT's,
        // UPDATE's or DELETE's is the build its visit infos are kept from,
        // below.
        let mut ctx = self.with_sub_query_privilege_check(planner_context.clone());
        if param_count > 0 {
            ctx = ctx.with_isolated_warnings().with_prepared_params(vec![Datum::Null; param_count].into());
        }
        let ctx = &ctx;
        let columns = match validated_query {
            Some(tidb_ast::Stmt::Query(query)) => self.retrieving_memory_tables(ctx, |session| {
                crate::prepared_query_columns(query, catalog, session.session_vars().current_db.as_str(), ctx)
            })?,
            Some(_) => return Ok(Default::default()),
            None => self.build_prepared_statement(statement, ctx)?.map_or_else(Default::default, |schema| {
                let columns = tidb_planner::show_schema::result_columns(&schema);
                (columns, schema.1.into_iter().map(|name| name.names).collect())
            }),
        };
        self.drain_eval_warnings(ctx);
        Ok(columns)
    }

    /// The text a prepared name holds, if this session holds that name.
    ///
    /// `EXECUTE` is the one statement whose answer SHAPE is not in its own
    /// parse -- it is whatever the prepared statement answers -- so
    /// [`Session::statement_kind_parsed`] resolves the name through here
    /// rather than guessing from the `EXECUTE` keyword.
    fn prepared_statement_sql(&self, name: &str) -> Option<&str> {
        self.prepared_statements_ref()
            .get(name)
            .map(|prepared| prepared.ast.sql())
    }

    /// The statement a prepared name holds, if this session holds that name.
    fn prepared_statement_node(&self, name: &str) -> Option<&Stmt> {
        self.prepared_statements_ref()
            .get(name)
            .map(|prepared| prepared.ast.statement())
    }

    /// One `EXECUTE ... USING @name` value: Go `SetParameterValuesIntoSCtx`
    /// evaluates the entry's `getvar` function (`usingParam.Eval`), and a
    /// string read comes back stamped with the variable's type's collation
    /// (`getStringVarFunctionClass` copies it from `GetUserVarType`;
    /// `ScalarFunction.Eval` -> `SetValue`), which the parameter's type then
    /// follows (`InferParamTypeFromDatum`). A gbk client's `SET @v = '中'`
    /// therefore binds as gbk text.
    fn using_param_value(&self, name: &str) -> Result<Datum, DriverError> {
        let name = tidb_hack::go_to_lower(name);
        let value = self
            .user_vars()
            .get_user_var_val(&name)
            .unwrap_or(Datum::Null);
        // Go `isGetVarBinaryLiteral`: a hex or bit literal stays one.
        if matches!(value, Datum::Null | Datum::BinaryLiteral(_)) {
            return Ok(value);
        }
        let Some(field_type) = self.user_vars().get_user_var_type(&name) else {
            return Ok(value);
        };
        let value = tidb_expr::user_var_value(&field_type, value, &tidb_exprctx::NoColumns)
            .map_err(|error| DriverError::from(crate::ExecError::from(error)))?;
        Ok(match (&value, tidb_charset::Collation::from_name(field_type.collation_name())) {
            (Datum::String(string), Some(collation))
                if !field_type.charset_name().is_empty() && collation != string.collation() =>
            {
                Datum::new_collation_string_datum(string.bytes(), collation)
            }
            _ => value,
        })
    }

    /// The text and tree of the prepared statement a text-protocol `EXECUTE
    /// name` with no `USING` values names, when its executor is the node's: a
    /// DDL, transaction control or a statistics statement. Go's `ExecuteExec` runs the prepared
    /// plan as the statement's body, so the node routes that body itself
    /// instead of letting the session run it.
    fn prepared_node_body(&self, stmt: &Stmt) -> Option<(String, Stmt)> {
        let Stmt::Session(session) = stmt else {
            return None;
        };
        let tidb_ast::SessionStmt::Execute { name, using } = session.as_ref() else {
            return None;
        };
        if !using.is_empty() {
            return None;
        }
        let prepared = self.prepared_statements_ref().get(name)?;
        let node_runs_it = match prepared.ast.statement() {
            Stmt::Ddl(_) => true,
            statement @ Stmt::Session(_) => {
                tidb_planner::transaction_control::classify_transaction_control_stmt(statement).is_some()
            }
            Stmt::Admin(admin) => match admin.as_ref() {
                tidb_ast::AdminStmt::AnalyzeTable(_)
                | tidb_ast::AdminStmt::AnalyzeIncremental(_)
                | tidb_ast::AdminStmt::LoadStats(_)
                | tidb_ast::AdminStmt::DropStats(_)
                | tidb_ast::AdminStmt::LockStats(_)
                | tidb_ast::AdminStmt::UnlockStats(_)
                | tidb_ast::AdminStmt::RefreshStats(_)
                | tidb_ast::AdminStmt::Reload(tidb_ast::AdminReloadKind::ClusterBindings) => true,
                tidb_ast::AdminStmt::Flush(flush) => {
                    matches!(flush.target, tidb_ast::FlushStmtType::StatsDelta { .. })
                }
                _ => false,
            },
            _ => false,
        };
        if prepared.ast.parameter_count() != 0 || !node_runs_it {
            return None;
        }
        Some((prepared.ast.sql().to_owned(), prepared.ast.statement().clone()))
    }

    /// The parse of Go `PrepareExec.Next`, for both protocols: exactly one
    /// statement of `text`.
    fn parse_statement_to_prepare(
        &mut self,
        text: &str,
        config: tidb_parser::ParserConfig,
    ) -> Result<Stmt, DriverError> {
        let mut statements = tidb_parser::parse_multi_with_sql_mode_and_config(
            text,
            self.scanner_sql_mode(),
            config,
        )
        .map_err(|e| {
            // go's PREPARE appends the inner parse failure's RAW error
            // (the positional text, under the generic 1105) at the parse
            // site; the classified 1064 lands afterwards from the
            // statement error return -- SHOW WARNINGS carries both rows.
            let raw = e.compatibility_message(text);
            self.append_sql_warning(tidb_context::SqlWarn::with_code(tidb_context::WarningLevel::Error, 1105, raw));
            crate::stmt_ctx_build::syntax_error(e, text)
        })?;
        if statements.len() != 1 {
            return Err(DriverError::from(
                tidb_exeerrors::ERR_PREPARE_MULTI.gen_with_stack_by_args(&[]),
            ));
        }
        Ok(statements.remove(0))
    }

    /// Go `PrepareExec.Next`: parses the statement text and stores it under
    /// `name`, replacing whatever that name held before.
    ///
    /// The text is PARSED here, which is why a syntax error is reported by
    /// `PREPARE` and not by the `EXECUTE` that would have run it. A text that
    /// parses into more than one statement is Go's `ErrPrepareMulti`.
    fn prepare_statement(
        &mut self,
        name: &str,
        source: &PrepareSource,
    ) -> Result<(), DriverError> {
        let text = match source {
            PrepareSource::Sql(sql) => sql.clone(),
            // Go evaluates the variable and parses its VALUE as SQL, so a
            // variable holding a non-string is stringified first: captured,
            // `SET @num = 5; PREPARE pn FROM @num` is the syntax error
            // `near "5"`, and an unset variable parses the text `NULL`.
            PrepareSource::Var(name) => self.prepare_source_text(name),
        };
        // Go `PrepareExec` for the SQL `PREPARE` (`needReset` false) passes
        // only `CharsetConnection`/`CollationConnection`: the text is a string
        // value, already converted, so the client encoding is the scanner's
        // default.
        let config = tidb_parser::ParserConfig {
            charset_client: tidb_parser::ParserConfig::default().charset_client,
            ..self.session_vars().build_parser_config()
        };
        let statement = self.parse_statement_to_prepare(&text, config)?;
        let ast = self.generate_plan_cache_stmt_with_ast(&text, statement, false)?;
        let id = self.allocate_prepared_statement_id();
        // Go `PrepareExec`'s `vars.AddPreparedStmt`.
        self.session_vars_mut().add_prepared_stmt().map_err(DriverError::from)?;
        let database = self.session_vars().current_db.clone();
        let (normalized_sql, sql_digest) = tidb_parser::normalize_digest(&text);
        self.prepared_statements_mut().insert(
            name.to_owned(),
            PreparedStatement { id, normalized_sql, sql_digest, database, ast },
        );
        Ok(())
    }

    /// The SQL text a `PREPARE ... FROM @var` parses: the variable's value as
    /// its string form, with an unset variable reading as `NULL` exactly as
    /// Go's `GetVar` -> `Datum.ToString` does.
    fn prepare_source_text(&self, name: &str) -> String {
        let value = self
            .user_vars()
            .get_user_var_val(&tidb_hack::go_to_lower(name))
            .unwrap_or(Datum::Null);
        // A value with no text form reads as `NULL`, the same text an unset
        // variable parses -- which is a syntax error unless the whole prepared
        // text is literally `NULL`, so nothing is silently accepted here.
        tidb_datatype::datum_text::sysvar_datum_text(&value).unwrap_or_else(|| "NULL".to_owned())
    }

    /// Go `DeallocateExec.Next`: drops the name, or reports
    /// `ErrStmtNotFound` when the session does not hold it. `DROP PREPARE`
    /// parses to the same statement and behaves identically.
    fn deallocate_prepared_statement(&mut self, name: &str) -> Result<(), DriverError> {
        match self.prepared_statements_mut().remove(name) {
            Some(prepared) => {
                // Go `DeallocateExec`'s `vars.RemovePreparedStmt`.
                self.session_vars_mut().remove_prepared_stmt();
                self.release_prepared_plan(prepared.ast.plan_cache_stmt().map(std::sync::Arc::as_ref));
                Ok(())
            }
            None => Err(DriverError::from(
                tidb_plannererrors::ERR_STMT_NOT_FOUND.gen_with_stack_by_args(&[]),
            )),
        }
    }
}

impl<T: super::CompilerSession> PrepareExec for T {}
