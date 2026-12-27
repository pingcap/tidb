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

//! Go `pkg/session/nontransactional.go`: `BATCH [ON column] LIMIT n
//! [DRY RUN [QUERY]] <DML>`.
//!
//! The statement reads the shard column's values (`SELECT col FROM t WHERE
//! <the DML's condition> ORDER BY IF(ISNULL(col),0,1), col`), cuts them into
//! jobs of about `n` rows whose bounds never split one value, and runs the
//! DML once per job with its condition narrowed to that job's range, each in
//! its own auto-committed transaction. Like Go, the statement is not one
//! statement of the session: each SELECT and job DML is.

use std::any::Any;

use tidb_ast::{Assignment, BatchDml, BatchDmlDryRun, BatchDmlStmt, BinaryOp, DeleteKind, Expr, Join, JoinNode, QueryStmt, TableRef, UpdateKind, Visitable, Visitor};
use tidb_parser_format::RestoreFlags;
use tidb_datatype::{Datum, FieldType, FieldTypeCode};
use tidb_driver_error::DriverError;
use tidb_executor::exec_stmt_observation::ExecStmtObservation as _;
use tidb_log::{Field, Value};
use tidb_infoschema::TableEntry;
use tidb_hack::GoCaseCompare;

use crate::{Session, StmtOutput};

/// Go `model.ExtraHandleName`.
const EXTRA_HANDLE_NAME: &str = "_tidb_rowid";

/// The flags Go restores both the condition of the shard SELECT and every
/// split statement with.
fn restore_flags() -> RestoreFlags {
    RestoreFlags::DEFAULT
        | RestoreFlags::NAME_BACK_QUOTES
        | RestoreFlags::SPACES_AROUND_BINARY_OPERATION
        | RestoreFlags::BRACKET_AROUND_BINARY_OPERATION
        | RestoreFlags::STRING_WITHOUT_CHARSET
}

/// Go `job`: the handle keys in `[start, end]`.
struct Job {
    start: Datum,
    end: Datum,
    err: Option<DriverError>,
    job_id: usize,
    /// It can be inaccurate if there are concurrent writes.
    job_size: usize,
    sql: String,
}

impl Job {
    /// Go `job.String`.
    fn describe(&self, redact: &str) -> String {
        format!(
            "job id: {}, estimated size: {}, sql: {}",
            self.job_id,
            self.job_size,
            tidb_redact::string_cow(redact, self.sql.as_str())
        )
    }
}

/// Go `*ast.ColumnName`: `[schema.][table.]name` as Go splits it.
#[derive(Clone, Debug, Default)]
struct ColumnName {
    schema: String,
    table: String,
    name: String,
}

impl ColumnName {
    fn from_path(path: &[tidb_ast::Name]) -> Self {
        match path {
            [name] => Self {
                name: name.to_string(),
                ..Self::default()
            },
            [table, name] => Self {
                table: table.to_string(),
                name: name.to_string(),
                ..Self::default()
            },
            [schema, table, name, ..] => Self {
                schema: schema.to_string(),
                table: table.to_string(),
                name: name.to_string(),
            },
            [] => Self::default(),
        }
    }

    fn to_path(&self) -> tidb_ast::NamePath {
        [&self.schema, &self.table, &self.name]
            .into_iter()
            .skip_while(|part| part.is_empty())
            .map(String::as_str)
            .collect()
    }

    fn expr(&self) -> Expr {
        Expr::Column(self.to_path())
    }
}

/// The shard column Go keeps as `*model.ColumnInfo`; `None` is
/// `_tidb_rowid`.
#[derive(Clone)]
struct ShardColumnInfo {
    name: String,
    field_type: FieldType,
}

/// Go `*ast.TableName` with its `TableSource.AsName`.
#[derive(Clone)]
struct TableSource {
    schema: String,
    name: String,
    as_name: String,
}

impl TableSource {
    fn from_ref(table: &TableRef) -> Option<Self> {
        let (schema, name) = match table.name.as_slice() {
            [schema, name] => (schema.to_string(), name.to_string()),
            [name] => (String::new(), name.to_string()),
            _ => return None,
        };
        Some(Self {
            schema,
            name,
            as_name: table.alias.as_deref().unwrap_or_default().to_owned(),
        })
    }
}

fn plain_error(message: impl Into<String>) -> DriverError {
    DriverError::unsupported(message.into())
}

fn lower(value: &str) -> String {
    tidb_hack::go_to_lower(value)
}

/// One BATCH statement between the statements its host runs for it.
///
/// Go `HandleNonTransactionalDML` reads the shard column with
/// `se.ExecuteInternal` and runs every job with `se.ExecuteStmt`: each is a
/// statement of its own, so an auto-committed job publishes its writes before
/// the next job reads, and a later job's failure leaves earlier ones
/// committed. Only the host can run a statement through its transaction
/// lifecycle, so the session hands each one out as a
/// [`NonTransactionalStep`] and takes its outcome back as a
/// [`NonTransactionalInput`].
struct NonTransactionalDml {
    stmt: BatchDmlStmt,
    read_staleness: Option<String>,
    /// `tidb_dml_type`, to restore, when it was `bulk`.
    dml_type: Option<String>,
    shard_select_overrides: Option<(Option<String>, Option<String>)>,
    /// Go `SessionVars.InNonTransactionalDML` before the statement.
    in_non_transactional_dml: bool,
    phase: NonTransactionalPhase,
}

enum NonTransactionalPhase {
    Start,
    ShardSelect {
        table_name: TableSource,
        shard_column_info: Option<ShardColumnInfo>,
        max_chunk_size: usize,
    },
    Jobs(Box<JobRun>),
    Finished,
}

/// Go `runJobs`'s worker state over the built jobs.
struct JobRun {
    jobs: Vec<Job>,
    shard_column: ColumnName,
    shard_column_type: FieldType,
    original_condition: Option<Expr>,
    redact: String,
    ignore_error: bool,
    next: usize,
    split_statements: Vec<String>,
}

/// The outcome of the step the host last ran.
enum NonTransactionalInput {
    /// The first step: nothing has run yet.
    Start,
    /// The shard SELECT's rows, or why it failed.
    ShardRows(Result<Vec<Vec<Datum>>, DriverError>),
    /// Whether the job statement succeeded.
    JobDone(Result<(), DriverError>),
}

/// What the host runs next for a BATCH statement.
enum NonTransactionalStep {
    /// The shard column SELECT (Go `ExecuteInternal`); its rows come back as
    /// [`NonTransactionalInput::ShardRows`].
    ShardSelect(String),
    /// One job's DML as a statement of its own (Go `ExecuteStmt`); its
    /// outcome comes back as [`NonTransactionalInput::JobDone`]. The tree is
    /// what runs: its text does not carry every shard value.
    Job(String, tidb_ast::Stmt),
    /// The statement's own answer.
    Done(StmtOutput),
}

/// Go `HandleNonTransactionalDML` on `host`, whose session `session` answers:
/// `shard_rows` runs the shard column SELECT (Go `ExecuteInternal`) and `job`
/// one job's DML as a statement of its own (Go `ExecuteStmt`).
pub(crate) fn handle_non_transactional_dml<H>(
    host: &mut H,
    stmt: &BatchDmlStmt,
    session: impl Fn(&mut H) -> &mut Session,
    shard_rows: impl Fn(&mut H, &str) -> Result<Vec<Vec<Datum>>, DriverError>,
    job: impl Fn(&mut H, &str, tidb_ast::Stmt) -> Result<(), DriverError>,
) -> Result<StmtOutput, DriverError> {
    let mut dml = session(host).begin_non_transactional_dml(stmt);
    let mut input = NonTransactionalInput::Start;
    let outcome = loop {
        input = match session(host).non_transactional_step(&mut dml, input) {
            Err(error) => break Err(error),
            Ok(NonTransactionalStep::Done(output)) => break Ok(output),
            Ok(NonTransactionalStep::ShardSelect(sql)) => NonTransactionalInput::ShardRows(shard_rows(host, &sql)),
            Ok(NonTransactionalStep::Job(sql, stmt)) => NonTransactionalInput::JobDone(job(host, &sql, stmt)),
        };
    };
    session(host).finish_non_transactional_dml(dml);
    outcome
}

impl Session {
    /// Go `HandleNonTransactionalDML` with every step run by this session
    /// itself.
    pub(crate) fn handle_non_transactional_dml(
        &mut self,
        stmt: &BatchDmlStmt,
    ) -> Result<StmtOutput, DriverError> {
        handle_non_transactional_dml(
            self,
            stmt,
            |session| session,
            |session, sql| match session.run_with_columns(sql)? {
                StmtOutput::Rows { rows, .. } => Ok(rows),
                _ => Err(plain_error("Non-transactional DML, expecting 1 record set, but got 0")),
            },
            |session, sql, stmt| {
                session.reset_context_of_parsed_stmt(sql, &stmt)?;
                session.run_with_columns_parsed(stmt, sql).map(|_| ())
            },
        )
    }

    /// Opens one BATCH statement. Every opened statement must reach
    /// [`Self::finish_non_transactional_dml`], which restores the variables
    /// the statement overrides.
    fn begin_non_transactional_dml(&mut self, stmt: &BatchDmlStmt) -> NonTransactionalDml {
        // NT-DML is a write operation and should not be affected by
        // read_staleness, which is supposed to affect only SELECT.
        let read_staleness = self.override_system_var("tidb_read_staleness", "0");
        // Go `SessionVars.BulkDMLEnabled = false`: the split statements are
        // the batches, so none of them runs as pipelined DML.
        let dml_type = self
            .vars
            .bulk_dml_enabled()
            .then(|| self.override_system_var("tidb_dml_type", "standard"))
            .flatten();
        // Go `HandleNonTransactionalDML`: the statement and its internal
        // statements are non-transactional DML.
        let in_non_transactional_dml = std::mem::replace(&mut self.vars.in_non_transactional_dml, true);
        NonTransactionalDml {
            stmt: stmt.clone(),
            read_staleness,
            dml_type,
            in_non_transactional_dml,
            shard_select_overrides: None,
            phase: NonTransactionalPhase::Start,
        }
    }

    /// Closes one BATCH statement, restoring the variables it overrode.
    fn finish_non_transactional_dml(&mut self, mut dml: NonTransactionalDml) {
        self.restore_shard_select_overrides(&mut dml);
        self.restore_system_var("tidb_read_staleness", dml.read_staleness);
        self.restore_system_var("tidb_dml_type", dml.dml_type);
        self.vars.in_non_transactional_dml = dml.in_non_transactional_dml;
    }

    /// Advances the statement by the outcome of the last step.
    fn non_transactional_step(
        &mut self,
        dml: &mut NonTransactionalDml,
        input: NonTransactionalInput,
    ) -> Result<NonTransactionalStep, DriverError> {
        let phase = std::mem::replace(&mut dml.phase, NonTransactionalPhase::Finished);
        match (phase, input) {
            (NonTransactionalPhase::Start, NonTransactionalInput::Start) => {
                self.start_non_transactional_dml(dml)
            }
            (
                NonTransactionalPhase::ShardSelect {
                    table_name,
                    shard_column_info,
                    max_chunk_size,
                },
                NonTransactionalInput::ShardRows(rows),
            ) => {
                // Go `buildShardJobs` restores `SelectLimit` right after the
                // shard SELECT, and `MaxExecutionTime` only when it returns.
                let max_execution_time = match dml.shard_select_overrides.take() {
                    Some((select_limit, max_execution_time)) => {
                        self.restore_system_var("sql_select_limit", select_limit);
                        Some(max_execution_time)
                    }
                    None => None,
                };
                let mut jobs = rows.and_then(|rows| {
                    build_shard_jobs(&dml.stmt, rows, shard_column_info.as_ref(), max_chunk_size)
                });
                if jobs.is_ok() {
                    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/session/CheckMaxExecutionTime", |value| {
                        if value.bool() && self.vars.max_execution_time() > 0 {
                            jobs = Err(plain_error("injected max execution time exceeded error"));
                        }
                    });
                }
                if let Some(max_execution_time) = max_execution_time {
                    self.restore_system_var("max_execution_time", max_execution_time);
                }
                let jobs = jobs?;
                let run = self.prepare_non_transactional_jobs(jobs, &dml.stmt, &table_name)?;
                self.advance_non_transactional_jobs(dml, run)
            }
            (NonTransactionalPhase::Jobs(mut run), NonTransactionalInput::JobDone(outcome)) => {
                let index = run.next;
                // collect errors
                let mut outcome = outcome;
                tidb_failpoint::inject("github.com/pingcap/tidb/pkg/session/batchDMLError", |value| {
                    if value.bool() {
                        outcome = Err(plain_error("injected batch(non-transactional) DML error"));
                    }
                });
                let job = &mut run.jobs[index];
                let sql = Field::new("dmlSQL", Value::Str(tidb_parser::normalize(&job.sql, self.redact_mode())));
                let [id, size] = [("jobID", job.job_id), ("jobSize", job.job_size)]
                    .map(|(name, value)| Field::new(name, Value::U64(value as u64)));
                match outcome {
                    Ok(_) => {
                        self.logger().info("Non-transactional DML SQL finished successfully", &[id, size, sql]);
                    }
                    Err(error) => {
                        let sql = Field { key: "job".to_owned(), ..sql };
                        let fields = [sql, tidb_logutil::zap_error(error.error_string()), id, size];
                        self.logger().info("Non-transactional DML SQL failed", &fields);
                        job.err = Some(error);
                    }
                }
                run.next += 1;
                if let Some(error) = non_transactional_job_failure(&run, index) {
                    return Err(error);
                }
                self.advance_non_transactional_jobs(dml, run)
            }
            _ => Err(plain_error(
                "a non-transactional DML step answered out of order",
            )),
        }
    }

    fn start_non_transactional_dml(
        &mut self,
        dml: &mut NonTransactionalDml,
    ) -> Result<NonTransactionalStep, DriverError> {
        let stmt = &mut dml.stmt;
        self.preprocess_non_transactional_dml(stmt)?;
        self.check_non_transactional_constraint(stmt)?;

        let (table_name, select_sql, shard_column_info, table_sources) =
            self.build_non_transactional_select_sql(stmt)?;
        self.check_constraint_with_shard_column(
            stmt,
            &table_name,
            shard_column_info.as_ref(),
            &table_sources,
        )?;
        self.check_masked_shard_column(&table_name, shard_column_info.as_ref())?;

        let max_chunk_size = self.max_chunk_size_for_non_transactional_dml();
        if stmt.dry_run == BatchDmlDryRun::Query {
            return Ok(NonTransactionalStep::Done(dry_run_results(
                stmt.dry_run,
                vec![select_sql],
            )));
        }
        // A NT-DML is not a SELECT: the SelectLimit must not cut the read,
        // and as a write it takes no max execution time.
        let select_limit = self.override_system_var("sql_select_limit", &u64::MAX.to_string());
        let max_execution_time = self.override_system_var("max_execution_time", "0");
        dml.shard_select_overrides = Some((select_limit, max_execution_time));
        dml.phase = NonTransactionalPhase::ShardSelect {
            table_name,
            shard_column_info,
            max_chunk_size,
        };
        Ok(NonTransactionalStep::ShardSelect(select_sql))
    }

    fn restore_shard_select_overrides(&mut self, dml: &mut NonTransactionalDml) {
        if let Some((select_limit, max_execution_time)) = dml.shard_select_overrides.take() {
            self.restore_system_var("sql_select_limit", select_limit);
            self.restore_system_var("max_execution_time", max_execution_time);
        }
    }

    /// The part of Go `core.Preprocess` the split statements show: every
    /// table name of the DML is qualified by the current database (CTE names
    /// excepted), so the restored statements name `db`.`t`. A multi-table
    /// DELETE's target list is skipped, as Go's preprocessor skips
    /// `DeleteTableList`: its names may be aliases.
    fn preprocess_non_transactional_dml(&self, stmt: &mut BatchDmlStmt) -> Result<(), DriverError> {
        struct CteNames(Vec<String>);
        impl Visitor for CteNames {
            fn enter(&mut self, node: &mut dyn Any) -> bool {
                if let Some(with) = node.downcast_mut::<tidb_ast::WithClause>() {
                    self.0.extend(with.ctes.iter().map(|cte| lower(&cte.name)));
                }
                false
            }
            fn leave(&mut self, _node: &mut dyn Any) -> bool {
                true
            }
        }
        struct Qualify<'a> {
            current_db: &'a str,
            ctes: &'a [String],
        }
        impl Visitor for Qualify<'_> {
            fn enter(&mut self, node: &mut dyn Any) -> bool {
                if let Some(table) = node.downcast_mut::<TableRef>() {
                    if let [name] = table.name.as_slice() {
                        if !self.ctes.contains(&lower(name)) {
                            table.name.insert(0, self.current_db.to_owned());
                        }
                    }
                }
                false
            }
            fn leave(&mut self, _node: &mut dyn Any) -> bool {
                true
            }
        }

        let current_db = self.current_database().to_owned();
        let mut ctes = CteNames(Vec::new());
        accept_dml(&mut stmt.dml, &mut ctes);
        let needs_db = |path: &[tidb_ast::Name]| path.len() == 1 && !ctes.0.contains(&lower(&path[0]));
        let mut unqualified = false;
        {
            let mut finder = FindUnqualified {
                ctes: &ctes.0,
                found: false,
            };
            accept_dml(&mut stmt.dml, &mut finder);
            unqualified |= finder.found;
        }
        if let BatchDml::Insert(insert) = &stmt.dml {
            unqualified |= needs_db(&insert.table);
        }
        if unqualified && current_db.is_empty() {
            // Go `ErrNoDB`.
            return Err(DriverError::from(
                tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[]),
            ));
        }
        let mut qualify = Qualify {
            current_db: &current_db,
            ctes: &ctes.0,
        };
        accept_dml(&mut stmt.dml, &mut qualify);
        if let BatchDml::Insert(insert) = &mut stmt.dml {
            if needs_db(&insert.table) {
                insert.table.insert(0, current_db.clone());
            }
        }
        Ok(())
    }

    /// Go `checkConstraint`.
    fn check_non_transactional_constraint(&self, stmt: &BatchDmlStmt) -> Result<(), DriverError> {
        let autocommit = self.is_autocommit();
        let in_txn = self.in_transaction();
        if !(autocommit && !in_txn) {
            return Err(plain_error(format!(
                "non-transactional DML can only run in auto-commit mode. auto-commit:{autocommit}, inTxn:{in_txn}"
            )));
        }
        let dml_batch_size = self
            .vars
            .system_value("tidb_dml_batch_size")
            .ok()
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(0);
        if self.session_bool("tidb_enable_batch_dml", false)
            && dml_batch_size > 0
            && (self.session_bool("tidb_batch_delete", false)
                || self.vars.batch_insert())
        {
            return Err(plain_error(
                "can't run non-transactional DML with batch-dml",
            ));
        }
        if self.vars.read_consistency_is_weak() {
            return Err(plain_error(
                "can't run non-transactional under weak read consistency",
            ));
        }
        if self
            .vars
            .system_value("tidb_snapshot")
            .is_ok_and(|value| !value.is_empty())
        {
            return Err(plain_error(
                "can't do non-transactional DML when tidb_snapshot is set",
            ));
        }
        if self.vars.txn_read_ts() != 0 {
            // Preserve the pending read timestamp for the next statement.
            return Err(plain_error(
                "can't do non-transactional DML when tx_read_ts is set",
            ));
        }

        match &stmt.dml {
            BatchDml::Delete(delete) => {
                check_read_clauses(delete.limit.is_some(), !delete.order_by.is_empty())?;
                // Go `session_metrics.NonTransactionalDeleteCount.Inc()`.
                crate::session_metrics::NON_TRANSACTIONAL_DELETE_COUNT.inc();
                Ok(())
            }
            BatchDml::Update(update) => {
                check_read_clauses(update.limit.is_some(), !update.order_by.is_empty())?;
                // Go `session_metrics.NonTransactionalUpdateCount.Inc()`.
                crate::session_metrics::NON_TRANSACTIONAL_UPDATE_COUNT.inc();
                Ok(())
            }
            BatchDml::Insert(insert) => {
                let Some(source) = &insert.source else {
                    return Err(plain_error(
                        "Non-transactional insert supports insert select stmt only",
                    ));
                };
                let QueryStmt::Select(select) = &**source else {
                    return Err(plain_error(
                        "Non-transactional insert doesn't support non-select source",
                    ));
                };
                if select.from.is_none() {
                    return Err(plain_error("table reference is nil"));
                }
                check_read_clauses(select.limit.is_some(), !select.order_by.is_empty())?;
                // Go `session_metrics.NonTransactionalInsertCount.Inc()`.
                crate::session_metrics::NON_TRANSACTIONAL_INSERT_COUNT.inc();
                Ok(())
            }
        }
    }

    /// Go `HandleNonTransactionalDML`: "The shard boundaries are read by a
    /// SELECT of this session and then used as predicates on the stored
    /// values. Masked boundaries would match other rows, or none, while every
    /// job still reports success. A user who cannot select the shard column
    /// must not learn from this check that it has a policy: the boundary
    /// SELECT reports the privilege error."
    fn check_masked_shard_column(
        &mut self,
        table_name: &TableSource,
        shard_column_info: Option<&ShardColumnInfo>,
    ) -> Result<(), DriverError> {
        let Some(shard_column) = shard_column_info else {
            return Ok(());
        };
        let schema = if table_name.schema.is_empty() {
            self.current_database().to_owned()
        } else {
            table_name.schema.clone()
        };
        let column = lower(&shard_column.name);
        if !self.has_column_privilege(&lower(&schema), &lower(&table_name.name), &column, tidb_mysql::SelectPriv) {
            return Ok(());
        }
        let tbl_info = self.non_transactional_table(&schema, &table_name.name)?.meta();
        let Some(col_info) = tbl_info
            .read()
            .columns
            .iter_deref()
            .find(|col| col.read().name.lowercase() == column)
        else {
            return Ok(());
        };
        let ctx = tidb_executor::stmt_ctx_build::ResetContextOfStmt::statement_context(self, false);
        let unmasked = self.with_catalog_mut(|catalog| {
            tidb_planner::can_read_unmasked_column(catalog, &ctx, &tbl_info, &col_info)
                .map_err(tidb_executor::driver::planner_error_to_driver)
        })?;
        if unmasked {
            return Ok(());
        }
        Err(DriverError::Mysql(tidb_terror::MysqlError::unknown(format!(
            "Non-transactional DML, shard column {column} is masked for the current user by a masking policy. Please specify another shard column"
        ))))
    }

    /// Go `checkConstraintWithShardColumn`: in an UPDATE (or an INSERT's ON
    /// DUPLICATE KEY UPDATE) the shard column cannot be updated.
    fn check_constraint_with_shard_column(
        &self,
        stmt: &BatchDmlStmt,
        table_name: &TableSource,
        shard_column_info: Option<&ShardColumnInfo>,
        table_sources: &[TableSource],
    ) -> Result<(), DriverError> {
        match &stmt.dml {
            BatchDml::Update(update) => self.check_update_shard_column(
                &update.assignments,
                shard_column_info,
                table_name,
                table_sources,
                true,
            ),
            BatchDml::Insert(insert) => self.check_update_shard_column(
                &insert.on_duplicate,
                shard_column_info,
                table_name,
                table_sources,
                false,
            ),
            BatchDml::Delete(_) => Ok(()),
        }
    }

    /// Go `checkUpdateShardColumn`.
    fn check_update_shard_column(
        &self,
        assignments: &[Assignment],
        shard_column_info: Option<&ShardColumnInfo>,
        table_name: &TableSource,
        table_sources: &[TableSource],
        is_update: bool,
    ) -> Result<(), DriverError> {
        // If the table has an alias, the assignments use it.
        let mut aliased_table_name = lower(&table_name.name);
        for source in table_sources {
            if lower(&source.name) == aliased_table_name && !source.as_name.is_empty() {
                aliased_table_name = lower(&source.as_name);
            }
        }
        let Some(shard_column_info) = shard_column_info else {
            return Ok(());
        };
        let table_schema = lower(&table_name.schema);
        for assignment in assignments {
            let column = ColumnName::from_path(&assignment.col);
            let column_schema = lower(&column.schema);
            let same_db = column_schema == table_schema
                || (column_schema.is_empty() && table_schema == self.current_database());
            if !same_db {
                continue;
            }
            let same_table = lower(&column.table) == aliased_table_name
                || (is_update && table_sources.len() == 1);
            if !same_table {
                continue;
            }
            if lower(&column.name) == lower(&shard_column_info.name) {
                return Err(plain_error(
                    "Non-transactional DML, shard column cannot be updated",
                ));
            }
        }
        Ok(())
    }

    /// Go `buildSelectSQL`: the leftmost table, the SELECT reading its shard
    /// column (NULL values first), and the shard column itself.
    fn build_non_transactional_select_sql(
        &mut self,
        stmt: &mut BatchDmlStmt,
    ) -> Result<
        (
            TableSource,
            String,
            Option<ShardColumnInfo>,
            Vec<TableSource>,
        ),
        DriverError,
    > {
        let Some(join) = table_refs_join(&stmt.dml) else {
            return Err(plain_error("Non-transactional DML, table source not found"));
        };
        let mut table_sources = Vec::new();
        collect_table_sources_in_join(join, &mut table_sources)?;
        let Some(left_most) = table_sources.first().cloned() else {
            return Err(plain_error(
                "Non-transactional DML, no tables found in table refs",
            ));
        };

        let (shard_column_info, table_name) =
            self.select_shard_column(stmt, &table_sources, &left_most)?;

        let condition = match where_expr(&stmt.dml) {
            Some(condition) => condition.restore_with_flags(restore_flags()),
            None => "TRUE".to_owned(),
        };
        let shard_column_name = stmt
            .shard_column
            .as_deref()
            .map(ColumnName::from_path)
            .unwrap_or_default()
            .name;
        let db_name = self.database_original_name(&table_name.schema);
        // Assure NULL values are placed first.
        let select_sql = format!(
            "SELECT `{shard_column_name}` FROM `{db_name}`.`{}` WHERE {condition} ORDER BY IF(ISNULL(`{shard_column_name}`),0,1),`{shard_column_name}`",
            table_name.name
        );
        Ok((table_name, select_sql, shard_column_info, table_sources))
    }

    /// Go `selectShardColumn`.
    fn select_shard_column(
        &mut self,
        stmt: &mut BatchDmlStmt,
        table_sources: &[TableSource],
        left_most: &TableSource,
    ) -> Result<(Option<ShardColumnInfo>, TableSource), DriverError> {
        let (indexed, shard_column_info, selected) = if table_sources.len() == 1 {
            let table = self.non_transactional_table(&left_most.schema, &left_most.name)?;
            let (indexed, info) = match &stmt.shard_column {
                None => select_shard_column_automatically(stmt, &table, left_most)?,
                Some(path) => {
                    let name = lower(&ColumnName::from_path(path).name);
                    select_shard_column_by_given_name(&name, &table)?
                }
            };
            (indexed, info, left_most.clone())
        } else {
            let specified = stmt.shard_column.as_deref().map(ColumnName::from_path);
            match specified {
                None => {
                    let table = self.non_transactional_table(&left_most.schema, &left_most.name)?;
                    let (indexed, info) =
                        select_shard_column_automatically(stmt, &table, left_most)?;
                    (indexed, info, left_most.clone())
                }
                Some(column)
                    if !column.schema.is_empty()
                        && !column.table.is_empty()
                        && !column.name.is_empty() =>
                {
                    let (db, table, name) = (
                        lower(&column.schema),
                        lower(&column.table),
                        lower(&column.name),
                    );
                    // The specified table must be in the join.
                    let chosen = table_sources.iter().find(|source| {
                        let final_name = if source.as_name.is_empty() {
                            &source.name
                        } else {
                            &source.as_name
                        };
                        lower(&source.schema) == db && lower(final_name) == table
                    });
                    let Some(chosen) = chosen.cloned() else {
                        return Err(plain_error(format!(
                            "Non-transactional DML, shard column {db}.{table}.{name} is not in the tables involved in the join"
                        )));
                    };
                    let kv = self.non_transactional_table(&column.schema, &chosen.name)?;
                    let (indexed, info) = select_shard_column_by_given_name(&name, &kv)?;
                    (indexed, info, chosen)
                }
                Some(_) => {
                    return Err(plain_error(
                        "Non-transactional DML, shard column must be fully specified (i.e. `BATCH ON dbname.tablename.colname`) when multiple tables are involved",
                    ));
                }
            }
        };
        if !indexed {
            let name = stmt
                .shard_column
                .as_deref()
                .map(ColumnName::from_path)
                .unwrap_or_default()
                .name;
            return Err(plain_error(format!(
                "Non-transactional DML, shard column {} is not indexed",
                lower(&name)
            )));
        }
        Ok((shard_column_info, selected))
    }

    /// Go `InfoSchema().TableByName`.
    fn non_transactional_table(
        &mut self,
        schema: &str,
        name: &str,
    ) -> Result<std::sync::Arc<tidb_table::tables::TableCommon>, DriverError> {
        self.with_catalog_mut(|catalog| match catalog.table_in(schema, name) {
            Some(TableEntry::Kv(kv)) => Ok(std::sync::Arc::clone(kv)),
            _ => Err(DriverError::from(
                tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                    .gen_with_stack_by_args(&[(&schema).into(), (&name).into()]),
            )),
        })
    }

    /// `tnW.DBInfo.Name.O`: the database's name as it was created.
    fn database_original_name(&mut self, schema: &str) -> String {
        self.with_catalog_mut(|catalog| {
            Ok(catalog
                .database_names()
                .into_iter()
                .find(|name| name.go_lower_eq(schema)))
        })
        .ok()
        .flatten()
        .unwrap_or_else(|| schema.to_owned())
    }

    /// Go `runJobs`'s setup: the shard column's type every job bound is
    /// restored as, and the condition each job narrows.
    fn prepare_non_transactional_jobs(
        &mut self,
        jobs: Vec<Job>,
        stmt: &BatchDmlStmt,
        table_name: &TableSource,
    ) -> Result<Box<JobRun>, DriverError> {
        let shard_column = stmt
            .shard_column
            .as_deref()
            .map(ColumnName::from_path)
            .unwrap_or_default();
        let table = self.non_transactional_table(&table_name.schema, &table_name.name)?;
        let shard_column_type = match table
            .columns()
            .iter()
            .find(|column| lower(column.read().name.original()) == lower(&shard_column.name))
        {
            Some(column) => column.read().field_type.clone(),
            None if lower(&shard_column.name) == EXTRA_HANDLE_NAME => {
                FieldType::new(FieldTypeCode::LongLong)
            }
            None => {
                return Err(plain_error("Non-transactional DML, shard column not found"));
            }
        };
        let redact = self.vars.enable_redact_log().to_owned();
        let ignore_error = self.session_bool("tidb_nontransactional_ignore_error", false);
        Ok(Box::new(JobRun {
            jobs,
            shard_column,
            shard_column_type,
            original_condition: where_expr(&stmt.dml).cloned(),
            redact,
            ignore_error,
            next: 0,
            split_statements: Vec::new(),
        }))
    }

    /// Go `runJobs` when `KILL` cancelled the statement between two jobs: the
    /// jobs left do not run.
    fn non_transactional_worker_cancelled(
        &self,
        run: &JobRun,
        cancelled: tidb_gocontext::CtxError,
    ) -> DriverError {
        let mut fields = vec![
            Field::new("finished", Value::U64(run.next as u64)),
            Field::new("total", Value::U64(run.jobs.len() as u64)),
        ];
        let failed: Vec<Value> = run
            .jobs
            .iter()
            .filter_map(|job| {
                let error = job.err.as_ref()?.error_string();
                Some(Value::Str(format!("job:{}, error: {error}", job.describe(&run.redact))))
            })
            .collect();
        if failed.is_empty() {
            self.logger().warn("Non-transactional DML worker exit because context canceled. No errors", &fields);
        } else {
            fields.push(Field::new("errors found", Value::Array(failed)));
            self.logger().warn("Non-transactional DML worker exit because context canceled. Errors found", &fields);
        }
        plain_error(cancelled.to_string())
    }

    /// Go `runJobs`: the single-threaded worker over the jobs' key ranges,
    /// up to the next job the host has to run.
    fn advance_non_transactional_jobs(
        &self,
        dml: &mut NonTransactionalDml,
        mut run: Box<JobRun>,
    ) -> Result<NonTransactionalStep, DriverError> {
        let total = run.jobs.len();
        while run.next < total {
            let index = run.next;
            if let Some(cancelled) = self.session_memory.context().err() {
                return Err(self.non_transactional_worker_cancelled(&run, cancelled));
            }
            let JobRun {
                jobs,
                shard_column,
                shard_column_type,
                original_condition,
                redact,
                ..
            } = &mut *run;
            if dml.stmt.dry_run == BatchDmlDryRun::SplitDml {
                if index == 0 || index + 1 == total {
                    let split = do_one_job(
                        &mut jobs[index],
                        &mut dml.stmt,
                        shard_column,
                        shard_column_type,
                        original_condition.as_ref(),
                    );
                    run.split_statements.extend(split);
                }
            } else if let Some(sql) = do_one_job(
                &mut jobs[index],
                &mut dml.stmt,
                shard_column,
                shard_column_type,
                original_condition.as_ref(),
            ) {
                let job = &mut jobs[index];
                job.sql = sql;
                self.logger().info(
                    "start a Non-transactional DML",
                    &[
                        Field::new("job", Value::Str(job.describe(redact))),
                        Field::new("totalJobCount", Value::U64(total as u64)),
                    ],
                );
                let text = format!("/* job {}/{total} */ {}", job.job_id, job.sql);
                dml.phase = NonTransactionalPhase::Jobs(run);
                return Ok(NonTransactionalStep::Job(text, dml_stmt(&dml.stmt.dml)));
            }
            run.next += 1;
            if let Some(error) = non_transactional_job_failure(&run, index) {
                return Err(error);
            }
        }
        if dml.stmt.dry_run == BatchDmlDryRun::SplitDml {
            return Ok(NonTransactionalStep::Done(dry_run_results(
                dml.stmt.dry_run,
                std::mem::take(&mut run.split_statements),
            )));
        }
        self.build_execute_results(&run.jobs)
            .map(NonTransactionalStep::Done)
    }

    /// Go `buildExecuteResults`.
    fn build_execute_results(&self, jobs: &[Job]) -> Result<StmtOutput, DriverError> {
        let failed = jobs
            .iter()
            .filter(|job| job.err.is_some())
            .collect::<Vec<_>>();
        if failed.is_empty() {
            return Ok(StmtOutput::Rows {
                columns: vec![
                    (
                        "number of jobs".to_owned(),
                        FieldType::new(FieldTypeCode::Long),
                    ),
                    (
                        "job status".to_owned(),
                        FieldType::new(FieldTypeCode::String),
                    ),
                ],
                rows: vec![vec![
                    Datum::Int(i64::try_from(jobs.len()).unwrap_or(i64::MAX)),
                    Datum::new_string_datum("all succeeded"),
                ]],
            });
        }
        // tidb_nontransactional_ignore_error must be set.
        let redact = self.vars.enable_redact_log().to_owned();
        let mut errors = String::new();
        for job in &failed {
            let error = job.err.as_ref().expect("a failed job has an error");
            errors.push_str(&format!(
                "{}, {};\n",
                job.describe(&redact),
                error.error_string()
            ));
        }
        // The answer has room for the first few only.
        self.logger().error(
            "Non-transactional DML failed",
            &[
                Field::new("num_failed_jobs", Value::U64(failed.len() as u64)),
                Field::new("failed_jobs", Value::Str(errors.clone())),
            ],
        );
        // Go `errStr[:min(500, len(errStr)-1)]`.
        let shown = tidb_hack::raw_bytes::byte_prefix(&errors[..errors.len() - 1], 500).0;
        Err(plain_error(format!(
            "{}/{} jobs failed in the non-transactional DML: {shown}, ...(more in logs)",
            failed.len(),
            jobs.len(),
        )))
    }

    /// The chunk size Go's shard SELECT record set returns its rows in.
    fn max_chunk_size_for_non_transactional_dml(&self) -> usize {
        self.vars
            .system_value("tidb_max_chunk_size")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(1024)
    }

    /// Sets a session variable for the statement, returning its value to
    /// restore.
    fn override_system_var(&mut self, name: &str, value: &str) -> Option<String> {
        let previous = self.vars.system_value(name).ok()?.into_owned();
        self.vars
            .set_system_var_without_validation(name, value.to_owned())
            .ok()?;
        Some(previous)
    }

    fn restore_system_var(&mut self, name: &str, previous: Option<String>) {
        if let Some(previous) = previous {
            let _ = self.vars.set_system_var_without_validation(name, previous);
        }
    }
}

/// Go `buildShardJobs` over the shard SELECT's rows, read in `max_chunk_size`
/// chunks as Go's record set returns them: jobs of about `LIMIT` rows whose
/// bounds never split one shard value.
fn build_shard_jobs(
    stmt: &BatchDmlStmt,
    rows: Vec<Vec<Datum>>,
    shard_column_info: Option<&ShardColumnInfo>,
    max_chunk_size: usize,
) -> Result<Vec<Job>, DriverError> {
    let collation = shard_column_info
        .map(|info| info.field_type.collation())
        // Go `collate.GetCollator("")` for `_tidb_rowid`.
        .unwrap_or(tidb_charset::Collation::Binary);
    let batch_size = usize::try_from(stmt.limit).unwrap_or(usize::MAX);
    if batch_size == 0 {
        return Err(plain_error(
            "Non-transactional DML, batch size should be positive",
        ));
    }
    let mut job_count = 0;
    let mut jobs: Vec<Job> = Vec::new();
    let mut current_size = 0;
    let mut current_start = Datum::Null;
    let mut current_end = Datum::Null;
    let append_job = |jobs: &mut Vec<Job>, id, start, end, size| {
        jobs.push(Job {
            start,
            end,
            err: None,
            job_id: id,
            job_size: size,
            sql: String::new(),
        });
    };
    for chunk in rows.chunks(max_chunk_size.max(1)) {
        if !jobs.is_empty() && chunk.len() + current_size < batch_size {
            // Not enough data for a batch.
            current_size += chunk.len();
            current_end = chunk.last().map(|row| row[0].clone()).unwrap_or_default();
            continue;
        }
        for row in chunk {
            let value = row[0].clone();
            if current_size == 0 {
                current_start = value.clone();
            }
            if current_size >= batch_size {
                let ordering = value
                    .compare(&current_end, collation)
                    .map_err(|error| plain_error(error.to_string()))?;
                if ordering != std::cmp::Ordering::Equal {
                    job_count += 1;
                    append_job(
                        &mut jobs,
                        job_count,
                        current_start.clone(),
                        current_end.clone(),
                        current_size,
                    );
                    current_size = 0;
                    current_start = value.clone();
                }
            }
            current_end = value;
            current_size += 1;
        }
    }
    // There's remaining work.
    if current_size > 0 {
        append_job(
            &mut jobs,
            job_count + 1,
            current_start,
            current_end,
            current_size,
        );
    }
    Ok(jobs)
}

/// `runJobs`'s verdict on one finished job: the error the statement fails
/// with, or `None` to go on.
fn non_transactional_job_failure(run: &JobRun, index: usize) -> Option<DriverError> {
    let total = run.jobs.len();
    let job = &run.jobs[index];
    let error = job.err.as_ref()?;
    // If the first job failed, there is a large chance that all jobs will
    // fail, so return early. Go annotates the cause, which its server strips
    // before the client sees it.
    if index == 0 {
        return Some(error.clone());
    }
    if run.ignore_error {
        return None;
    }
    let failure = crate::session_errors::ERR_NON_TRANSACTIONAL_JOB_FAILURE.gen_with_stack_by_args(&[
        (job.job_id as i64).into(),
        (total as i64).into(),
        job.start.string().into(),
        job.end.string().into(),
        job.describe(&run.redact).into(),
        error.error_string().into(),
    ]);
    Some(DriverError::from(failure))
}

/// Go `checkReadClauses`.
fn check_read_clauses(has_limit: bool, has_order: bool) -> Result<(), DriverError> {
    if has_limit {
        return Err(plain_error(
            "Non-transactional statements don't support limit",
        ));
    }
    if has_order {
        return Err(plain_error(
            "Non-transactional statements don't support order by",
        ));
    }
    Ok(())
}

/// Go `selectShardColumnByGivenName`.
fn select_shard_column_by_given_name(
    shard_column_name: &str,
    table: &tidb_table::tables::TableCommon,
) -> Result<(bool, Option<ShardColumnInfo>), DriverError> {
    let has_clustered_index =
        table.pk_handle_offset().is_some() || !table.common_handle_offsets().is_empty();
    if shard_column_name == EXTRA_HANDLE_NAME && !has_clustered_index {
        return Ok((true, None));
    }
    let Some((offset, column)) = table
        .columns()
        .iter()
        .enumerate()
        .find(|(_, column)| lower(column.read().name.original()) == shard_column_name)
    else {
        return Err(plain_error(format!(
            "shard column {shard_column_name} not found"
        )));
    };
    let info = ShardColumnInfo {
        name: column.read().name.original().to_owned(),
        field_type: column.read().field_type.clone(),
    };
    // An integer handle.
    if table.is_clustered_handle_column(offset) {
        return Ok((true, Some(info)));
    }
    // Only the first column of a visible index is checked.
    let indexed = table
        .indexes()
        .iter()
        .any(|index| (!index.read().invisible) && index.column_offsets.first() == Some(&offset));
    Ok((indexed, Some(info)))
}

/// Go `selectShardColumnAutomatically`: the integer handle, a one-column
/// clustered primary key, or `_tidb_rowid`, written back into the statement
/// (qualified by the table's alias, so an alias works).
fn select_shard_column_automatically(
    stmt: &mut BatchDmlStmt,
    table: &tidb_table::tables::TableCommon,
    table_name: &TableSource,
) -> Result<(bool, Option<ShardColumnInfo>), DriverError> {
    let column_info = |offset: usize| {
        table.columns().get(offset).map(|column| ShardColumnInfo {
            name: column.read().name.original().to_owned(),
            field_type: column.read().field_type.clone(),
        })
    };
    let shard_column_info = if let Some(offset) = table.pk_handle_offset() {
        column_info(offset)
    } else if !table.common_handle_offsets().is_empty() {
        let Some(primary) = table.indexes().iter().find(|index| index.clustered_primary) else {
            return Err(plain_error(
                "Non-transactional DML, the clustered index is not found",
            ));
        };
        // A clustered index of several columns cannot be a shard column.
        let [offset] = primary.column_offsets.as_slice() else {
            return Err(plain_error(
                "Non-transactional DML, the clustered index contains multiple columns. Please specify a shard column",
            ));
        };
        column_info(*offset)
    } else {
        None
    };
    let shard_column_name = shard_column_info
        .as_ref()
        .map_or_else(|| EXTRA_HANDLE_NAME.to_owned(), |info| lower(&info.name));
    let output_table_name = if table_name.as_name.is_empty() {
        table_name.name.clone()
    } else {
        table_name.as_name.clone()
    };
    stmt.shard_column = Some(
        ColumnName {
            schema: table_name.schema.clone(),
            table: output_table_name,
            name: shard_column_name,
        }
        .to_path(),
    );
    Ok((true, shard_column_info))
}

/// Go `doOneJob`: the job's statement, the DML's condition narrowed to the
/// job's range. Returns the SQL to run (or the dry-run example), or `None`
/// with the job's error set when the range cannot be restored.
fn do_one_job(
    job: &mut Job,
    stmt: &mut BatchDmlStmt,
    shard_column: &ColumnName,
    shard_column_type: &FieldType,
    original_condition: Option<&Expr>,
) -> Option<String> {
    let column = || Box::new(shard_column.expr());
    let value = |datum: &Datum| value_expr(datum, shard_column_type);
    let restored = (|| {
        let condition = if job.start.is_null() {
            let is_null = Expr::Is {
                expr: column(),
                not: false,
                target: tidb_ast::IsTarget::Null,
            };
            if job.end.is_null() {
                // `where x is null`
                is_null
            } else {
                // `where (x <= job.end) || (x is null)`
                Expr::Binary(
                    BinaryOp::LogicOr,
                    Box::new(Expr::Binary(
                        BinaryOp::Le,
                        column(),
                        Box::new(value(&job.end)?),
                    )),
                    Box::new(is_null),
                )
            }
        } else {
            // A normal `where x between start and end`.
            Expr::Between {
                expr: column(),
                low: Box::new(value(&job.start)?),
                high: Box::new(value(&job.end)?),
                not: false,
            }
        };
        let condition = match original_condition {
            None => condition,
            Some(original) => Expr::Binary(
                BinaryOp::LogicAnd,
                Box::new(condition),
                Box::new(original.clone()),
            ),
        };
        set_where_expr(&mut stmt.dml, condition);
        Some(dml_stmt(&stmt.dml).restore_with_flags(restore_flags()))
    })();
    if restored.is_none() {
        job.err = Some(plain_error(
            "Failed to restore the DML statement, probably because of unsupported type of the shard column",
        ));
    }
    restored
}

/// Go's `driver.ValueExpr` of a job bound: the shard value itself, typed as
/// the shard column, and its text.
fn value_expr(datum: &Datum, field_type: &FieldType) -> Option<Expr> {
    Some(Expr::Value(tidb_ast::ValueExpr {
        value: tidb_ast::ParamValue::new(tidb_expr::ValueExprDatum {
            datum: datum.clone(),
            field_type: field_type.clone(),
        }),
        restored: value_literal(datum, field_type)?.restore_with_flags(restore_flags()),
    }))
}

/// The literal Go `driver.ValueExpr.Restore` writes for a job bound. `None`
/// is Go's "Not implemented" for the kinds it cannot restore.
fn value_literal(datum: &Datum, field_type: &FieldType) -> Option<Expr> {
    Some(match datum {
        Datum::Null => Expr::Null,
        Datum::Int(value) => {
            if field_type.has_flag(tidb_datatype::FieldTypeFlags::IS_BOOLEAN) {
                Expr::Bool(*value > 0)
            } else {
                Expr::Int(tidb_ast::ToSmolStr::to_smolstr(&value))
            }
        }
        Datum::UInt(value) => Expr::Int(tidb_ast::ToSmolStr::to_smolstr(&value)),
        Datum::Real(value) => Expr::Float(*value),
        // Go `strconv.FormatFloat(n.GetFloat64(), 'e', -1, 32)`: the shortest
        // text of the 32-bit value, which that text's 64-bit value prints as.
        Datum::Float32(value) => Expr::Float((*value as f32).to_string().parse().ok()?),
        Datum::String(value) => {
            Expr::RawString(String::from_utf8_lossy(value.bytes()).into_owned())
        }
        Datum::Bytes(value) => Expr::RawString(String::from_utf8_lossy(value).into_owned()),
        Datum::Decimal(value) => Expr::Decimal(tidb_ast::ToSmolStr::to_smolstr(&value)),
        Datum::BinaryLiteral(value) => {
            if field_type.is_unsigned() {
                Expr::Hex(tidb_goruntime::go_hex::encode_to_string(value.as_bytes()).into())
            } else {
                Expr::Decimal(value.to_bit_literal_string(true).into())
            }
        }
        Datum::Duration(value) => Expr::RawString(value.to_string()),
        Datum::Time(value) => Expr::RawString(value.to_string()),
        Datum::Enum(..)
        | Datum::Bit(_)
        | Datum::Set(..)
        | Datum::Json(_)
        | Datum::Raw(_)
        | Datum::MinNotNull
        | Datum::MaxValue
        | Datum::VectorFloat32(_) => return None,
    })
}


/// Go `buildDryRunResults`.
fn dry_run_results(dry_run: BatchDmlDryRun, results: Vec<String>) -> StmtOutput {
    let field_name = if dry_run == BatchDmlDryRun::SplitDml {
        "split statement examples"
    } else {
        "query statement"
    };
    StmtOutput::Rows {
        columns: vec![(field_name.to_owned(), FieldType::new(FieldTypeCode::String))],
        rows: results
            .into_iter()
            .map(|result| vec![Datum::new_string_datum(result)])
            .collect(),
    }
}

/// Go `ShardableDMLStmt.TableRefsJoin`.
fn table_refs_join(dml: &BatchDml) -> Option<JoinView<'_>> {
    match dml {
        BatchDml::Update(update) => Some(match &update.kind {
            UpdateKind::Single(table) => JoinView::Table(table),
            UpdateKind::Multi { from, .. } => JoinView::Join(from),
        }),
        BatchDml::Delete(delete) => Some(match &delete.kind {
            DeleteKind::Single(table) => JoinView::Table(table),
            DeleteKind::Multi { from, .. } => JoinView::Join(from),
        }),
        BatchDml::Insert(insert) => match insert.source.as_deref() {
            Some(QueryStmt::Select(select)) => select.from.as_ref().map(JoinView::Join),
            _ => None,
        },
    }
}

/// A DML's table refs: one table, or a join.
#[derive(Clone, Copy)]
enum JoinView<'a> {
    Table(&'a TableRef),
    Join(&'a Join),
}

/// Go `collectTableSourcesInJoin`.
fn collect_table_sources_in_join(
    node: JoinView<'_>,
    table_sources: &mut Vec<TableSource>,
) -> Result<(), DriverError> {
    match node {
        JoinView::Table(table) => {
            let Some(source) = TableSource::from_ref(table) else {
                return Err(plain_error(
                    "Non-transactional DML, table name not found in join",
                ));
            };
            table_sources.push(source);
        }
        JoinView::Join(join) => {
            collect_join_node(&join.left, table_sources)?;
            if let Some(right) = &join.right {
                collect_join_node(right, table_sources)?;
            }
        }
    }
    Ok(())
}

fn collect_join_node(
    node: &JoinNode,
    table_sources: &mut Vec<TableSource>,
) -> Result<(), DriverError> {
    match node {
        JoinNode::Table(table) => {
            collect_table_sources_in_join(JoinView::Table(table), table_sources)
        }
        JoinNode::Join(join) => collect_table_sources_in_join(JoinView::Join(join), table_sources),
        _ => Err(plain_error(
            "Non-transactional DML, table name not found in join",
        )),
    }
}

/// Go `ShardableDMLStmt.WhereExpr`.
fn where_expr(dml: &BatchDml) -> Option<&Expr> {
    match dml {
        BatchDml::Update(update) => update.where_clause.as_ref(),
        BatchDml::Delete(delete) => delete.where_clause.as_ref(),
        BatchDml::Insert(insert) => match insert.source.as_deref() {
            Some(QueryStmt::Select(select)) => select.where_clause.as_ref(),
            _ => None,
        },
    }
}

/// Go `ShardableDMLStmt.SetWhereExpr`.
fn set_where_expr(dml: &mut BatchDml, condition: Expr) {
    match dml {
        BatchDml::Update(update) => update.where_clause = Some(condition),
        BatchDml::Delete(delete) => delete.where_clause = Some(condition),
        BatchDml::Insert(insert) => {
            if let Some(source) = insert.source.as_mut() {
                if let QueryStmt::Select(select) = &mut **source {
                    select.where_clause = Some(condition);
                }
            }
        }
    }
}

/// The inner DML as a statement of its own.
fn dml_stmt(dml: &BatchDml) -> tidb_ast::Stmt {
    let stmt = match dml.clone() {
        BatchDml::Insert(insert) => tidb_ast::DmlStmt::Insert(insert),
        BatchDml::Update(update) => tidb_ast::DmlStmt::Update(update),
        BatchDml::Delete(delete) => tidb_ast::DmlStmt::Delete(delete),
    };
    tidb_ast::Stmt::Dml(tidb_ast::NodeBox::new(stmt))
}

fn accept_dml<V: Visitor>(dml: &mut BatchDml, visitor: &mut V) {
    match dml {
        BatchDml::Insert(insert) => {
            Visitable::accept(&mut **insert, visitor);
        }
        BatchDml::Update(update) => {
            Visitable::accept(&mut **update, visitor);
        }
        BatchDml::Delete(delete) => {
            Visitable::accept(&mut **delete, visitor);
        }
    }
}

/// Whether the DML names a table without a database.
struct FindUnqualified<'a> {
    ctes: &'a [String],
    found: bool,
}

impl Visitor for FindUnqualified<'_> {
    fn enter(&mut self, node: &mut dyn Any) -> bool {
        if let Some(table) = node.downcast_mut::<TableRef>() {
            if let [name] = table.name.as_slice() {
                self.found |= !self.ctes.contains(&lower(name));
            }
        }
        false
    }

    fn leave(&mut self, _node: &mut dyn Any) -> bool {
        true
    }
}
