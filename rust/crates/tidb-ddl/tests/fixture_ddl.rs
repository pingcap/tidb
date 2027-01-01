// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.

//! Go's DDL executor over the fixture meta store: the statement methods are
//! the server's (`tidb_ddl::executor`, reached through `Executor::execute_ddl`
//! as `DDLExec.Next` reaches them), with `DoDDLJobWrapper` either running the
//! job's steps to completion in-process or handing the built job back.

use tidb_goruntime::sync::Mutex;

use tidb_ddl::cluster_ddl::{DdlContext, DdlWrite};
use tidb_ddl::executor::StatementMeta;
use tidb_ddl::real_tikv_ddl::ClusterDdlReport;
use tidb_ddl::{Executor as _, ExecutorStore};
use tidb_ddl_build::plan_error::DdlPlanError;
use tidb_ddl_build::session_context::DdlSessionContext;
use tidb_ddl_jobsubmit::JobSpec;
use tidb_infoschema::cluster_catalog::load_info_schema;
use tidb_terror::MysqlError;

use crate::cluster_ddl_source::{apply, run_inserted_job, MetaStore};

/// What a fixture DDL statement came to.
#[derive(Clone, Debug)]
pub(crate) enum DdlPlan {
    /// Nothing to change (`IF [NOT] EXISTS` satisfied, a no-op option): no
    /// job runs and no schema version is spent.
    AlreadySatisfied {
        /// What was already true.
        detail: String,
        /// The warnings the statement raises anyway.
        warnings: Vec<tidb_context::SqlWarn>,
    },
    /// The job's committed writes, in order.
    Write(Box<DdlWrite>),
}

/// One DDL statement as a session issues it: parsed, with the session's
/// current database and statement context.
pub(crate) struct Ddl {
    pub(crate) stmt: tidb_ast::Stmt,
    pub(crate) current_db: String,
    pub(crate) context: DdlContext,
}

impl Ddl {
    /// The parsed `stmt` in `current_db` under `context`.
    pub(crate) fn of(
        stmt: &tidb_ast::Stmt,
        current_db: &str,
        context: &tidb_sessionctx::StmtContext,
    ) -> Self {
        Self {
            stmt: stmt.clone(),
            current_db: current_db.to_owned(),
            context: std::sync::Arc::new(context.clone()),
        }
    }

    /// `sql` in `current_db` under `context`.
    pub(crate) fn new(sql: &str, current_db: &str, context: &tidb_sessionctx::StmtContext) -> Self {
        Self {
            stmt: tidb_parser::parse(sql)
                .unwrap_or_else(|error| panic!("the fixture SQL parses: {sql}: {error:?}")),
            current_db: current_db.to_owned(),
            context: std::sync::Arc::new(context.clone()),
        }
    }
}

/// What `DoDDLJobWrapper` does with a built job.
#[derive(Clone, Copy, PartialEq)]
enum Submit {
    /// Insert the job and run its steps until it finishes.
    Run,
    /// Hand the admitted job back unsubmitted.
    Capture,
}

/// The last statement's outcome beyond its report.
enum Outcome {
    /// The job's committed writes, in order.
    Ran(DdlWrite),
    /// The admitted job, not submitted.
    Captured(Box<JobSpec>),
    /// The executor's or the job's refusal, as the planner raised it.
    Refused(DdlPlanError),
}

/// The fixture's DDL executor.
pub(crate) struct FixtureDdl<'a> {
    store: Mutex<&'a mut MetaStore>,
    start_ts: u64,
    tiflash_stores: u64,
    upgrading: bool,
    submit: Submit,
    /// What every submitted job fails with.
    job_error: Option<MysqlError>,
    /// The submitted jobs' actions, in order.
    submitted: Mutex<Vec<tidb_model::ActionType>>,
    outcome: Mutex<Option<Outcome>>,
}

impl<'a> FixtureDdl<'a> {
    pub(crate) fn new(store: &'a mut MetaStore, start_ts: u64) -> Self {
        Self {
            store: Mutex::new(store),
            start_ts,
            tiflash_stores: 0,
            upgrading: false,
            submit: Submit::Run,
            job_error: None,
            submitted: Mutex::new(Vec::new()),
            outcome: Mutex::new(None),
        }
    }

    /// A store with `count` TiFlash servers (Go `infoschema.GetTiFlashStoreCount`).
    pub(crate) fn with_tiflash_stores(mut self, count: u64) -> Self {
        self.tiflash_stores = count;
        self
    }

    /// A cluster in its upgrading state (Go `ddl.IsUpgradingState`).
    pub(crate) fn upgrading(mut self, upgrading: bool) -> Self {
        self.upgrading = upgrading;
        self
    }

    /// Hand the built job back instead of running it.
    pub(crate) fn capture(mut self) -> Self {
        self.submit = Submit::Capture;
        self
    }

    /// Fail every submitted job with `error`, as a job another one overtook.
    pub(crate) fn failing_jobs(mut self, error: MysqlError) -> Self {
        self.job_error = Some(error);
        self
    }

    /// The actions of the jobs submitted so far, in order.
    pub(crate) fn submitted(&self) -> Vec<tidb_model::ActionType> {
        self.submitted.lock().unwrap().clone()
    }

    /// Runs `ddl` through `Executor::execute_ddl`.
    pub(crate) fn plan(&self, ddl: &Ddl) -> Result<DdlPlan, DdlPlanError> {
        let earlier = ddl.context.take_warnings();
        let report = self.execute_ddl(&ddl.stmt, &ddl.current_db, &ddl.context);
        let raised = ddl.context.take_warnings();
        let mut plan = self.answer(report);
        // The statement's warnings are those its context collected, then
        // those the report still carries.
        if let Ok(DdlPlan::AlreadySatisfied { warnings, .. }) = &mut plan {
            warnings.splice(0..0, raised.iter().cloned());
        } else if let Ok(DdlPlan::Write(write)) = &mut plan {
            write.warnings.splice(0..0, raised.iter().cloned());
        }
        for warning in earlier.into_iter().chain(raised) {
            ddl.context.append_sql_warn(warning);
        }
        plan
    }

    /// The executor's answer, with the job's writes or refusal.
    pub(crate) fn answer(
        &self,
        report: Result<ClusterDdlReport, MysqlError>,
    ) -> Result<DdlPlan, DdlPlanError> {
        let outcome = self.outcome.lock().unwrap().take();
        match (report, outcome) {
            // A refusal the executor recovered from (`DROP ... IF EXISTS`
            // turning 1051 into a note) is not the statement's.
            (Err(_), Some(Outcome::Refused(error))) => Err(error),
            (Err(error), _) => Err(DdlPlanError::from_mysql_error(
                error,
            )),
            (Ok(ClusterDdlReport::AlreadySatisfied { detail, warnings }), _) => {
                Ok(DdlPlan::AlreadySatisfied { detail, warnings })
            }
            (Ok(ClusterDdlReport::Applied { warnings, .. }), Some(Outcome::Ran(mut write))) => {
                write.warnings.extend(warnings);
                Ok(DdlPlan::Write(Box::new(write)))
            }
            (Ok(ClusterDdlReport::Applied { .. }), _) => {
                panic!("an applied fixture DDL ran no job")
            }
        }
    }

    /// Runs `ddl` with the job handed back unsubmitted: `None` when the
    /// statement needs no job.
    pub(crate) fn submission(&self, ddl: &Ddl) -> Result<Option<JobSpec>, DdlPlanError> {
        assert!(self.submit == Submit::Capture, "the fixture runs its jobs");
        let report = self.execute_ddl(&ddl.stmt, &ddl.current_db, &ddl.context);
        let outcome = self.outcome.lock().unwrap().take();
        match (report, outcome) {
            (Err(_), Some(Outcome::Refused(error))) => Err(error),
            (_, Some(Outcome::Captured(spec))) => Ok(Some(*spec)),
            (Err(error), _) => Err(DdlPlanError::from_mysql_error(
                error,
            )),
            (Ok(_), _) => Ok(None),
        }
    }
}

impl ExecutorStore for FixtureDdl<'_> {
    type Snapshot = MetaStore;

    fn open_meta(&self) -> Result<StatementMeta<MetaStore>, MysqlError> {
        Ok(StatementMeta {
            snapshot: (**self.store.lock().unwrap()).clone(),
            transaction: None,
        })
    }

    fn refuse(&self, error: DdlPlanError) -> MysqlError {
        let answer = MysqlError::from_sql_error(error.to_sql_error());
        *self.outcome.lock().unwrap() = Some(Outcome::Refused(error));
        answer
    }

    fn submit_job(
        &self,
        _context: &dyn DdlSessionContext,
        mut spec: JobSpec,
    ) -> Result<ClusterDdlReport, MysqlError> {
        // Go `SubmitBatch`'s admission.
        let bdr_role = tidb_infoschema::cluster_catalog::MetaSnapshot::get(&mut **self.store.lock().unwrap(), &tidb_meta::key::bdr_role_kv_key()).unwrap().unwrap_or_default();
        tidb_ddl_jobsubmit::prepare_spec_for_submit(&mut spec, self.start_ts, &bdr_role, self.upgrading)
            .map_err(|error| self.refuse(error.into()))?;
        self.submitted.lock().unwrap().push(spec.job.type_);
        if let Some(error) = &self.job_error {
            return Err(error.clone());
        }
        if self.submit == Submit::Capture {
            *self.outcome.lock().unwrap() = Some(Outcome::Captured(Box::new(spec)));
            return Ok(ClusterDdlReport::AlreadySatisfied {
                detail: "captured".into(),
                warnings: Vec::new(),
            });
        }
        let mut store = self.store.lock().unwrap();
        // Go `GenGIDAndInsertJobsWithRetry`: the IDs, then
        // `insertDDLJobs2Table` on the submitting session.
        let row_ids = store.row_ids.clone();
        let submitted = (|| {
            let sessions = tidb_session::ddl_session_pool::recorded::RecordedDdlSession::new(&mut **store, row_ids)?;
            let mut mutations = tidb_ddl_jobsubmit::plan_assign_global_ids(&mut **store, std::slice::from_mut(&mut spec))
                .map_err(|error| DdlPlanError::Encode(error.to_string()))?;
            sessions.insert_jobs(self.start_ts, std::slice::from_mut(&mut spec))?;
            sessions.append_mutations(&mut mutations)?;
            Ok::<_, DdlPlanError>(mutations)
        })();
        let mutations = submitted.map_err(|error| self.refuse(error))?;
        let write = tidb_ddl::cluster_ddl::job_only_write(spec.job.id, mutations);
        apply(&mut **store, &write);
        let write = run_inserted_job(&mut **store, spec.job.id, self.start_ts, write)
            .map_err(|error| self.refuse(error))?;
        let report = ClusterDdlReport::Applied {
            schema_version: write.schema_version,
            created_id: write.created_id,
            warnings: Vec::new(),
            seq_num: 0,
        };
        // A statement of several jobs (a DROP list, an ALTER TABLE's options)
        // answers all their writes, in order.
        let mut outcome = self.outcome.lock().unwrap();
        let write = match outcome.take() {
            Some(Outcome::Ran(mut earlier)) => {
                earlier.created_id = earlier.created_id.or(write.created_id);
                earlier.schema_version = write.schema_version;
                earlier.diff = write.diff;
                earlier.mutations.extend(write.mutations);
                earlier.warnings.extend(write.warnings);
                earlier
            }
            _ => write,
        };
        *outcome = Some(Outcome::Ran(write));
        Ok(report)
    }

    fn latest_schema(&self) -> std::sync::Arc<tidb_infoschema::SessionExtendedInfoSchema> {
        let mut store = self.store.lock().unwrap();
        std::sync::Arc::new(load_info_schema(&mut **store).expect("the fixture catalog loads"))
    }

    fn store_count(&self) -> usize {
        1
    }

    fn get_tiflash_store_count(&self) -> Result<u64, String> {
        Ok(self.tiflash_stores)
    }

    // The fixture tables hold no rows.
    fn has_null_value(
        &self,
        _schema: &str,
        _table: &tidb_model::TableInfo,
        _column_id: i64,
    ) -> Result<bool, DdlPlanError> {
        Ok(false)
    }

    fn uuid(&self) -> &str {
        "fixture-ddl"
    }
}
