// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `worker.go`.

use std::sync::{Arc, OnceLock, PoisonError};
use std::time::Duration;

use chrono::Local;
use tidb_datatype::Datum;
use tidb_domain_core::domain::Domain;
use tidb_domain_core::sys_session::{DomainSysSession, DomainSysSessionPool};
use tidb_gocontext::{CancelFunc, Context, GoContext as _};
use tidb_goruntime::chan::{tick, Ticker};
use tidb_goruntime::select;
use tidb_goruntime::sync::{Mutex, MutexGuard};
use tidb_kv::INTERNAL_TXN_OTHERS;
use tidb_log::Field;
use tidb_logutil::bg_logger;
use tidb_mysql::consts::WorkloadSchema;
use tidb_owner::{Manager, OwnerManager};
use tidb_pd_client::EtcdClient;
use tidb_sqlescape::{must_escape_sql_text, SqlArg};
use tidb_stmtsummary::statement_summary::STMT_SUMMARY_BY_DIGEST_MAP;
use tidb_terror::{MysqlError, TerrorError};
use tidb_util::wait_group_wrapper::WaitGroupEnhancedWrapper;

use crate::consts::{
    DEF_RETENTION_DAYS, DEF_SAMPLING_INTERVAL, DEF_SNAPSHOT_INTERVAL, HIST_SNAPSHOTS_TABLE, OWNER_KEY, PROMPT_KEY,
};
use crate::utils::join_errors;
use crate::workloadrepo_errors::{
    ERR_COULD_NOT_START_SNAPSHOT, ERR_UNSUPPORTED_ETCD_REQUIRED, ERR_WORKLOAD_NOT_STARTED, ERR_WRONG_VALUE_FOR_VAR,
};

/// Go `repositoryTable.tableType`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TableType {
    /// Go `snapshotTable`.
    Snapshot,
    /// Go `samplingTable`.
    Sampling,
    /// Go `metadataTable`.
    Metadata,
}

/// Go `repositoryTable`.
#[derive(Clone, Debug)]
pub(crate) struct RepositoryTable {
    pub(crate) schema: &'static str,
    pub(crate) table: &'static str,
    pub(crate) table_type: TableType,
    pub(crate) dest_table: String,
    pub(crate) create_stmt: String,
    /// Built on its first use.
    pub(crate) insert_stmt: OnceLock<String>,
}

impl RepositoryTable {
    /// A table of `INFORMATION_SCHEMA`, whose copy
    /// [`Worker::fill_in_table_names`] names.
    pub(crate) fn information_schema(table: &'static str, table_type: TableType) -> Self {
        Self {
            schema: "INFORMATION_SCHEMA",
            table,
            table_type,
            dest_table: String::new(),
            create_stmt: String::new(),
            insert_stmt: OnceLock::new(),
        }
    }
}

/// Go `repositoryDest`.
pub(crate) const REPOSITORY_DEST: &str = "tidb_workload_repository_dest";
/// Go `repositoryRetentionDays`.
pub(crate) const REPOSITORY_RETENTION_DAYS: &str = "tidb_workload_repository_retention_days";
/// Go `repositorySamplingInterval`.
pub(crate) const REPOSITORY_SAMPLING_INTERVAL: &str = "tidb_workload_repository_active_sampling_interval";
/// Go `repositorySnapshotInterval`.
pub(crate) const REPOSITORY_SNAPSHOT_INTERVAL: &str = "tidb_workload_repository_snapshot_interval";

/// Go `workloadTables`.
pub(crate) fn workload_tables() -> Vec<RepositoryTable> {
    use TableType::{Sampling, Snapshot};

    let mut tables = vec![RepositoryTable {
        schema: "",
        table: "",
        table_type: TableType::Metadata,
        dest_table: HIST_SNAPSHOTS_TABLE.to_owned(),
        create_stmt: must_escape_sql_text(
            "CREATE TABLE IF NOT EXISTS %n.%n (
			SNAP_ID int unsigned NOT NULL COMMENT 'Global unique identifier of the snapshot',
			BEGIN_TIME DATETIME NOT NULL COMMENT 'Datetime that TiDB begins taking this snapshot.',
			END_TIME DATETIME NULL COMMENT 'Datetime that TiDB finish taking this snapshot.',
			DB_VER JSON NULL COMMENT 'Versions of TiDB, TiKV, PD at the moment',
			WR_VER int unsigned NULL COMMENT 'Version to identify the compatibility of workload schema between releases.',
			SOURCE VARCHAR(20) NULL COMMENT 'The program that initializes the snaphost. ',
			ERROR TEXT DEFAULT NULL COMMENT 'extra messages are written if anything happens to block that snapshots.')",
            &[WorkloadSchema.into(), HIST_SNAPSHOTS_TABLE.into()],
        ),
        insert_stmt: OnceLock::new(),
    }];
    tables.extend(
        [
            ("TIDB_INDEX_USAGE", Snapshot),
            ("TIDB_STATEMENTS_STATS", Snapshot),
            ("CLIENT_ERRORS_SUMMARY_BY_HOST", Snapshot),
            ("CLIENT_ERRORS_SUMMARY_BY_USER", Snapshot),
            ("CLIENT_ERRORS_SUMMARY_GLOBAL", Snapshot),
            ("PROCESSLIST", Sampling),
            ("DATA_LOCK_WAITS", Sampling),
            ("TIDB_TRX", Sampling),
            ("MEMORY_USAGE", Sampling),
            ("DEADLOCKS", Sampling),
            // TODO: TIKV_REGION_STATUS, CLUSTER_LOAD, TIDB_HOT_REGIONS,
            // TIDB_HOT_REGIONS_HISTORY and TIKV_STORE_STATUS are excluded for
            // now, because reading from them adds unnecessary load to the PD.
        ]
        .map(|(table, table_type)| RepositoryTable::information_schema(table, table_type)),
    );
    tables
}

/// Go `dom.NewOwnerManager`, called with the prompt and the owner key.
pub(crate) type NewOwner = Box<dyn Fn(&str, &str) -> Arc<dyn Manager> + Send + Sync>;

/// Go `worker`, the main struct for workload repository.
pub(crate) struct Worker {
    pub(crate) state: Mutex<State>,
    pub(crate) etcd_client: Option<Arc<EtcdClient>>,
    sesspool: Arc<DomainSysSessionPool>,
    server_info: Option<Arc<tidb_domain_serverinfo::serverinfo_syncer::Syncer>>,
    pub(crate) new_owner: NewOwner,
    wg: WaitGroupEnhancedWrapper,
    pub(crate) instance_id: OnceLock<String>,
    pub(crate) workload_tables: Mutex<Arc<Vec<RepositoryTable>>>,
    settings: Mutex<Settings>,
    pub(crate) sampling_ticker: Ticker,
    pub(crate) snapshot_ticker: Ticker,
}

/// Whether the worker runs. Its lock is held while the worker starts, stops,
/// and takes a manual snapshot, as Go's worker lock is.
#[derive(Default)]
pub(crate) struct State {
    pub(crate) enabled: bool,
    pub(crate) cancel: Option<CancelFunc>,
    pub(crate) owner: Option<Arc<dyn Manager>>,
    /// Go's nil `sesspool`: the server closes, the worker starts no more.
    closed: bool,
}

/// What the sysvars set. Go guards these by the worker's lock too, which
/// `stop` holds while it waits for goroutines that take it to read them.
pub(crate) struct Settings {
    pub(crate) sampling_interval: i32,
    pub(crate) snapshot_interval: i32,
    pub(crate) retention_days: i32,
}

/// Go `takeSnapshot`, the `executor.TakeSnapshot` of the domain.
fn take_snapshot(worker: &Worker, ctx: &Context) -> Result<(), MysqlError> {
    let state = worker.state();
    if !state.enabled {
        return Err(gen_with_stack(&ERR_WORKLOAD_NOT_STARTED));
    }
    // Go would use its nil client: the repository was refused for want of
    // etcd, which leaves it enabled.
    let taken = if worker.etcd_client.is_some() { worker.take_snapshot(ctx) } else { Err("etcd client required".to_owned()) };
    match taken {
        Err(error) => {
            bg_logger().info(
                "workload repository manual snapshot failed",
                &[Field::string("owner", worker.instance_id()), err_field(error)],
            );
            Err(gen_with_stack(&ERR_COULD_NOT_START_SNAPSHOT))
        }
        Ok(snap_id) => {
            worker.log_snapshot("workload repository ran manual snapshot", snap_id);
            Ok(())
        }
    }
}

/// What a sysvar does to the worker with its new value.
type SetGlobal = fn(&Arc<Worker>, &str) -> Result<(), MysqlError>;

/// The `SetGlobal` of the four sysvars Go's `init` registers.
const SET_GLOBAL: [(&str, SetGlobal); 4] = [
    (REPOSITORY_RETENTION_DAYS, |worker, val| worker.set_retention_days(val)),
    (REPOSITORY_SAMPLING_INTERVAL, |worker, val| worker.change_sampling_interval(val)),
    (REPOSITORY_SNAPSHOT_INTERVAL, |worker, val| worker.change_snapshot_interval(val)),
    (REPOSITORY_DEST, |worker, val| worker.set_repository_dest(val)),
];

/// Go `init`: `dom`'s sysvars and its `executor.TakeSnapshot` reach the
/// worker.
pub(crate) fn init(dom: &Domain, worker: &Arc<Worker>) {
    let globals = dom.global_vars();
    for (name, set) in SET_GLOBAL {
        let worker = Arc::clone(worker);
        globals.register_set_global_hook(name, Arc::new(move |val: &str| set(&worker, val)));
    }
    let worker = Arc::clone(worker);
    let ctx = tidb_kv::with_internal_source_type(&Context::background(), INTERNAL_TXN_OTHERS);
    let installed = dom.set_take_snapshot(Arc::new(move || take_snapshot(&worker, &ctx)));
    assert!(installed.is_ok(), "the workload repository is set up once");
}

/// The workload repository of a server; dropping it stops the repository.
pub struct Repository(Arc<Worker>);

/// Go `SetupRepository`: finishes the initialization of the workload
/// repository.
#[must_use]
pub fn setup_repository(dom: &Arc<Domain>) -> Repository {
    let etcd_client = dom.etcd_client();
    let new_owner = {
        let (etcd_client, dom) = (etcd_client.clone(), Arc::downgrade(dom));
        // Go `dom.NewOwnerManager`: a worker without etcd does not start.
        Box::new(move |prompt: &str, owner_key: &str| {
            let etcd_client = etcd_client.clone().expect("a worker without etcd does not start");
            let server_info = dom.upgrade().and_then(|dom| dom.server_info());
            let id = server_info.map(|info| info.get_local_server_info().static_info.id.clone()).unwrap_or_default();
            Arc::new(OwnerManager::new(Context::background(), etcd_client, prompt, id, owner_key))
                as Arc<dyn Manager>
        })
    };
    let worker = Worker::new(etcd_client, new_owner, dom, workload_tables());
    init(dom, &worker);
    // Go's variables have set the worker by now: the domain loads them first.
    let globals = dom.global_vars();
    for (name, set) in SET_GLOBAL {
        let applied = globals.get(name).map(|val| set(&worker, &val));
        if let Ok(Err(error)) = applied {
            bg_logger().info("workload repository could not be started", &[Field::string("err", error.error_string())]);
            worker.state().enabled = false;
        }
    }
    Repository(worker)
}

impl Repository {
    /// Go `StopRepository`: stops the goroutines of the workload repository
    /// and prevents it from being restarted.
    pub fn stop(&self) {
        let mut state = self.0.state();
        self.0.stop(&mut state);
        state.closed = true;
    }
}

impl Drop for Repository {
    fn drop(&mut self) {
        self.stop();
    }
}

/// zap `NamedError("err", err)`.
pub(crate) fn err_field(error: impl std::fmt::Display) -> Field {
    Field::string("err", error.to_string())
}

/// Go `err.GenWithStackByArgs()`.
fn gen_with_stack(error: &TerrorError) -> MysqlError {
    MysqlError::from_terror(&error.gen_with_stack_by_args(&[]))
}

/// Go `errWrongValueForVar.GenWithStackByArgs(name, value)`.
pub(crate) fn wrong_value_for_var(name: &str, value: &str) -> MysqlError {
    MysqlError::from_terror(&ERR_WRONG_VALUE_FOR_VAR.gen_with_stack_by_args(&[name.into(), value.into()]))
}

/// Go `strconv.Atoi` of a sysvar's value, as the `int32` it is kept as.
#[allow(clippy::cast_possible_truncation)]
pub(crate) fn atoi(d: &str) -> Option<i32> {
    d.parse::<i64>().ok().map(|n| n as i32)
}

/// [`atoi`] under Go's failpoint `FastRunawayGC`, a "fake error".
pub(crate) fn atoi_unless_failed(d: &str) -> Option<i32> {
    let failed = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/util/workloadrepo/FastRunawayGC").is_some();
    atoi(d).filter(|_| !failed)
}

/// Go `runQuery`.
pub(crate) fn run_query(
    ctx: &Context,
    sctx: &dyn DomainSysSession,
    sql: &str,
    args: &[SqlArg<'_>],
) -> Result<Vec<Vec<Datum>>, String> {
    let run = || {
        let Some(mut res) = sctx.sql_executor().execute_internal(ctx, sql, args).map_err(|error| error.to_string())? else {
            return Ok(Vec::new());
        };
        let rs = tidb_sqlexec::drain_record_set(ctx, res.as_mut(), 256);
        let closed = res.close();
        match (rs, closed) {
            (Ok(rs), Ok(())) => Ok(rs),
            (rs, closed) => {
                let errors = rs.err().into_iter().chain(closed.err());
                Err(join_errors(errors.map(|error| error.to_string())).unwrap_or_default())
            }
        }
    };
    let result = run();
    if tidb_log::get_level() <= tidb_log::Level::Debug {
        let mut fields = vec![Field::string("sql", sql)];
        fields.extend(result.as_ref().err().map(err_field));
        bg_logger().debug("workload repository execute SQL", &fields);
    }
    result
}

/// Go `execRetry`.
pub(crate) fn exec_retry(
    ctx: &Context,
    sctx: &dyn DomainSysSession,
    sql: &str,
    args: &[SqlArg<'_>],
) -> Result<Vec<Vec<Datum>>, String> {
    let mut errs = Vec::with_capacity(5);
    for _ in 0..5 {
        match run_query(ctx, sctx, sql, args) {
            Ok(rows) => return Ok(rows),
            Err(error) => errs.push(error),
        }
    }
    Err(join_errors(errs).unwrap_or_default())
}

impl Worker {
    /// Go `initializeWorker`.
    pub(crate) fn new(
        etcd_client: Option<Arc<EtcdClient>>,
        new_owner: NewOwner,
        dom: &Arc<Domain>,
        workload_tables: Vec<RepositoryTable>,
    ) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::default(),
            etcd_client,
            sesspool: dom.advanced_sys_session_pool(),
            server_info: dom.server_info(),
            new_owner,
            wg: WaitGroupEnhancedWrapper::new("workloadrepo"),
            instance_id: OnceLock::new(),
            workload_tables: Mutex::new(Arc::new(workload_tables)),
            settings: Mutex::new(Settings {
                sampling_interval: DEF_SAMPLING_INTERVAL,
                snapshot_interval: DEF_SNAPSHOT_INTERVAL,
                retention_days: DEF_RETENTION_DAYS,
            }),
            sampling_ticker: Ticker::new(None),
            snapshot_ticker: Ticker::new(None),
        })
    }

    pub(crate) fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn settings(&self) -> MutexGuard<'_, Settings> {
        self.settings.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn workload_tables(&self) -> Arc<Vec<RepositoryTable>> {
        Arc::clone(&self.workload_tables.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Go `w.instanceID`: empty until it is read.
    pub(crate) fn instance_id(&self) -> &str {
        self.instance_id.get().map_or("", String::as_str)
    }

    /// Go `getSessionWithRetry` with its `defer w.sesspool.Put(_sessctx)`:
    /// runs `f` on a session of the pool.
    pub(crate) fn with_session<T>(&self, f: impl FnOnce(&(dyn DomainSysSession + 'static)) -> Result<T, String>) -> Result<T, String> {
        let session = loop {
            match self.sesspool.get() {
                Ok(session) => break session,
                Err(_) => {
                    bg_logger().warn("workload repository cannot init session", &[]);
                    tidb_goruntime::proc::sleep(Duration::from_secs(1));
                }
            }
        };
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| session.with_session_context(f)));
        self.sesspool.put(&session);
        result.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    }

    /// Go `readInstanceID`.
    fn read_instance_id(&self) -> Result<(), String> {
        if self.instance_id.get().is_none() {
            let syncer = self.server_info.as_ref().ok_or_else(|| "infoSyncer is not initialized".to_owned())?;
            let server_info = syncer.get_local_server_info();
            let _ = self.instance_id.set(server_info.static_info.id.clone());
        }
        Ok(())
    }

    /// Go `fillInTableNames`.
    pub(crate) fn fill_in_table_names(&self) {
        let mut tables = self.workload_tables.lock().unwrap_or_else(PoisonError::into_inner);
        for rt in Arc::make_mut(&mut tables) {
            if !rt.table.is_empty() && rt.dest_table.is_empty() {
                rt.dest_table = format!("HIST_{}", rt.table);
            }
        }
    }

    /// Go `startRepository`.
    fn start_repository(self: Arc<Self>, ctx: &Context, owner: Arc<dyn Manager>) -> impl FnOnce() + Send {
        // TODO: add another txn type
        let ctx = tidb_kv::with_internal_source_type(ctx, INTERNAL_TXN_OTHERS);
        move || {
            if let Err(error) = owner.campaign_owner(&[]) {
                bg_logger().error("repository could not campaign for owner", &[err_field(error)]);
            }
            let ticker = tick(Duration::from_secs(1));
            let done = ctx.done();

            self.fill_in_table_names();

            loop {
                select! {
                    recv(done) -> _ => return,
                    recv(ticker) -> _ => {
                        if self.prestart(&ctx, owner.as_ref()) {
                            break;
                        }
                    }
                }
            }

            let worker = || Arc::clone(&self);
            self.run_with_recover(worker().start_sample(ctx.clone()), "sample");
            self.run_with_recover(worker().start_snapshot(ctx.clone(), Arc::clone(&owner)), "snapshot");
            self.run_with_recover(worker().start_house_keeper(ctx.clone(), Arc::clone(&owner)), "housekeeper");
        }
    }

    /// One tick of Go `startRepository`: whether the tables and this node's
    /// ID are there. If not, the next tick tries again.
    fn prestart(&self, ctx: &Context, owner: &dyn Manager) -> bool {
        if owner.is_owner() {
            bg_logger().info("repository has owner!", &[]);
            if let Err(error) = self.create_all_tables(ctx, Local::now()) {
                bg_logger().error("workload repository cannot create tables", &[err_field(error)]);
            }
        }
        if !self.check_tables_exists(Local::now()) {
            return false;
        }
        self.read_instance_id()
            .inspect_err(|error| bg_logger().info("workload repository could not get instance ID", &[err_field(error)]))
            .is_ok()
    }

    /// Go `w.wg.RunWithRecover` with the line each caller gives a panic.
    fn run_with_recover(&self, exec: impl FnOnce() + Send + 'static, label: &'static str) {
        let recover = move |panic: Box<dyn std::any::Any + Send>| {
            bg_logger().info(
                &format!("workload repository {label} panic"),
                &[Field::string("err", tidb_logutil::panic_text(&*panic)), tidb_logutil::zap_stack()],
            );
        };
        self.wg.run_with_recover(exec, recover, label);
    }

    /// Go `start`.
    fn start(self: &Arc<Self>, state: &mut State) -> Result<(), MysqlError> {
        if state.cancel.is_some() {
            // prevent enable twice
            return Ok(());
        }

        state.enabled = true;
        if state.closed {
            return Ok(());
        }

        if self.etcd_client.is_none() {
            return Err(gen_with_stack(&ERR_UNSUPPORTED_ETCD_REQUIRED));
        }

        // The two are the other way around in Go's call: the election is held
        // under "workloadrepo", which the nodes of a cluster must agree on.
        let owner = (self.new_owner)(OWNER_KEY, PROMPT_KEY);
        state.owner = Some(Arc::clone(&owner));
        STMT_SUMMARY_BY_DIGEST_MAP.set_history_enabled(false);
        let (ctx, cancel) = Context::with_cancel(&Context::background());
        state.cancel = Some(cancel);
        self.run_with_recover(Arc::clone(self).start_repository(&ctx, owner), "prestart");
        Ok(())
    }

    /// Go `stop`.
    fn stop(&self, state: &mut State) {
        state.enabled = false;

        let Some(cancel) = state.cancel.take() else {
            // Worker was not started, just clear enabled and return
            return;
        };

        cancel.cancel();
        self.wg.wait();
        STMT_SUMMARY_BY_DIGEST_MAP.set_history_enabled(true);

        if let Some(owner) = state.owner.take() {
            owner.close();
        }
    }

    /// Go `setRepositoryDest`: changes the dest of workload snapshot.
    pub(crate) fn set_repository_dest(self: &Arc<Self>, dst: &str) -> Result<(), MysqlError> {
        let mut state = self.state();
        if dst == "table" {
            return self.start(&mut state);
        }
        self.stop(&mut state);
        Ok(())
    }
}
