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

//! Go `pkg/util/workloadrepo`: the cluster workload-repository worker.

#![recursion_limit = "256"]

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod workloadrepo_errors;
pub mod node;

use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use tidb_goruntime::proc::JoinHandle;
use std::time::{Duration, Instant};

use chrono::{DateTime, Local, NaiveDate, TimeZone};
use tidb_owner::Manager;
use tidb_pd_client::{EtcdClient, EtcdWatcher};
use tidb_sqlescape::must_escape_sql_text;
use tidb_log::{Field, Value};
use tidb_logutil::bg_logger;
use tidb_stmtsummary::statement_summary::STMT_SUMMARY_BY_DIGEST_MAP;
use tidb_terror::MysqlError;

/// zap `NamedError("err", err)`.
fn err_field(error: impl std::fmt::Display) -> Field {
    tidb_log::Field::string("err", error.to_string())
}

/// Go `errWrongValueForVar.GenWithStackByArgs(name, value)`.
fn wrong_value_for_var(name: &str, value: &str) -> MysqlError {
    MysqlError::from_terror(
        &workloadrepo_errors::ERR_WRONG_VALUE_FOR_VAR.gen_with_stack_by_args(&[name.into(), value.into()]),
    )
}

/// Go `w.wg.RunWithRecover(run, recoverFn, label)`: a panic ends this
/// goroutine alone, with its line.
fn run_with_recover(what: &str, run: impl FnOnce()) {
    if let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)) {
        bg_logger().info(
            &format!("workload repository {what} panic"),
            &[tidb_log::Field::string("err", tidb_logutil::panic_text(&*panic)), tidb_logutil::zap_stack()],
        );
    }
}

/// Go `mysql.WorkloadSchema`.
pub const WORKLOAD_SCHEMA: &str = tidb_mysql::consts::WorkloadSchema;
/// Go `repositoryDest`.
pub const REPOSITORY_DEST: &str = "tidb_workload_repository_dest";
/// Go `repositoryRetentionDays`.
pub const REPOSITORY_RETENTION_DAYS: &str = "tidb_workload_repository_retention_days";
/// Go `repositorySamplingInterval`.
pub const REPOSITORY_SAMPLING_INTERVAL: &str = "tidb_workload_repository_active_sampling_interval";
/// Go `changeSamplingInterval` / `changeSnapshotInterval`'s `FastRunawayGC`:
/// a fake parse error.
fn fake_interval_error() -> bool {
    tidb_failpoint::eval("github.com/pingcap/tidb/pkg/util/workloadrepo/FastRunawayGC").is_some()
}

/// Go `repositorySnapshotInterval`.
pub const REPOSITORY_SNAPSHOT_INTERVAL: &str = "tidb_workload_repository_snapshot_interval";

const SNAP_ID_KEY: &[u8] = b"/tidb/workloadrepo/snap_id";
const HIST_SNAPSHOTS: &str = "HIST_SNAPSHOTS";
const SNAPSHOT_RETRIES: usize = 5;

/// One parameter passed to an internal SQL statement.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SqlArg {
    /// SQL NULL.
    Null,
    /// Unsigned integer.
    UInt(u64),
    /// String.
    String(String),
}

/// The text of `sql` with its `%?` bound, as Go's `ParseWithParams` parses it.
fn bind_params<'a>(sql: &'a str, args: &[SqlArg]) -> Result<std::borrow::Cow<'a, str>, String> {
    let args: Vec<_> = args.iter().map(SqlArg::escaped).collect();
    tidb_sqlexec::sql_with_params(sql, &args).map_err(|error| error.to_string())
}

impl SqlArg {
    /// The value as Go's `%?` takes it.
    fn escaped(&self) -> tidb_sqlescape::SqlArg<'_> {
        match self {
            Self::Null => tidb_sqlescape::SqlArg::Null,
            Self::UInt(value) => tidb_sqlescape::SqlArg::Unsigned(*value),
            Self::String(value) => tidb_sqlescape::SqlArg::String(value.as_bytes()),
        }
    }
}

/// One source-column definition copied into a repository table.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Column {
    /// Original column spelling.
    pub name: String,
    /// TiDB type description.
    pub type_desc: String,
    /// Column comment.
    pub comment: String,
}

/// The table metadata workloadrepo reads from InfoSchema.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TableInfo {
    /// Source columns.
    pub columns: Vec<Column>,
    /// Existing partition names in definition order.
    pub partitions: Vec<String>,
}

/// One pooled internal SQL session.
pub trait RepositorySession {
    /// Runs and drains one internal statement.
    fn execute(&mut self, sql: &str, args: &[SqlArg]) -> Result<Vec<Vec<SqlArg>>, String>;
    /// Whether a schema exists.
    fn schema_exists(&self, schema: &str) -> bool;
    /// Reads one table's current metadata.
    fn table_info(&mut self, schema: &str, table: &str) -> Result<TableInfo, String>;
}

/// Go `sessionPool`.
pub trait SessionPool: Send + Sync {
    /// Gets one internal session. Callers retry forever, one second apart.
    fn get(&self) -> Result<Box<dyn RepositorySession>, String>;
}

/// Snapshot-ID operations and watches required from etcd.
pub trait RepositoryStore: Send + Sync {
    /// Reads one exact key.
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, String>;
    /// Creates one unleased key iff absent.
    fn create(&self, key: &[u8], value: &[u8]) -> Result<bool, String>;
    /// Value-based compare-and-swap.
    fn compare_value_and_put(
        &self,
        key: &[u8],
        expected: &[u8],
        value: &[u8],
    ) -> Result<bool, String>;
    /// Watches all later updates to one key.
    fn watch(
        &self,
        key: &[u8],
        callback: Arc<dyn Fn(Vec<u8>) + Send + Sync>,
    ) -> Result<Box<dyn Send>, String>;
}

impl RepositoryStore for EtcdClient {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, String> {
        EtcdClient::get(self, key).map_err(|error| error.to_string())
    }

    fn create(&self, key: &[u8], value: &[u8]) -> Result<bool, String> {
        EtcdClient::create(self, key, value).map_err(|error| error.to_string())
    }

    fn compare_value_and_put(
        &self,
        key: &[u8],
        expected: &[u8],
        value: &[u8],
    ) -> Result<bool, String> {
        EtcdClient::compare_value_and_put(self, key, expected, value)
            .map_err(|error| error.to_string())
    }

    fn watch(
        &self,
        key: &[u8],
        callback: Arc<dyn Fn(Vec<u8>) + Send + Sync>,
    ) -> Result<Box<dyn Send>, String> {
        let watcher: EtcdWatcher = self
            .watch_key(key.to_vec(), 0, move |event| {
                if !event.deleted {
                    callback(event.value.clone());
                }
            })
            .map_err(|error| error.to_string())?;
        Ok(Box::new(watcher))
    }
}

/// Go `repositoryTable.tableType`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TableType {
    /// Captured only for a snapshot ID.
    Snapshot,
    /// Captured on the active sampling interval.
    Sampling,
    /// Snapshot metadata.
    Metadata,
}

/// Go `repositoryTable`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RepositoryTable {
    /// Source schema.
    pub schema: String,
    /// Source table.
    pub table: String,
    /// Repository table kind.
    pub table_type: TableType,
    /// Destination table.
    pub dest_table: String,
    /// Optional source predicate.
    pub where_clause: String,
    create_stmt: String,
    insert_stmt: String,
}

impl RepositoryTable {
    fn source(table: &str, table_type: TableType) -> Self {
        Self {
            schema: "INFORMATION_SCHEMA".to_owned(),
            table: table.to_owned(),
            table_type,
            dest_table: format!("HIST_{table}"),
            where_clause: String::new(),
            create_stmt: String::new(),
            insert_stmt: String::new(),
        }
    }
}

/// The eleven tables in pinned Go `workloadTables`.
pub fn workload_tables() -> Vec<RepositoryTable> {
    let metadata = RepositoryTable {
        schema: String::new(),
        table: String::new(),
        table_type: TableType::Metadata,
        dest_table: HIST_SNAPSHOTS.to_owned(),
        where_clause: String::new(),
        create_stmt: format!(
            "CREATE TABLE IF NOT EXISTS `{WORKLOAD_SCHEMA}`.`{HIST_SNAPSHOTS}` (\n\t\t\tSNAP_ID int unsigned NOT NULL COMMENT 'Global unique identifier of the snapshot',\n\t\t\tBEGIN_TIME DATETIME NOT NULL COMMENT 'Datetime that TiDB begins taking this snapshot.',\n\t\t\tEND_TIME DATETIME NULL COMMENT 'Datetime that TiDB finish taking this snapshot.',\n\t\t\tDB_VER JSON NULL COMMENT 'Versions of TiDB, TiKV, PD at the moment',\n\t\t\tWR_VER int unsigned NULL COMMENT 'Version to identify the compatibility of workload schema between releases.',\n\t\t\tSOURCE VARCHAR(20) NULL COMMENT 'The program that initializes the snaphost. ',\n\t\t\tERROR TEXT DEFAULT NULL COMMENT 'extra messages are written if anything happens to block that snapshots.')"
        ),
        insert_stmt: String::new(),
    };
    let mut tables = vec![metadata];
    for name in [
        "TIDB_INDEX_USAGE",
        "TIDB_STATEMENTS_STATS",
        "CLIENT_ERRORS_SUMMARY_BY_HOST",
        "CLIENT_ERRORS_SUMMARY_BY_USER",
        "CLIENT_ERRORS_SUMMARY_GLOBAL",
    ] {
        tables.push(RepositoryTable::source(name, TableType::Snapshot));
    }
    for name in [
        "PROCESSLIST",
        "DATA_LOCK_WAITS",
        "TIDB_TRX",
        "MEMORY_USAGE",
        "DEADLOCKS",
    ] {
        tables.push(RepositoryTable::source(name, TableType::Sampling));
    }
    tables
}

/// A Go string argument of `sqlescape.MustFormatSQL`.
fn name_arg(value: &str) -> tidb_sqlescape::SqlArg<'_> {
    tidb_sqlescape::SqlArg::String(value.as_bytes())
}

/// Go `runQuery`: one internal statement, drained, with its debug line.
fn run_query(
    session: &mut dyn RepositorySession,
    sql: &str,
    args: &[SqlArg],
) -> Result<Vec<Vec<SqlArg>>, String> {
    let result = session.execute(sql, args);
    if tidb_log::get_level() <= tidb_log::Level::Debug {
        let mut fields = vec![tidb_log::Field::string("sql", sql)];
        fields.extend(result.as_ref().err().map(err_field));
        bg_logger().debug("workload repository execute SQL", &fields);
    }
    result
}

/// Go `strconv.ParseUint(value, 10, 64)` of a stored snapshot ID.
fn parse_snap_id(value: &[u8]) -> Result<u64, String> {
    let text = String::from_utf8_lossy(value);
    let digits = !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());
    text.parse::<u64>().ok().filter(|_| digits).ok_or_else(|| {
        let reason = if digits { "value out of range" } else { "invalid syntax" };
        format!("strconv.ParseUint: parsing {text:?}: {reason}")
    })
}

/// Go `buildCreateQuery`.
pub fn build_create_query(table: &RepositoryTable, source: &TableInfo) -> Result<String, String> {
    if table.table_type == TableType::Metadata {
        return Err("buildCreateQuery invoked on metadataTable".to_owned());
    }
    let mut sql = must_escape_sql_text(
        "CREATE TABLE IF NOT EXISTS %n.%n (",
        &[name_arg(WORKLOAD_SCHEMA), name_arg(&table.dest_table)],
    );
    if table.table_type == TableType::Snapshot {
        sql.push_str("`SNAP_ID` INT UNSIGNED NOT NULL, ");
    }
    sql.push_str("`TS` DATETIME NOT NULL, `INSTANCE_ID` VARCHAR(64) DEFAULT NULL");
    for column in &source.columns {
        sql.push_str(&must_escape_sql_text(", %n ", &[name_arg(&column.name)]));
        let _ = write!(sql, "{} COMMENT ", column.type_desc);
        sql.push_str(&must_escape_sql_text("%? ", &[name_arg(&column.comment)]));
    }
    sql.push_str(") DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ");
    Ok(sql)
}

/// Go `buildInsertQuery`.
pub fn build_insert_query(table: &RepositoryTable, source: &TableInfo) -> Result<String, String> {
    if table.table_type == TableType::Metadata {
        return Err("buildInsertQuery invoked on metadataTable".to_owned());
    }
    let mut sql = must_escape_sql_text(
        "INSERT %n.%n (",
        &[name_arg(WORKLOAD_SCHEMA), name_arg(&table.dest_table)],
    );
    let columns: String = source
        .columns
        .iter()
        .map(|column| must_escape_sql_text(", %n", &[name_arg(&column.name)]))
        .collect();
    if table.table_type == TableType::Snapshot {
        sql.push_str("`SNAP_ID`, ");
    }
    let _ = write!(sql, "`TS`, `INSTANCE_ID`{columns}) SELECT ");
    if table.table_type == TableType::Snapshot {
        sql.push_str("%?, ");
    }
    let _ = write!(sql, "now(), %?{columns}");
    sql.push_str(&must_escape_sql_text(
        " FROM %n.%n",
        &[name_arg(&table.schema), name_arg(&table.table)],
    ));
    if !table.where_clause.is_empty() {
        let _ = write!(sql, "WHERE {}", table.where_clause);
    }
    Ok(sql)
}

/// Go `generatePartitionName`.
pub fn generate_partition_name(day: NaiveDate) -> String {
    format!("p{}", day.format("%Y%m%d"))
}

/// Go `parsePartitionName`.
pub fn parse_partition_name(name: &str) -> Result<NaiveDate, String> {
    tidb_go_time_layout::parse("p20060102", name).map(|time| time.wall.date())
}

/// Go `generatePartitionRanges`.
pub fn generate_partition_ranges(
    partitions: &[String],
    now: DateTime<Local>,
) -> Result<(bool, String), String> {
    let today = now.date_naive();
    let mut last = today;
    if let Some(name) = partitions.last() {
        let parsed = parse_partition_name(name)?;
        if parsed > last {
            last = parsed;
        }
    }
    let mut definitions = Vec::new();
    for offset in [1_i64, 2] {
        let day = today
            .checked_add_signed(chrono::Duration::days(offset))
            .ok_or_else(|| "partition date overflow".to_owned())?;
        if day > last {
            definitions.push(format!(
                "PARTITION {} VALUES LESS THAN (TO_DAYS('{}'))",
                generate_partition_name(day),
                day.format("%Y-%m-%d")
            ));
        }
    }
    Ok((definitions.is_empty(), definitions.join(", ")))
}

/// Go `calcNextTick`.
pub fn calc_next_tick(now: DateTime<Local>) -> Duration {
    let day = now.date_naive();
    let mut next = date_at_two(&Local, day);
    if next <= now {
        next = date_at_two(&Local, day.succ_opt().expect("date overflow"));
    }
    (next - now).to_std().unwrap_or_default()
}

fn date_at_two<Tz>(timezone: &Tz, day: NaiveDate) -> DateTime<Tz>
where
    Tz: TimeZone,
{
    date_at_hour(timezone, day, 2)
}

fn date_at_hour<Tz>(timezone: &Tz, day: NaiveDate, hour: u32) -> DateTime<Tz>
where
    Tz: TimeZone,
{
    let naive = day
        .and_hms_opt(hour, 0, 0)
        .expect("the requested hour is a valid naive time");
    tidb_go_zoneinfo::date(timezone, naive)
}

/// Go `validateDest`.
pub fn validate_dest(value: &str) -> Result<String, MysqlError> {
    tidb_variable::sysvar::validate_workload_repository_dest(value).map_err(MysqlError::from_sql_error)
}

/// Domain's owner-manager constructor.
pub type OwnerFactory = Arc<dyn Fn(&str, &str) -> Arc<dyn Manager> + Send + Sync>;

struct RuntimeState {
    enabled: bool,
    sampling_interval: u64,
    snapshot_interval: u64,
    retention_days: i64,
    owner: Option<Arc<dyn Manager>>,
    stop: Option<Arc<AtomicBool>>,
    threads: Vec<JoinHandle<()>>,
}

/// One Go `worker`, with package-external authorities expressed as traits.
pub struct Worker {
    store: Option<Arc<dyn RepositoryStore>>,
    sessions: Option<Arc<dyn SessionPool>>,
    owner_factory: Option<OwnerFactory>,
    instance_id: String,
    tables: Mutex<Vec<RepositoryTable>>,
    state: Mutex<RuntimeState>,
}

impl Worker {
    /// Go `initializeWorker` plus Domain-provided authorities.
    pub fn new(
        store: Option<Arc<dyn RepositoryStore>>,
        sessions: Option<Arc<dyn SessionPool>>,
        owner_factory: Option<OwnerFactory>,
        instance_id: impl Into<String>,
    ) -> Arc<Self> {
        Arc::new(Self {
            store,
            sessions,
            owner_factory,
            instance_id: instance_id.into(),
            tables: Mutex::new(workload_tables()),
            state: Mutex::new(RuntimeState {
                enabled: false,
                sampling_interval: 5,
                snapshot_interval: 3_600,
                retention_days: 7,
                owner: None,
                stop: None,
                threads: Vec::new(),
            }),
        })
    }

    fn get_session(&self) -> Box<dyn RepositorySession> {
        loop {
            if let Ok(session) = self
                .sessions
                .as_ref()
                .expect("repository session pool was checked before startup")
                .get()
            {
                return session;
            }
            bg_logger().warn("workload repository cannot init session", &[]);
            tidb_goruntime::proc::sleep(Duration::from_secs(1));
        }
    }

    fn execute_retry(
        session: &mut dyn RepositorySession,
        sql: &str,
        args: &[SqlArg],
    ) -> Result<Vec<Vec<SqlArg>>, String> {
        let mut errors = Vec::with_capacity(5);
        for _ in 0..5 {
            match run_query(session, sql, args) {
                Ok(rows) => return Ok(rows),
                Err(error) => errors.push(error),
            }
        }
        Err(errors.join("\n"))
    }

    /// Go `start`.
    pub fn start(self: &Arc<Self>) -> Result<(), MysqlError> {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        if state.stop.is_some() {
            return Ok(());
        }
        state.enabled = true;
        if self.sessions.is_none() {
            return Ok(());
        }
        let store = Arc::clone(
            self.store
                .as_ref()
                .ok_or_else(|| MysqlError::from_terror(
                    &workloadrepo_errors::ERR_UNSUPPORTED_ETCD_REQUIRED.gen_with_stack_by_args(&[]),
                ))?,
        );
        let factory = self
            .owner_factory
            .as_ref()
            .ok_or_else(|| "owner manager required for workload repository")?;
        let owner = factory("/tidb/workloadrepo/owner", "workloadrepo");
        let stop = Arc::new(AtomicBool::new(false));
        state.owner = Some(Arc::clone(&owner));
        state.stop = Some(Arc::clone(&stop));
        STMT_SUMMARY_BY_DIGEST_MAP.set_history_enabled(false);

        let worker = Arc::clone(self);
        let thread = tidb_goruntime::proc::spawn_thread(std::thread::Builder::new()
            .name("workloadrepo-prestart".to_owned()), move || {
                run_with_recover("prestart", || worker.run_repository(owner, store, stop));
            })
            .map_err(|error| error.to_string())?;
        state.threads.push(thread);
        Ok(())
    }

    /// Go `stop`.
    pub fn stop(&self) {
        let (owner, threads) = {
            let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
            state.enabled = false;
            let Some(stop) = state.stop.take() else {
                return;
            };
            stop.store(true, Ordering::Release);
            (state.owner.take(), std::mem::take(&mut state.threads))
        };
        for thread in threads {
            let _ = thread.join();
        }
        STMT_SUMMARY_BY_DIGEST_MAP.set_history_enabled(true);
        if let Some(owner) = owner {
            owner.close();
        }
    }

    /// Go `setRepositoryDest` after sysvar validation.
    pub fn set_repository_dest(self: &Arc<Self>, value: &str) -> Result<(), MysqlError> {
        match value {
            "table" => self.start(),
            _ => {
                self.stop();
                Ok(())
            }
        }
    }

    /// Go `changeSamplingInterval`.
    pub fn change_sampling_interval(&self, value: &str) -> Result<(), MysqlError> {
        let value = value.parse::<u64>().ok().filter(|_| !fake_interval_error())
            .ok_or_else(|| wrong_value_for_var(REPOSITORY_SAMPLING_INTERVAL, value))?;
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .sampling_interval = value;
        Ok(())
    }

    /// Go `changeSnapshotInterval`.
    pub fn change_snapshot_interval(&self, value: &str) -> Result<(), MysqlError> {
        let value = value.parse::<u64>().ok().filter(|_| !fake_interval_error())
            .ok_or_else(|| wrong_value_for_var(REPOSITORY_SNAPSHOT_INTERVAL, value))?;
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .snapshot_interval = value;
        Ok(())
    }

    /// Go `setRetentionDays`.
    pub fn set_retention_days(&self, value: &str) -> Result<(), MysqlError> {
        let value = value.parse::<i64>()
            .map_err(|_| wrong_value_for_var(REPOSITORY_RETENTION_DAYS, value))?;
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .retention_days = value;
        Ok(())
    }

    fn run_repository(
        self: Arc<Self>,
        owner: Arc<dyn Manager>,
        store: Arc<dyn RepositoryStore>,
        stop: Arc<AtomicBool>,
    ) {
        if let Err(error) = owner.campaign_owner(&[]) {
            bg_logger().error("repository could not campaign for owner", &[err_field(error)]);
        }
        while !stop.load(Ordering::Acquire) {
            if owner.is_owner() {
                bg_logger().info("repository has owner!", &[]);
                if let Err(error) = self.create_all_tables(Local::now()) {
                    bg_logger().error("workload repository cannot create tables", &[err_field(error)]);
                }
            }
            if self.check_tables_exist(Local::now()) {
                self.run_loops(owner, store, stop);
                return;
            }
            tidb_goruntime::proc::sleep(Duration::from_secs(1));
        }
    }

    fn run_loops(
        &self,
        owner: Arc<dyn Manager>,
        store: Arc<dyn RepositoryStore>,
        stop: Arc<AtomicBool>,
    ) {
        tidb_goruntime::thread::scope(|scope| {
            scope.spawn(|| run_with_recover("sample", || self.run_sampling_loop(&stop)));
            scope.spawn(|| run_with_recover("snapshot", || {
                self.run_snapshot_loop(owner.as_ref(), store.as_ref(), &stop);
            }));
            scope.spawn(|| run_with_recover("housekeeper", || {
                self.run_housekeeping_loop(owner.as_ref(), &stop);
            }));
        });
    }

    fn run_sampling_loop(&self, stop: &AtomicBool) {
        let initial = self
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .sampling_interval;
        let mut last_interval = initial;
        let mut next = Instant::now() + Duration::from_secs(initial);
        while !stop.load(Ordering::Acquire) {
            let interval = self
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .sampling_interval;
            let now = Instant::now();
            if interval != last_interval {
                last_interval = interval;
                next = now + Duration::from_secs(interval);
            }
            if interval > 0 && now >= next {
                self.sample_all();
                next = now + Duration::from_secs(interval);
            }
            tidb_goruntime::proc::sleep(Duration::from_millis(20));
        }
    }

    fn run_snapshot_loop(
        &self,
        owner: &dyn Manager,
        store: &dyn RepositoryStore,
        stop: &AtomicBool,
    ) {
        let (sender, receiver) = tidb_goruntime::chan::unbounded::<Vec<u8>>();
        let callback = Arc::new(move |value| {
            let _ = sender.send(value);
        });
        let _watcher = store.watch(SNAP_ID_KEY, callback).ok();
        let initial = self
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .snapshot_interval;
        let mut last_interval = initial;
        let mut next = Instant::now() + Duration::from_secs(initial);
        while !stop.load(Ordering::Acquire) {
            let interval = self
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .snapshot_interval;
            let now = Instant::now();
            if interval != last_interval {
                last_interval = interval;
                next = now + Duration::from_secs(interval);
            }
            if now >= next {
                if owner.is_owner() {
                    match self.take_snapshot_inner() {
                        Ok(snap_id) => bg_logger().info(
                            "workload repository ran snapshot",
                            &[tidb_log::Field::string("owner", &self.instance_id), Field::new("snapID", Value::U64(snap_id))],
                        ),
                        Err(error) => bg_logger().info("workload repository snapshot failed", &[err_field(error)]),
                    }
                }
                next = now + Duration::from_secs(interval);
            }
            let mut last_update = None;
            while let Ok(value) = receiver.try_recv() {
                last_update = Some(value);
            }
            if let Some(value) = last_update {
                match parse_snap_id(&value) {
                    Ok(snap_id) => self.snapshot_all(snap_id),
                    Err(error) => bg_logger().info(
                        "workload repository snapshot failed: could not parse snapID",
                        &[tidb_log::Field::string("snapID", String::from_utf8_lossy(&value)), err_field(error)],
                    ),
                }
            }
            tidb_goruntime::proc::sleep(Duration::from_millis(20));
        }
    }

    fn run_housekeeping_loop(&self, owner: &dyn Manager, stop: &AtomicBool) {
        self.run_housekeeping_loop_with(owner, stop, calc_next_tick);
    }

    /// Go `getHouseKeeper`, with its next-tick function kept as the source
    /// test seam and with the timer left unarmed after a non-owner tick or an
    /// error.
    fn run_housekeeping_loop_with(
        &self,
        owner: &dyn Manager,
        stop: &AtomicBool,
        next_tick: impl Fn(DateTime<Local>) -> Duration,
    ) {
        let mut next = Some(Instant::now() + next_tick(Local::now()));
        while !stop.load(Ordering::Acquire) {
            let now = Instant::now();
            if next.is_some_and(|deadline| now >= deadline) {
                if !owner.is_owner() {
                    next = None;
                } else {
                    let retention = self
                        .state
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .retention_days;
                    let current = Local::now();
                    if self.create_all_partitions(current).is_ok()
                        && self.drop_old_partitions(current, retention).is_ok()
                    {
                        next = Some(Instant::now() + next_tick(Local::now()));
                    } else {
                        next = None;
                    }
                }
            }
            tidb_goruntime::proc::sleep(Duration::from_millis(20));
        }
    }

    /// Go package-level `takeSnapshot`; internal errors are deliberately masked.
    pub fn take_snapshot(&self) -> Result<(), MysqlError> {
        // Go's package-level wrapper holds the worker mutex across the full
        // manual snapshot initiation, serializing it with start/stop and
        // interval changes.
        let state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        if !state.enabled {
            return Err(MysqlError::from_terror(
                &workloadrepo_errors::ERR_WORKLOAD_NOT_STARTED.gen_with_stack_by_args(&[]),
            ));
        }
        let result = self.take_snapshot_inner();
        drop(state);
        match result {
            Ok(snap_id) => {
                bg_logger().info(
                    "workload repository ran manual snapshot",
                    &[tidb_log::Field::string("owner", &self.instance_id), Field::new("snapID", Value::U64(snap_id))],
                );
                Ok(())
            }
            Err(error) => {
                bg_logger().info(
                    "workload repository manual snapshot failed",
                    &[tidb_log::Field::string("owner", &self.instance_id), err_field(error)],
                );
                Err(MysqlError::from_terror(
                    &workloadrepo_errors::ERR_COULD_NOT_START_SNAPSHOT.gen_with_stack_by_args(&[]),
                ))
            }
        }
    }

    fn take_snapshot_inner(&self) -> Result<u64, String> {
        let store = self
            .store
            .as_ref()
            .ok_or_else(|| "etcd client required".to_owned())?;
        let mut session = self.get_session();
        let mut last_error = String::new();
        for _ in 0..SNAPSHOT_RETRIES {
            let current = match store.get(SNAP_ID_KEY) {
                Ok(current) => current,
                Err(error) => {
                    last_error = format!("cannot get current snapid: {error}");
                    continue;
                }
            };
            let resolved = match current {
                Some(value) if !value.is_empty() => (parse_snap_id(&value), false),
                // Go's `etcdGet` returns the empty string both when the key is
                // absent and when its stored value is empty; `getSnapID`
                // treats both cases as `errKeyNotFound` and recovers from the
                // repository table's maximum snapshot ID.
                Some(_) | None => (Self::query_max_snap_id(session.as_mut()), true),
            };
            let (snap_id, absent) = match resolved {
                (Ok(snap_id), absent) => (snap_id, absent),
                (Err(error), _) => {
                    last_error = format!("cannot get current snapid: {error}");
                    continue;
                }
            };
            let next = snap_id.wrapping_add(1);
            if let Err(error) = run_query(
                session.as_mut(),
                &format!("INSERT INTO `{WORKLOAD_SCHEMA}`.`{HIST_SNAPSHOTS}` (`BEGIN_TIME`, `SNAP_ID`) VALUES (now(), %?) ON DUPLICATE KEY UPDATE `BEGIN_TIME` = now()"),
                &[SqlArg::UInt(next)],
            ) {
                last_error = format!("could not insert into hist_snapshots: {error}");
                continue;
            }
            let succeeded = if absent {
                store.create(SNAP_ID_KEY, next.to_string().as_bytes())
            } else {
                store.compare_value_and_put(
                    SNAP_ID_KEY,
                    snap_id.to_string().as_bytes(),
                    next.to_string().as_bytes(),
                )
            };
            let succeeded = match succeeded {
                Ok(succeeded) => succeeded,
                Err(error) => {
                    last_error = format!("cannot update current snapid to {snap_id}: {error}");
                    continue;
                }
            };
            if succeeded {
                return Ok(snap_id);
            }
            // Go `etcdCreate` / `etcdCAS` whose transaction did not succeed.
            let key = String::from_utf8_lossy(SNAP_ID_KEY);
            last_error = if absent {
                format!("cannot update current snapid to {snap_id}: failed to create etcd [{key}:{next}]")
            } else {
                format!(
                    "cannot update current snapid to {snap_id}: failed to update etcd [{key}:{snap_id}] to [{key}:{next}]"
                )
            };
        }
        Err(last_error)
    }

    fn query_max_snap_id(session: &mut dyn RepositorySession) -> Result<u64, String> {
        let rows = run_query(
            session,
            &format!("SELECT MAX(`SNAP_ID`) FROM `{WORKLOAD_SCHEMA}`.`{HIST_SNAPSHOTS}`"),
            &[],
        )?;
        let Some(value) = rows.first().and_then(|row| row.first()) else {
            return Err("no rows returned when querying max snap id".to_owned());
        };
        match value {
            SqlArg::Null => Ok(0),
            SqlArg::UInt(value) => Ok(*value),
            SqlArg::String(_) => Err("MAX(SNAP_ID) returned a non-integer".to_owned()),
        }
    }

    fn sample_all(&self) {
        let tables = self
            .tables
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        tidb_goruntime::thread::scope(|scope| {
            for table in tables
                .iter()
                .filter(|table| table.table_type == TableType::Sampling)
            {
                scope.spawn(move || {
                    self.sampling_table(table);
                });
            }
        });
    }

    fn snapshot_all(&self, snap_id: u64) {
        let tables = self
            .tables
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        let snapshot_tables = tables
            .iter()
            .filter(|table| table.table_type == TableType::Snapshot)
            .collect::<Vec<_>>();
        let errors = Mutex::new(vec![None; snapshot_tables.len()]);
        tidb_goruntime::thread::scope(|scope| {
            for (index, table) in snapshot_tables.into_iter().enumerate() {
                let errors = &errors;
                scope.spawn(move || {
                    if let Err(error) = self.snapshot_table(snap_id, table) {
                        errors.lock().unwrap_or_else(|error| error.into_inner())[index] =
                            Some(error);
                    }
                });
            }
        });
        let joined = errors
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .iter()
            .filter_map(Option::as_deref)
            .collect::<Vec<_>>()
            .join("\n");
        let error_arg = if joined.is_empty() {
            SqlArg::Null
        } else {
            SqlArg::String(joined)
        };
        let mut session = self.get_session();
        if let Err(error) = run_query(
            session.as_mut(),
            &format!("UPDATE `{WORKLOAD_SCHEMA}`.`{HIST_SNAPSHOTS}` SET `END_TIME` = now(), `ERROR` = COALESCE(CONCAT(ERROR, %?), ERROR, %?) WHERE `SNAP_ID` = %?"),
            &[error_arg.clone(), error_arg, SqlArg::UInt(snap_id)],
        ) {
            bg_logger().info(
                "workload repository snapshot failed: could not update hist_snapshots",
                &[err_field(error)],
            );
        }
    }

    /// Go `samplingTable`.
    fn sampling_table(&self, table: &RepositoryTable) {
        let mut session = self.get_session();
        let insert = match self.insert_statement(table, session.as_mut()) {
            Ok(insert) => insert,
            Err(error) => {
                bg_logger().info(
                    "workload repository sampling failed: could not generate insert statement",
                    &[tidb_log::Field::string("tbl", &table.dest_table), err_field(error)],
                );
                return;
            }
        };
        if let Err(error) = run_query(session.as_mut(), &insert, &[SqlArg::String(self.instance_id.clone())]) {
            bg_logger().info(
                "workload repository sampling failed: could not run insert statement",
                &[tidb_log::Field::string("tbl", &table.dest_table), err_field(error)],
            );
        }
    }

    /// Go `snapshotTable`.
    fn snapshot_table(&self, snap_id: u64, table: &RepositoryTable) -> Result<(), String> {
        let mut session = self.get_session();
        let insert = self.insert_statement(table, session.as_mut()).map_err(|error| {
            format!("could not generate insert statement for `{}`: {error}", table.dest_table)
        })?;
        run_query(
            session.as_mut(),
            &insert,
            &[SqlArg::UInt(snap_id), SqlArg::String(self.instance_id.clone())],
        )
        .map(|_| ())
        .map_err(|error| format!("could not run insert statement for `{}`: {error}", table.dest_table))
    }

    /// Go `repositoryTable.insertStmt`, built on its first use.
    fn insert_statement(
        &self,
        table: &RepositoryTable,
        session: &mut dyn RepositorySession,
    ) -> Result<String, String> {
        if !table.insert_stmt.is_empty() {
            return Ok(table.insert_stmt.clone());
        }
        let built = build_insert_query(table, &session.table_info(&table.schema, &table.table)?)?;
        if let Some(shared) = self
            .tables
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .iter_mut()
            .find(|candidate| candidate.dest_table == table.dest_table)
        {
            shared.insert_stmt.clone_from(&built);
        }
        Ok(built)
    }

    fn create_all_tables(&self, now: DateTime<Local>) -> Result<(), String> {
        let mut session = self.get_session();
        if !session.schema_exists(WORKLOAD_SCHEMA) {
            Self::execute_retry(
                session.as_mut(),
                &format!("create database if not exists {WORKLOAD_SCHEMA}"),
                &[],
            )?;
        }
        let mut tables = self
            .tables
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        for table in tables.iter_mut() {
            if session
                .table_info(WORKLOAD_SCHEMA, &table.dest_table)
                .is_ok()
            {
                continue;
            }
            let mut create = if table.table_type == TableType::Metadata {
                table.create_stmt.clone()
            } else {
                let source = session.table_info(&table.schema, &table.table)?;
                build_create_query(table, &source)?
            };
            let (_, definitions) = generate_partition_ranges(&[], now)?;
            let column = if table.table_type == TableType::Metadata {
                "BEGIN_TIME"
            } else {
                "TS"
            };
            let _ = write!(
                create,
                " PARTITION BY RANGE( TO_DAYS({column}) ) ({definitions})"
            );
            Self::execute_retry(session.as_mut(), &create, &[])?;
        }
        drop(tables);
        self.create_all_partitions(now)
    }

    fn check_tables_exist(&self, now: DateTime<Local>) -> bool {
        let mut session = self.get_session();
        self.tables
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .iter()
            .all(|table| {
                session
                    .table_info(WORKLOAD_SCHEMA, &table.dest_table)
                    .ok()
                    .and_then(|info| info.partitions.last().cloned())
                    .and_then(|name| parse_partition_name(&name).ok())
                    .is_some_and(|last| last > now.date_naive().succ_opt().unwrap())
            })
    }

    fn create_all_partitions(&self, now: DateTime<Local>) -> Result<(), String> {
        let mut session = self.get_session();
        for table in self
            .tables
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .iter()
        {
            Self::create_partition(session.as_mut(), &table.dest_table, now)?;
        }
        Ok(())
    }

    /// Go `createPartition`.
    fn create_partition(
        session: &mut dyn RepositorySession,
        table: &str,
        now: DateTime<Local>,
    ) -> Result<(), String> {
        let info = session.table_info(WORKLOAD_SCHEMA, table).inspect_err(|error| {
            bg_logger().info(
                "workload repository cannot get table",
                &[tidb_log::Field::string("tbl", table), err_field(error)],
            );
        })?;
        let (skip, definitions) = generate_partition_ranges(&info.partitions, now).inspect_err(|error| {
            bg_logger().info(
                "workload repository cannot generate partition definitions",
                &[tidb_log::Field::string("table", table), err_field(error)],
            );
        })?;
        if !skip {
            let sql = format!("ALTER TABLE `{WORKLOAD_SCHEMA}`.`{table}` ADD PARTITION ({definitions})");
            Self::execute_retry(session, &sql, &[]).inspect_err(|error| {
                bg_logger().info(
                    "workload repository cannot add partitions",
                    &[tidb_log::Field::string("parts", &sql), err_field(error)],
                );
            })?;
        }
        Ok(())
    }

    /// Go `dropOldPartition`.
    fn drop_old_partition(
        session: &mut dyn RepositorySession,
        table: &str,
        now: DateTime<Local>,
        retention: i64,
    ) -> Result<(), String> {
        let info = session
            .table_info(WORKLOAD_SCHEMA, table)
            .map_err(|error| format!("workload repository could not find table `{table}`: {error}"))?;
        if info.partitions.is_empty() {
            return Err(format!("workload repository could not load partition information for '{table}'"));
        }
        for partition in info.partitions {
            let day = parse_partition_name(&partition).map_err(|error| {
                format!("workload repository could not cannot parse partition name ({partition}) for '{table}': {error}")
            })?;
            let partition_midnight = date_at_hour(&Local, day, 0);
            if now.signed_duration_since(partition_midnight).num_hours() / 24 < retention {
                continue;
            }
            Self::execute_retry(
                session,
                &format!("ALTER TABLE `{WORKLOAD_SCHEMA}`.`{table}` DROP PARTITION `{partition}`"),
                &[],
            )
            .map_err(|error| {
                format!("workload repository cannot drop partition ({partition}) on '{table}': {error}")
            })?;
        }
        Ok(())
    }

    fn drop_old_partitions(&self, now: DateTime<Local>, retention: i64) -> Result<(), String> {
        if retention == 0 {
            // disabled housekeeping
            return Ok(());
        }
        let mut session = self.get_session();
        let mut errors = Vec::new();
        for table in self
            .tables
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .iter()
        {
            if let Err(error) = Self::drop_old_partition(session.as_mut(), &table.dest_table, now, retention) {
                bg_logger().warn("workload repository could not drop partitions", &[err_field(&error)]);
                errors.push(error);
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("\n"))
        }
    }

    /// Whether the worker is enabled.
    pub fn enabled(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .enabled
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        if let Some(stop) = self
            .state
            .get_mut()
            .unwrap_or_else(|error| error.into_inner())
            .stop
            .as_ref()
        {
            stop.store(true, Ordering::Release);
        }
    }
}

#[cfg(test)]
mod tests;
