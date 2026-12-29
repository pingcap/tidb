// Copyright 2025 PingCAP, Inc.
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

//! Go `pkg/domain/plan_replayer.go`: the bookkeeping around plan-replayer
//! dumps — which capture tasks are outstanding, which are running, which are
//! finished, what gets written into `mysql.plan_replayer_status`, and the
//! periodic GC of dump files on external storage.
//!
//! The dumping itself is `plan_replayer_dump.go`: its archive file-name
//! constants, its sql-meta TOML keys, the `dumpSQLMeta` record builder
//! ([`build_sql_meta_records`]) and `DumpPlanReplayerInfo`
//! ([`dump_plan_replayer_info`]) are at the end of this file.
//!
//! ## Symbols ported
//!
//! `parseTime` ([`parse_time`]), `dumpFileGcChecker` ([`DumpFileGcChecker`]),
//! `GCDumpFiles` ([`DumpFileGcChecker::gc_dump_files`]), `setupSctx`
//! ([`DumpFileGcChecker::setup_sctx`]), `gcDumpFilesByPath`
//! ([`DumpFileGcChecker::gc_dump_files_by_path`]),
//! `deletePlanReplayerStatus` ([`delete_plan_replayer_status`]),
//! `insertPlanReplayerStatus` ([`insert_plan_replayer_status`]),
//! `insertPlanReplayerErrorStatusRecord`
//! ([`insert_plan_replayer_error_status_record`]),
//! `insertPlanReplayerSuccessStatusRecord`
//! ([`insert_plan_replayer_success_status_record`]), `planReplayerHandle`
//! ([`PlanReplayerHandle`]) and its `SendTask`
//! ([`PlanReplayerHandle::send_task`]), `planReplayerTaskCollectorHandle`
//! ([`PlanReplayerTaskCollectorHandle`]) with `CollectPlanReplayerTask`,
//! `GetTasks`, `setupTasks`, `removeTask` and `collectAllPlanReplayerTask`,
//! `planReplayerDumpTaskStatus` ([`PlanReplayerDumpTaskStatus`]) with all
//! eight of its methods, `planReplayerTaskDumpWorker`
//! ([`PlanReplayerTaskDumpWorker`]) with `run`, `handleTask` and
//! `HandleTask`, `planReplayerTaskDumpHandle`
//! ([`PlanReplayerTaskDumpHandle`]) with `GetTaskStatus`,
//! `take_receiver` (standing in for Go `GetWorker`), `Close` and
//! `DrainTask`, `checkUnHandledReplayerTask`
//! ([`check_un_handled_replayer_task`]), `CheckPlanReplayerTaskExists`
//! ([`check_plan_replayer_task_exists`]), `PlanReplayerStatusRecord`, and
//! `PlanReplayerDumpTask`.
//!
//! ## Narrowings, all named
//!
//! - `// boundary:` Go `PlanReplayerDumpTask`'s payload carries
//!   `SessionVars` and `ExecStmts` as what the dump reads of them
//!   ([`PlanReplayerSessionVars`] and the statements' `Text()`), and
//!   `SessionBindings` as the nine rows `dumpSessionBindRecords` writes.
//!   `TblStats` is set by Go's capture and never read; the writer Go stores
//!   in `Zf` stays with the [`PlanReplayerDumper`] implementor.
//! - `// boundary:` Go `pkg/planner/extstore.GetGlobalExtStorage(ctx)` plus
//!   `storeapi.Storage.WalkDir`/`DeleteFile` → [`DumpFileStorage`]. Go's
//!   `WalkDir` takes a callback and a `*storeapi.WalkOption{SubDir: path}`;
//!   the callback here never returns a non-nil error, so listing the names
//!   first is equivalent. The per-file size the callback receives is unused.
//! - Go `sessionctx.Context.GetSQLExecutor()` and
//!   `GetRestrictedSQLExecutor()` are `tidb_sqlexec`'s [`SqlExecutor`] and
//!   [`RestrictedSqlExecutor`], run under [`plan_replayer_ctx`]. Both
//!   `ExecuteInternal` call sites branch on `rs == nil` and then on
//!   `len(rows) > 0`, and `rs == nil` means the *opposite* thing in the two
//!   of them — "assume unhandled" in `checkUnHandledReplayerTask`, "assume
//!   absent" in `CheckPlanReplayerTaskExists`; [`execute_internal_rows`]
//!   keeps Go's nil record set as `None`.
//! - `// boundary:` Go `pkg/domain/infosync.GetServerInfo()` →
//!   [`ServerInfoSource`], which yields the `IP`/`Port` pair that
//!   `net.JoinHostPort` turns into the `instance` column. `infosync` is
//!   unported. The failure path is not narrowed: it becomes the literal
//!   `"unknown"`, as in Go.
//! - `// boundary:` Go `replayer.GeneratePlanReplayerFile` and
//!   `DumpPlanReplayerInfo` → [`PlanReplayerDumper`]. The first returns
//!   `(io.WriteCloser, fileName, error)`; here it returns just the file name
//!   and the implementor keeps the writer, since nothing in this file touches
//!   it beyond assigning `task.Zf`.
//! - `// boundary:` Go `pkg/domain/metrics` — `PlanReplayerCaptureTaskSendCounter`,
//!   `PlanReplayerCaptureTaskDiscardCounter` and `PlanReplayerRegisterTaskGauge`
//!   are reproduced against the workspace registry, not the Go prometheus
//!   metrics package. Each is named at its site.
//! - `// boundary:` Go `pkg/util.Recover(metrics.LabelDomain, ...)` in
//!   `handleTask` — Go swallows a panic in the worker so the loop survives.
//!   `run` reproduces that with `catch_unwind` around `handle_task`.
//! - `// boundary:` Go `logutil.BgLogger()` — dropped throughout.
//!
//! ## Go behaviors reproduced rather than tidied
//!
//! 1. **The GC comparison is inclusive.** `canGC = !createTime.After(target)`
//!    is "created at or before the cutoff", so a file whose timestamp is
//!    exactly the cutoff is deleted. `GCDumpFiles(ctx, 0, 0)` therefore
//!    deletes everything, which is what upstream's
//!    `TestPlanReplayerDifferentGC` asserts. Reproduced and tested.
//! 2. **`capture_normal_replayer_*.zip` counts as a capture file.** The
//!    branch is `strings.Contains(baseName, "replayer") &&
//!    strings.Contains(baseName, "capture")`, and
//!    `replayer.generatePlanReplayerFileName` emits
//!    `capture_normal_replayer_...` for a capture. Such a file gets the *capture* retention, not the
//!    default one — upstream's own GC test depends on it.
//! 3. **Any file whose name merely contains `replayer` triggers a status
//!    delete.** `isPlanReplayer` is a substring test on the base name, not on
//!    the dump's provenance, and the token handed to the delete is that base
//!    name. An `extract_*.zip` is parsed for its time and GCed but leaves the
//!    status table alone.
//! 4. **`clearFinishedTask` runs once per deleted replayer file**, wiping the
//!    whole finished-task set each time, not just the entry for that file.
//! 5. **A failed status insert is retried once without `origin_sql`, and the
//!    retry's failure is only logged.** The record is then lost. Reproduced:
//!    [`insert_plan_replayer_success_status_record`] returns `Ok(())` in
//!    that case, exactly as Go returns nothing.
//! 6. **`SendTask` removes the task key from the collector only for
//!    non-continuous captures**, and only when the channel accepted the task;
//!    a full channel discards the task outright rather than blocking the
//!    query that produced it.
//! 7. **`handleTask` releases the running key only when it took it**, and
//!    marks a task finished only for continuous captures that succeeded — so
//!    a one-shot capture can be re-dumped, while a continuous one is
//!    suppressed until the next GC clears the set (behavior 4).
//! 8. **`HandleTask` reports success for an already-handled task.** When
//!    `checkUnHandledReplayerTask` says the task was processed, the worker
//!    returns `true` without dumping anything — which, for a continuous
//!    capture, also marks it finished.
//!
//! ## Where this port is deliberately more conservative than Go
//!
//! - `parseTime` returns Go's `time.Unix(0, i)` for *any* integer between the
//!   last `_` and the last `.`, including a negative one. That is kept, but
//!   an integer that does not fit in `i64` is an error here as it is in Go
//!   (`strconv.ParseInt(..., 10, 64)`), so a truncated or extended timestamp
//!   can never be read as a valid one — the case upstream's
//!   `TestDumpGCFileParseTime` pins with its `%v1.zip` name.
//! - Go's `p.sctx != nil` guards a block that also dereferences
//!   `p.planReplayerTaskStatus`, which is a *separate* nil-able field: a
//!   checker with a session but no status would panic there.
//!   [`DumpFileGcChecker`] takes the two together as one
//!   [`GcStatusHook`], so that state is unrepresentable.

use std::collections::{BTreeSet, HashSet};
use tidb_goruntime::chan::{Receiver, Sender, TrySendError};
use tidb_goruntime::sync::{Mutex, RwLock};
use std::time::Duration;

use chrono::{DateTime, Utc};
use tidb_ast::{SelectStmt, Stmt, TableRef, Visitable as _, Visitor};
use tidb_mysql::to_lowercase as go_simple_lowercase;
use tidb_stats_handle_metrics::domain_metrics;

use tidb_log::{Field, Value};
use tidb_logutil::zap_error;
use tidb_replayer::PlanReplayerTaskKey;
use tidb_datatype::Datum;
use tidb_sqlescape::SqlArg;
use tidb_sqlexec::{RestrictedSqlExecutor, SqlExecutor};
use tikv_client::trace::TraceContext;
use tikv_client::util::with_internal_source_type;

/// Go `"select sql_digest, plan_digest from mysql.plan_replayer_task"`
/// (`plan_replayer.go:305`).
pub const COLLECT_ALL_TASKS_SQL: &str =
    "select sql_digest, plan_digest from mysql.plan_replayer_task";

/// Go `"delete from mysql.plan_replayer_status where token = %?"`
/// (`plan_replayer.go:137`).
pub const DELETE_STATUS_BY_TOKEN_SQL: &str =
    "delete from mysql.plan_replayer_status where token = %?";

/// Go's error-record insert (`plan_replayer.go:167`).
pub const INSERT_ERROR_STATUS_SQL: &str = "insert into mysql.plan_replayer_status (sql_digest, plan_digest, origin_sql, fail_reason, instance) values (%?,%?,%?,%?,%?)";

/// Go's success-record insert (`plan_replayer.go:186`).
pub const INSERT_SUCCESS_STATUS_SQL: &str = "insert into mysql.plan_replayer_status (sql_digest, plan_digest, origin_sql, token, instance) values (%?,%?,%?,%?,%?)";

/// Go's success-record insert retried without `origin_sql`
/// (`plan_replayer.go:202`).
pub const INSERT_SUCCESS_STATUS_NO_SQL: &str = "insert into mysql.plan_replayer_status (sql_digest, plan_digest, token, instance) values (%?,%?,%?,%?)";

/// Go's `instance` value when `infosync.GetServerInfo` fails
/// (`plan_replayer.go:150`).
pub const UNKNOWN_INSTANCE: &str = "unknown";

/// The substring that marks a dump file as a plan-replayer file
/// (`plan_replayer.go:107`).
pub const REPLAYER_MARKER: &str = "replayer";

/// The substring that marks a dump file as a capture file
/// (`plan_replayer.go:108`).
pub const CAPTURE_MARKER: &str = "capture";

/// Errors this module can produce.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlanReplayerError {
    /// Go `errors.New("failed to parse the file :" + s)` (`plan_replayer.go:62`).
    ParseFileTime(String),
    /// A statement's error, with the code Go's error value keeps.
    Sql(Box<tidb_terror::MysqlError>),
    /// Anything a collaborator reports: the SQL executor, the storage, or the
    /// dumper. Go wraps some of these with `errors.Trace`, which adds no
    /// semantics.
    Other(String),
}

impl std::fmt::Display for PlanReplayerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ParseFileTime(name) => write!(f, "failed to parse the file :{name}"),
            Self::Sql(error) => f.write_str(&error.message),
            Self::Other(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for PlanReplayerError {}

/// Go `PlanReplayerStatusRecord` (`plan_replayer.go:563`): one row of
/// `mysql.plan_replayer_status`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PlanReplayerStatusRecord {
    /// Go `PlanReplayerStatusRecord.SQLDigest`.
    pub sql_digest: String,
    /// Go `PlanReplayerStatusRecord.PlanDigest`.
    pub plan_digest: String,
    /// Go `PlanReplayerStatusRecord.OriginSQL`.
    pub origin_sql: String,
    /// Go `PlanReplayerStatusRecord.Token`.
    pub token: String,
    /// Go `PlanReplayerStatusRecord.FailedReason`. A non-empty value routes
    /// the record to the error insert; Go tests `len(...) > 0`, so an empty
    /// string means success, not "no reason given".
    pub failed_reason: String,
}

/// Go `PlanReplayerDumpTask` (`plan_replayer.go:572`), reduced to the fields
/// this file reads. See the module doc for the payload fields left out and
/// why.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PlanReplayerDumpTask {
    /// Go's embedded `replayer.PlanReplayerTaskKey`.
    pub key: PlanReplayerTaskKey,
    /// Go `PlanReplayerDumpTask.FileName`, filled in by the worker from
    /// `replayer.GeneratePlanReplayerFile`.
    pub file_name: Option<String>,
    /// Go `PlanReplayerDumpTask.PresignedURL`. Never read here; carried
    /// because it is a plain string and the dumper needs it.
    pub presigned_url: Option<String>,
    /// Go `PlanReplayerDumpTask.IsCapture`.
    pub is_capture: bool,
    /// Go `PlanReplayerDumpTask.IsContinuesCapture`.
    pub is_continues_capture: bool,
    /// Go `PlanReplayerDumpTask.StartTS`.
    pub start_ts: u64,
    /// Go `PlanReplayerDumpTask.Analyze`: `PLAN REPLAYER DUMP EXPLAIN
    /// ANALYZE`.
    pub analyze: bool,
    /// Go `PlanReplayerDumpTask.EncodedPlan`, a capture's plan.
    pub encoded_plan: String,
    /// Go `PlanReplayerDumpTask.SessionBindings` as the nine fields
    /// `dumpSessionBindRecords` writes per binding.
    pub session_bindings: Vec<Vec<String>>,
    /// Go `PlanReplayerDumpTask.SessionVars`: the capturing session's
    /// variables, read when the task is sent.
    pub session_vars: PlanReplayerSessionVars,
    /// Go `PlanReplayerDumpTask.ExecStmts` as their `Text()`.
    pub exec_stmts: Vec<String>,
}

/// Go `*variable.SessionVars` as `DumpPlanReplayerInfo` reads it: the current
/// database and every system variable's session-or-global value, read off
/// the session the task describes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PlanReplayerSessionVars {
    /// Go `SessionVars.CurrentDB`.
    pub current_db: String,
    /// Go `GetSessionOrGlobalSystemVar` of every registered variable.
    pub values: std::collections::BTreeMap<String, Result<String, String>>,
}

impl PlanReplayerSessionVars {
    /// Go `sessionVars.GetSessionOrGlobalSystemVar(ctx, name)`.
    ///
    /// # Errors
    /// The read's error, or an unknown variable.
    pub fn get_session_or_global_system_var(&self, name: &str) -> Result<String, String> {
        self.values.get(name).cloned().unwrap_or_else(|| Err(format!("unknown system variable '{name}'")))
    }
}

/// Go `infosync.ServerInfo`'s two fields that reach the `instance` column.
///
/// boundary: Go `pkg/domain/infosync.GetServerInfo()`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerInfo {
    /// Go `ServerInfo.IP`.
    pub ip: String,
    /// Go `ServerInfo.Port` (a `uint`, formatted with
    /// `strconv.FormatUint`).
    pub port: u64,
}

/// boundary: Go `infosync.GetServerInfo()`.
pub trait ServerInfoSource {
    /// # Errors
    /// Whatever `infosync` reports; the caller turns any error into
    /// [`UNKNOWN_INSTANCE`].
    fn get_server_info(&self) -> Result<ServerInfo, PlanReplayerError>;
}

/// Go `SetupPlanReplayerHandle`'s
/// `kv.WithInternalSourceType(context.Background(),
/// kv.InternalTxnStatsForegroundPriority)`: the context every statement of
/// this file runs under.
#[must_use]
pub fn plan_replayer_ctx() -> TraceContext {
    with_internal_source_type(
        &TraceContext::new(),
        tidb_kv::INTERNAL_TXN_STATS_FOREGROUND_PRIORITY,
    )
}

/// Go `exec.ExecuteInternal(ctx, sql)` followed by
/// `sqlexec.DrainRecordSet(ctx, rs, 8)` and the deferred `rs.Close()`;
/// `None` is Go's nil record set.
///
/// # Errors
/// Whatever the executor or the drain reports.
pub fn execute_internal_rows<E: SqlExecutor + ?Sized>(
    exec: &E,
    sql: &str,
) -> Result<Option<Vec<Vec<Datum>>>, PlanReplayerError> {
    let ctx = plan_replayer_ctx();
    let Some(mut rs) = exec.execute_internal(&ctx, sql, &[]).map_err(sql_exec_error)? else {
        return Ok(None);
    };
    let rows = tidb_sqlexec::drain_record_set(&ctx, rs.as_mut(), 8);
    let _ = rs.close();
    rows.map(Some).map_err(sql_exec_error)
}

/// Go `exec.ExecRestrictedSQL(ctx1, nil, sql, params...)`, the rows
/// discarded as every caller here does.
///
/// # Errors
/// Whatever the executor reports. Every caller in this file logs and
/// continues.
pub fn exec_restricted_sql<E: RestrictedSqlExecutor + ?Sized>(
    exec: &E,
    sql: &str,
    params: &[&str],
) -> Result<(), PlanReplayerError> {
    let params = params.iter().map(|param| SqlArg::from(*param)).collect::<Vec<_>>();
    exec.exec_restricted_sql(&plan_replayer_ctx(), &[], sql, &params)
        .map(drop)
        .map_err(sql_exec_error)
}

pub(crate) fn sql_exec_error(error: tidb_sqlexec::SqlExecError) -> PlanReplayerError {
    match error.downcast::<tidb_terror::MysqlError>() {
        Ok(error) => PlanReplayerError::Sql(error),
        Err(error) => PlanReplayerError::Other(error.to_string()),
    }
}

/// boundary: Go `extstore.GetGlobalExtStorage(ctx)` plus the two
/// `storeapi.Storage` methods `gcDumpFilesByPath` uses.
pub trait DumpFileStorage {
    /// Go `storage.WalkDir(ctx, &storeapi.WalkOption{SubDir: path}, fn)`,
    /// collected into the file names the callback would have seen. Names are
    /// storage-relative paths; the caller takes `filepath.Base` of each.
    ///
    /// # Errors
    /// Whatever the walk reports. Go logs it and stops walking that path.
    fn walk_dir(&self, sub_dir: &str) -> Result<Vec<String>, PlanReplayerError>;

    /// Go `storage.DeleteFile(ctx, fileName)`.
    ///
    /// # Errors
    /// Whatever the storage reports. Go logs it and moves to the next file
    /// *without* touching the status table.
    fn delete_file(&self, file_name: &str) -> Result<(), PlanReplayerError>;
}

/// boundary: Go `replayer.GeneratePlanReplayerFile` and
/// `DumpPlanReplayerInfo` (`plan_replayer_dump.go`).
pub trait PlanReplayerDumper {
    /// Go `replayer.GeneratePlanReplayerFile(ctx, storage, isCapture,
    /// isContinuesCapture)`,
    /// returning only the generated file name; the `io.WriteCloser` stays
    /// with the implementor.
    ///
    /// # Errors
    /// Whatever file creation reports.
    fn generate_plan_replayer_file(
        &self,
        is_capture: bool,
        is_continues_capture: bool,
    ) -> Result<String, PlanReplayerError>;

    /// Go `DumpPlanReplayerInfo(ctx, sctx, task)`.
    ///
    /// # Errors
    /// Whatever the dump reports.
    fn dump_plan_replayer_info(&self, task: &PlanReplayerDumpTask)
        -> Result<(), PlanReplayerError>;
}

/// Go `parseTime` (`plan_replayer.go:59`): read the nanosecond timestamp that
/// a dump file name carries between its last `_` and its last `.`.
///
/// The three rejections are Go's, in Go's order: no `_`, no `.`, and a `.`
/// that is not strictly more than one character past the `_` — so an empty
/// number is rejected, and a `.` before the `_` is too.
///
/// # Errors
/// [`PlanReplayerError::ParseFileTime`] carrying the offending name, exactly
/// as Go's message does.
pub fn parse_time(s: &str) -> Result<DateTime<Utc>, PlanReplayerError> {
    let err = || PlanReplayerError::ParseFileTime(s.to_owned());
    let start_idx = s.rfind('_').ok_or_else(err)?;
    let end_idx = s.rfind('.').ok_or_else(err)?;
    // Go: `endIdx == -1 || endIdx <= startIdx+1`.
    if end_idx <= start_idx + 1 {
        return Err(err());
    }
    // Go `strconv.ParseInt(s[startIdx+1:endIdx], 10, 64)`: base 10, 64 bits,
    // so an over-long digit run fails rather than wrapping.
    let digits = &s[start_idx + 1..end_idx];
    let nanos: i64 = digits.parse().map_err(|_| err())?;
    // Go `time.Unix(0, i)`.
    Ok(DateTime::from_timestamp_nanos(nanos))
}

/// Go `filepath.Base(fileName)` as this file uses it: the segment after the
/// last separator.
///
/// boundary: Go's `filepath.Base` also collapses trailing separators and maps
/// an empty path to `"."`. Storage walk results are never empty and never end
/// in a separator, so the simple form is what this call site needs; anything
/// else would be inventing behavior for inputs that do not occur.
fn base_name(file_name: &str) -> &str {
    match file_name.rfind('/') {
        Some(idx) => &file_name[idx + 1..],
        None => file_name,
    }
}

pub use tidb_go_net::join_host_port;

/// The session-bound half of [`DumpFileGcChecker`].
///
/// Go keeps `sctx` and `planReplayerTaskStatus` as two independent nil-able
/// fields and guards the block on the first alone; pairing them here makes
/// the "session but no status" state — a nil dereference in Go —
/// unrepresentable.
pub struct GcStatusHook<S> {
    /// Go `dumpFileGcChecker.sctx`.
    pub sctx: S,
    /// Go `dumpFileGcChecker.planReplayerTaskStatus`.
    pub task_status: std::sync::Arc<PlanReplayerDumpTaskStatus>,
}

/// Go `dumpFileGcChecker` (`plan_replayer.go:51`): "used to gc dump file in
/// circle. For now it is used by `plan replayer` and `trace plan` statement".
pub struct DumpFileGcChecker<S> {
    /// Go `dumpFileGcChecker.gcLease`. Set by `domain.go` and not read by
    /// this file; kept so the field does not silently disappear.
    pub gc_lease: chrono::Duration,
    /// Go `dumpFileGcChecker.paths`.
    pub paths: Vec<String>,
    /// Go's `sctx` + `planReplayerTaskStatus` pair; `None` is Go's nil
    /// `sctx`, the state upstream's own GC test uses.
    pub status_hook: Option<GcStatusHook<S>>,
    /// Go's embedded `sync.Mutex`: `GCDumpFiles` serializes whole rounds.
    lock: Mutex<()>,
}

impl<S: RestrictedSqlExecutor> DumpFileGcChecker<S> {
    /// A checker over the given paths, with no session attached — the shape
    /// upstream's `TestPlanReplayerDifferentGC` builds.
    #[must_use]
    pub fn new(gc_lease: chrono::Duration, paths: Vec<String>) -> Self {
        Self {
            gc_lease,
            paths,
            status_hook: None,
            lock: Mutex::new(()),
        }
    }

    /// Go `setupSctx` (`plan_replayer.go:84`), which also implies the status
    /// handle — see [`GcStatusHook`].
    pub fn setup_sctx(&mut self, hook: GcStatusHook<S>) {
        self.status_hook = Some(hook);
    }

    /// Go `GCDumpFiles` (`plan_replayer.go:76`): one GC round over every
    /// configured path, under the checker's own mutex.
    ///
    /// `now` stands for Go's two `time.Now()` calls inside
    /// `gcDumpFilesByPath`; taking one instant for the whole round means the
    /// two cutoffs are derived from the same clock reading rather than from
    /// two readings nanoseconds apart.
    ///
    /// A path whose walk fails is logged and skipped in Go; here the failure
    /// is returned per path in the result vector so nothing is silently lost,
    /// and the remaining paths are still processed.
    pub fn gc_dump_files<St: DumpFileStorage>(
        &self,
        storage: &St,
        now: DateTime<Utc>,
        gc_duration_default: chrono::Duration,
        gc_duration_for_capture: chrono::Duration,
    ) -> Vec<Result<(), PlanReplayerError>> {
        let _guard = self
            .lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.paths
            .iter()
            .map(|path| {
                self.gc_dump_files_by_path(
                    storage,
                    path,
                    now,
                    gc_duration_default,
                    gc_duration_for_capture,
                )
            })
            .collect()
    }

    /// Go `gcDumpFilesByPath` (`plan_replayer.go:88`).
    ///
    /// Per file: a name that will not parse is skipped; a
    /// file at or before its cutoff is deleted; a delete failure skips the
    /// status cleanup for that file; a deleted *replayer* file removes its
    /// status row and clears the whole finished-task set.
    ///
    /// # Errors
    /// Only a failed walk. Every per-file failure is non-fatal in Go and
    /// stays non-fatal here.
    pub fn gc_dump_files_by_path<St: DumpFileStorage>(
        &self,
        storage: &St,
        path: &str,
        now: DateTime<Utc>,
        gc_duration_default: chrono::Duration,
        gc_duration_for_capture: chrono::Duration,
    ) -> Result<(), PlanReplayerError> {
        let gc_target_time_default = now - gc_duration_default;
        let gc_target_time_for_capture = now - gc_duration_for_capture;

        let logger = tidb_logutil::with_category(&tidb_logutil::bg_logger(), "dumpFileGcChecker");
        let file_names = storage.walk_dir(path).inspect_err(|error| {
            logger.warn("walk dir failed", &[zap_error(error), Field::string("path", path)]);
        })?;
        for file_name in file_names {
            let base = base_name(&file_name);
            let create_time = match parse_time(base) {
                Ok(create_time) => create_time,
                Err(error) => {
                    logger.warn("parseTime failed", &[zap_error(error), Field::string("filename", file_name)]);
                    continue;
                }
            };
            let is_plan_replayer = base.contains(REPLAYER_MARKER);
            let is_plan_replayer_capture = base.contains(CAPTURE_MARKER);
            let can_gc = if is_plan_replayer && is_plan_replayer_capture {
                // Go `!createTime.After(target)`: at-or-before, inclusive.
                create_time <= gc_target_time_for_capture
            } else {
                create_time <= gc_target_time_default
            };
            if !can_gc {
                continue;
            }
            if let Err(error) = storage.delete_file(&file_name) {
                logger.warn("remove file failed", &[zap_error(error), Field::string("filename", file_name)]);
                continue;
            }
            tidb_logutil::bg_logger()
                .info("dumpFileGcChecker successful", &[Field::string("filename", file_name.as_str())]);
            if is_plan_replayer {
                if let Some(hook) = self.status_hook.as_ref() {
                    // The token is the base name, not the full path.
                    delete_plan_replayer_status(&hook.sctx, base);
                    hook.task_status.clear_finished_task();
                }
            }
        }
        Ok(())
    }
}

/// Go `deletePlanReplayerStatus` (`plan_replayer.go:134`).
///
/// A failure is only logged; the row survives and will be retried on no
/// schedule at all.
pub fn delete_plan_replayer_status<E: RestrictedSqlExecutor + ?Sized>(exec: &E, token: &str) {
    if let Err(error) = exec_restricted_sql(exec, DELETE_STATUS_BY_TOKEN_SQL, &[token]) {
        tidb_logutil::bg_logger().warn(
            "delete mysql.plan_replayer_status record failed",
            &[Field::string("token", token), zap_error(error)],
        );
    }
}

/// Go `insertPlanReplayerStatus` (`plan_replayer.go:144`): route each record
/// to the error or the success insert, under one shared `instance` value.
///
/// The `instance` is resolved once for the whole batch, and a failure to
/// resolve it is not fatal — every row is written with [`UNKNOWN_INSTANCE`].
pub fn insert_plan_replayer_status<E, I>(exec: &E, info: &I, records: &[PlanReplayerStatusRecord])
where
    E: RestrictedSqlExecutor + ?Sized,
    I: ServerInfoSource + ?Sized,
{
    let instance = match info.get_server_info() {
        Ok(server_info) => tidb_go_net::join_host_port_number(&server_info.ip, server_info.port),
        Err(error) => {
            tidb_logutil::bg_logger().warn("failed to get server info", &[zap_error(error)]);
            UNKNOWN_INSTANCE.to_owned()
        }
    };
    for record in records {
        if record.failed_reason.is_empty() {
            insert_plan_replayer_success_status_record(exec, &instance, record);
        } else {
            insert_plan_replayer_error_status_record(exec, &instance, record);
        }
    }
}

/// The line of a status record that was not written; `text` is its fields
/// between the digests and the instance.
fn log_insert_failed(record: &PlanReplayerStatusRecord, text: &[Field], instance: &str, error: &PlanReplayerError) {
    let mut fields = vec![
        Field::string("sqlDigest", record.sql_digest.as_str()),
        Field::string("planDigest", record.plan_digest.as_str()),
    ];
    fields.extend_from_slice(text);
    fields.extend([Field::string("instance", instance), zap_error(error)]);
    tidb_logutil::bg_logger().warn("insert mysql.plan_replayer_status record failed", &fields);
}

/// Go `insertPlanReplayerErrorStatusRecord` (`plan_replayer.go:163`).
///
/// There is no retry here — unlike the success path, a failed error-record
/// insert is logged and dropped.
pub fn insert_plan_replayer_error_status_record<E: RestrictedSqlExecutor + ?Sized>(
    exec: &E,
    instance: &str,
    record: &PlanReplayerStatusRecord,
) {
    let inserted = exec_restricted_sql(
        exec,
        INSERT_ERROR_STATUS_SQL,
        &[
            &record.sql_digest,
            &record.plan_digest,
            &record.origin_sql,
            &record.failed_reason,
            instance,
        ],
    );
    if let Err(error) = inserted {
        let text = [
            Field::string("sql", record.origin_sql.as_str()),
            Field::string("failReason", record.failed_reason.as_str()),
        ];
        log_insert_failed(record, &text, instance, &error);
    }
}

/// Go `insertPlanReplayerSuccessStatusRecord` (`plan_replayer.go:181`).
///
/// The retry is the point: when the full insert fails — in practice because
/// `origin_sql` is too large for the column — Go retries the same record
/// without that column, and drops the record if that fails too. Reproduced,
/// including the "second failure is only logged" part.
pub fn insert_plan_replayer_success_status_record<E: RestrictedSqlExecutor + ?Sized>(
    exec: &E,
    instance: &str,
    record: &PlanReplayerStatusRecord,
) {
    let first = exec_restricted_sql(
        exec,
        INSERT_SUCCESS_STATUS_SQL,
        &[
            &record.sql_digest,
            &record.plan_digest,
            &record.origin_sql,
            &record.token,
            instance,
        ],
    );
    if let Err(error) = first {
        let token = Field::string("token", record.token.as_str());
        let text = [Field::string("sql", record.origin_sql.as_str()), token.clone()];
        log_insert_failed(record, &text, instance, &error);
        // try insert record without original sql
        let second = exec_restricted_sql(
            exec,
            INSERT_SUCCESS_STATUS_NO_SQL,
            &[
                &record.sql_digest,
                &record.plan_digest,
                &record.token,
                instance,
            ],
        );
        if let Err(error) = second {
            log_insert_failed(record, &[token], instance, &error);
        }
    }
}

/// Go `checkUnHandledReplayerTask`'s statement, its digests bound as `%?`.
#[must_use]
pub fn check_unhandled_replayer_task_sql(task: &PlanReplayerTaskKey) -> String {
    tidb_sqlescape::must_escape_sql_text(
        "select * from mysql.plan_replayer_status where sql_digest = %? and plan_digest = %? and fail_reason is null",
        &[
            tidb_sqlescape::SqlArg::String(task.sql_digest.as_bytes()),
            tidb_sqlescape::SqlArg::String(task.plan_digest.as_bytes()),
        ],
    )
}

/// Go `CheckPlanReplayerTaskExists`'s statement, its digests bound as `%?`.
#[must_use]
pub fn check_plan_replayer_task_exists_sql(sql_digest: &str, plan_digest: &str) -> String {
    tidb_sqlescape::must_escape_sql_text(
        "select * from mysql.plan_replayer_task where sql_digest = %? and plan_digest = %?",
        &[
            tidb_sqlescape::SqlArg::String(sql_digest.as_bytes()),
            tidb_sqlescape::SqlArg::String(plan_digest.as_bytes()),
        ],
    )
}

/// Go `checkUnHandledReplayerTask` (`plan_replayer.go:520`): has this task
/// *not* been dumped successfully yet?
///
/// A nil record set counts as unhandled — Go returns `true, nil` — so a
/// statement that produced nothing at all makes the task eligible for
/// another dump rather than silently dropping it.
///
/// # Errors
/// Whatever the executor reports.
pub fn check_un_handled_replayer_task<E: SqlExecutor + ?Sized>(
    exec: &E,
    task: &PlanReplayerTaskKey,
) -> Result<bool, PlanReplayerError> {
    match execute_internal_rows(exec, &check_unhandled_replayer_task_sql(task))? {
        None => Ok(true),
        Some(rows) => Ok(rows.is_empty()),
    }
}

/// Go `CheckPlanReplayerTaskExists` (`plan_replayer.go:541`): is there
/// already a capture task for this pair of digests?
///
/// Here a nil record set means "no" — the opposite reading of the same
/// condition, and the reason [`execute_internal_rows`] keeps the two cases
/// apart.
///
/// # Errors
/// Whatever the executor reports.
pub fn check_plan_replayer_task_exists<E: SqlExecutor + ?Sized>(
    exec: &E,
    sql_digest: &str,
    plan_digest: &str,
) -> Result<bool, PlanReplayerError> {
    match execute_internal_rows(exec, &check_plan_replayer_task_exists_sql(sql_digest, plan_digest))? {
        None => Ok(false),
        Some(rows) => Ok(!rows.is_empty()),
    }
}

/// Go `planReplayerDumpTaskStatus` (`plan_replayer.go:328`): the running and
/// finished task-key sets, each behind its own lock.
#[derive(Debug, Default)]
pub struct PlanReplayerDumpTaskStatus {
    /// Go `runningTaskMu.runningTasks`: "records the task running by all
    /// workers in order to avoid multi workers running the same task key".
    running_tasks: RwLock<HashSet<PlanReplayerTaskKey>>,
    /// Go `finishedTaskMu.finishedTask`: "records the finished task in order
    /// to avoid running finished task key".
    finished_task: RwLock<HashSet<PlanReplayerTaskKey>>,
}

impl PlanReplayerDumpTaskStatus {
    /// An empty status, as Go's zero value once its maps are made.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Go `GetRunningTaskStatusLen` — "used for unit test".
    #[must_use]
    pub fn get_running_task_status_len(&self) -> usize {
        self.read(&self.running_tasks).len()
    }

    /// Go `CleanFinishedTaskStatus` — "only used for unit test". Identical in
    /// effect to [`Self::clear_finished_task`]; both exist in Go and both are
    /// kept, because the two names are reached from different places.
    pub fn clean_finished_task_status(&self) {
        self.write(&self.finished_task).clear();
    }

    /// Go `GetFinishedTaskStatusLen` — "used for unit test".
    #[must_use]
    pub fn get_finished_task_status_len(&self) -> usize {
        self.read(&self.finished_task).len()
    }

    /// Go `occupyRunningTaskKey`: claim the key, or report that someone else
    /// holds it. The check and the insert are one critical section.
    pub fn occupy_running_task_key(&self, task: &PlanReplayerDumpTask) -> bool {
        self.write(&self.running_tasks).insert(task.key.clone())
    }

    /// Go `releaseRunningTaskKey`.
    pub fn release_running_task_key(&self, task: &PlanReplayerDumpTask) {
        self.write(&self.running_tasks).remove(&task.key);
    }

    /// Go `checkTaskKeyFinishedBefore`.
    #[must_use]
    pub fn check_task_key_finished_before(&self, task: &PlanReplayerDumpTask) -> bool {
        self.read(&self.finished_task).contains(&task.key)
    }

    /// Go `setTaskFinished`.
    pub fn set_task_finished(&self, task: &PlanReplayerDumpTask) {
        self.write(&self.finished_task).insert(task.key.clone());
    }

    /// Go `clearFinishedTask`: drop the whole set, which the GC does once per
    /// deleted replayer file.
    pub fn clear_finished_task(&self) {
        self.write(&self.finished_task).clear();
    }

    fn read<'a>(
        &self,
        lock: &'a RwLock<HashSet<PlanReplayerTaskKey>>,
    ) -> tidb_goruntime::sync::RwLockReadGuard<'a, HashSet<PlanReplayerTaskKey>> {
        lock.read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn write<'a>(
        &self,
        lock: &'a RwLock<HashSet<PlanReplayerTaskKey>>,
    ) -> tidb_goruntime::sync::RwLockWriteGuard<'a, HashSet<PlanReplayerTaskKey>> {
        lock.write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// How many collectors hold capture tasks: every user statement asks
/// whether there are any (Go `checkPlanReplayerCaptureTask`), and with none
/// it answers here instead of reaching its domain's collector.
static COLLECTORS_WITH_TASKS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Whether any collector holds a plan replayer capture task.
#[must_use]
pub fn any_capture_tasks() -> bool {
    COLLECTORS_WITH_TASKS.load(std::sync::atomic::Ordering::Acquire) != 0
}

/// Go `planReplayerTaskCollectorHandle` (`plan_replayer.go:242`): the set of
/// capture tasks that still need dumping.
pub struct PlanReplayerTaskCollectorHandle<E> {
    /// Go `taskMu.tasks`.
    tasks: RwLock<HashSet<PlanReplayerTaskKey>>,
    has_tasks: std::sync::atomic::AtomicBool,
    /// Go's `sctx`, used only for the two queries. Go also carries a `ctx`,
    /// which is the request context and has no Rust counterpart here.
    pub sctx: E,
}

impl<E> Drop for PlanReplayerTaskCollectorHandle<E> {
    fn drop(&mut self) {
        if *self.has_tasks.get_mut() {
            COLLECTORS_WITH_TASKS.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        }
    }
}

impl<E: SqlExecutor> PlanReplayerTaskCollectorHandle<E> {
    /// A collector with an empty task set.
    pub fn new(sctx: E) -> Self {
        Self {
            tasks: RwLock::new(HashSet::new()),
            has_tasks: std::sync::atomic::AtomicBool::new(false),
            sctx,
        }
    }

    /// Go `CollectPlanReplayerTask` (`plan_replayer.go:252`): read every row
    /// of `mysql.plan_replayer_task`, keep the ones with no successful status
    /// row, and *replace* the task set with them.
    ///
    /// The replacement is wholesale, so a task that disappeared from the
    /// table also disappears from the set. A per-key check failure aborts the
    /// whole collection and leaves the previous set untouched, as in Go.
    ///
    /// # Errors
    /// Whatever the executor reports, from either query.
    pub fn collect_plan_replayer_task(&self) -> Result<(), PlanReplayerError> {
        let all_keys = self.collect_all_plan_replayer_task()?;
        let mut tasks = Vec::new();
        let logger = tidb_logutil::with_category(&tidb_logutil::bg_logger(), "plan-replayer-task");
        for key in all_keys {
            let unhandled = check_un_handled_replayer_task(&self.sctx, &key)
                .inspect_err(|error| logger.warn("collect plan replayer task failed", &[zap_error(error)]))?;
            if unhandled {
                logger.debug(
                    "collect plan replayer task success",
                    &[
                        Field::string("sql-digest", key.sql_digest.as_str()),
                        Field::string("plan-digest", key.plan_digest.as_str()),
                    ],
                );
                tasks.push(key);
            }
        }
        let task_count = tasks.len();
        self.setup_tasks(tasks);
        domain_metrics::plan_replayer_register_task_gauge().set(task_count as f64);
        Ok(())
    }

    /// Fast atomic check whether any capture task is currently registered.
    #[must_use]
    pub fn has_tasks(&self) -> bool {
        self.has_tasks.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Go `GetTasks` (`plan_replayer.go:277`). Go iterates a map, so the
    /// order is unspecified there; callers only ever count or scan.
    #[must_use]
    pub fn get_tasks(&self) -> Vec<PlanReplayerTaskKey> {
        self.tasks
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .cloned()
            .collect()
    }

    /// Go `setupTasks` (`plan_replayer.go:287`): build the new set outside
    /// the lock, then swap it in.
    pub fn setup_tasks(&self, tasks: Vec<PlanReplayerTaskKey>) {
        let new_set: HashSet<PlanReplayerTaskKey> = tasks.into_iter().collect();
        let non_empty = !new_set.is_empty();
        *self
            .tasks
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = new_set;
        self.set_has_tasks(non_empty);
    }

    /// Records whether this collector holds tasks, and counts the change in
    /// [`COLLECTORS_WITH_TASKS`]. Two racing updates can leave the flag
    /// behind the set (as Go's own check races the update); the count always
    /// matches the flags, and a caller that sees tasks reads the set.
    fn set_has_tasks(&self, has_tasks: bool) {
        use std::sync::atomic::Ordering;
        if self.has_tasks.swap(has_tasks, Ordering::AcqRel) != has_tasks {
            if has_tasks {
                COLLECTORS_WITH_TASKS.fetch_add(1, Ordering::AcqRel);
            } else {
                COLLECTORS_WITH_TASKS.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }

    /// Go `removeTask` (`plan_replayer.go:297`).
    pub fn remove_task(&self, task_key: &PlanReplayerTaskKey) {
        let mut guard = self
            .tasks
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.remove(task_key);
        self.set_has_tasks(!guard.is_empty());
    }

    /// Go `collectAllPlanReplayerTask` (`plan_replayer.go:303`).
    ///
    /// Go returns `nil, nil` for a nil record set, and the caller then ranges
    /// over nil — zero keys. Modelled as an empty vector *at this boundary
    /// only*, because the caller cannot distinguish the two: the very next
    /// statement is a `for` over the slice.
    ///
    /// # Errors
    /// Whatever the executor reports.
    pub fn collect_all_plan_replayer_task(
        &self,
    ) -> Result<Vec<PlanReplayerTaskKey>, PlanReplayerError> {
        let Some(rows) = execute_internal_rows(&self.sctx, COLLECT_ALL_TASKS_SQL)? else {
            return Ok(Vec::new());
        };
        // Go `row.GetString(0)`, `row.GetString(1)`.
        let text = |datum: Option<&Datum>| datum.and_then(|datum| datum.sql_string().ok()).unwrap_or_default();
        Ok(rows
            .iter()
            .map(|row| PlanReplayerTaskKey {
                sql_digest: text(row.first()),
                plan_digest: text(row.get(1)),
            })
            .collect())
    }
}

/// Go `planReplayerTaskDumpWorker` (`plan_replayer.go:399`).
pub struct PlanReplayerTaskDumpWorker<E, D> {
    /// Go's `sctx`, used for the unhandled check and handed to the dumper.
    pub sctx: E,
    /// Go's `DumpPlanReplayerInfo` / file generation.
    pub dumper: D,
    /// Go's `status`.
    pub status: std::sync::Arc<PlanReplayerDumpTaskStatus>,
}

impl<E: SqlExecutor, D: PlanReplayerDumper> PlanReplayerTaskDumpWorker<E, D> {
    /// A worker over a shared status.
    pub fn new(sctx: E, dumper: D, status: std::sync::Arc<PlanReplayerDumpTaskStatus>) -> Self {
        Self { sctx, dumper, status }
    }

    /// Go `(*planReplayerTaskDumpWorker).run` (`plan_replayer.go:406`): drain
    /// the channel until it is closed, handling one task at a time.
    ///
    /// boundary: Go logs "planReplayerTaskDumpWorker started./exited.".
    pub fn run(&self, task_ch: &Receiver<PlanReplayerDumpTask>) {
        while let Ok(task) = task_ch.recv() {
            // Go defers `util.Recover(metrics.LabelDomain,
            // "PlanReplayerTaskDumpWorker", ...)` inside handleTask: a
            // panicking dump is swallowed and the worker loop survives.
            tidb_util::misc::with_recover("domain", "PlanReplayerTaskDumpWorker", || {
                self.handle_task(&task);
            });
        }
    }

    /// Go `(*planReplayerTaskDumpWorker).handleTask` (`plan_replayer.go:414`):
    /// the three-gate choreography around a dump.
    ///
    /// Returns the `(check, occupy, handle)` triple that Go logs, because
    /// those three booleans are the whole observable outcome of this method
    /// and Go's own debug line is the only place they surface.
    pub fn handle_task(&self, task: &PlanReplayerDumpTask) -> (bool, bool, bool) {
        let mut check = true;
        let mut occupy = true;
        let mut handle_task = true;

        tidb_util::misc::with_recover("domain", "PlanReplayerTaskDumpWorker", || {
            if task.is_continues_capture && self.status.check_task_key_finished_before(task) {
                check = false;
                return;
            }
            occupy = self.status.occupy_running_task_key(task);
            if !occupy {
                return;
            }
            handle_task = self.handle_task_inner(task);
            self.status.release_running_task_key(task);
        });
        capture_logger().debug(
            "handle task",
            &[
                Field::string("sql-digest", task.key.sql_digest.as_str()),
                Field::string("plan-digest", task.key.plan_digest.as_str()),
                Field::new("check", Value::Bool(check)),
                Field::new("occupy", Value::Bool(occupy)),
                Field::new("handle", Value::Bool(handle_task)),
            ],
        );
        (check, occupy, handle_task)
    }

    /// Go `(*planReplayerTaskDumpWorker).HandleTask` (`plan_replayer.go:445`):
    /// dump one task, reporting success.
    ///
    /// Every failure path answers `false` after logging — the task is neither
    /// marked finished nor retried here. An *already handled* task answers
    /// `true` without dumping, which for a continuous capture is what marks
    /// it finished.
    pub fn handle_task_inner(&self, task: &PlanReplayerDumpTask) -> bool {
        let success = self.dump(task);
        if success && task.is_continues_capture {
            self.status.set_task_finished(task);
        }
        success
    }

    fn dump(&self, task: &PlanReplayerDumpTask) -> bool {
        let warn = |message: &str, error: PlanReplayerError| {
            capture_logger().warn(
                message,
                &[
                    Field::string("sqlDigest", task.key.sql_digest.as_str()),
                    Field::string("planDigest", task.key.plan_digest.as_str()),
                    zap_error(error),
                ],
            );
        };
        let unhandled = match check_un_handled_replayer_task(&self.sctx, &task.key) {
            Ok(unhandled) => unhandled,
            Err(error) => {
                warn("check task failed", error);
                return false;
            }
        };
        // the task is processed, thus we directly skip it.
        if !unhandled {
            return true;
        }
        // boundary: Go also fetches the global external storage here and
        // fails the task when that fails; the storage is the dumper's here.
        let file_name = match self.dumper.generate_plan_replayer_file(task.is_capture, task.is_continues_capture) {
            Ok(name) => name,
            Err(error) => {
                warn("generate task file failed", error);
                return false;
            }
        };
        // Go assigns `task.Zf` and `task.FileName` before dumping.
        let mut dumped = task.clone();
        dumped.file_name = Some(file_name);
        self.dumper
            .dump_plan_replayer_info(&dumped)
            .map_err(|error| warn("dump task result failed", error))
            .is_ok()
    }
}

fn capture_logger() -> tidb_log::Logger {
    tidb_logutil::with_category(&tidb_logutil::bg_logger(), "plan-replayer-capture")
}

/// Go `planReplayerTaskDumpHandle` (`plan_replayer.go:494`): the task channel
/// plus the shared status.
///
/// Go also holds `workers []*planReplayerTaskDumpWorker` so that `GetWorker`
/// can hand back `workers[0]` for tests; the workers own the receiving end of
/// the channel here instead, which is how a Rust `mpsc` fan-out is spelled.
pub struct PlanReplayerTaskDumpHandle {
    /// Go `taskCH` (sending end).
    task_ch: Option<Sender<PlanReplayerDumpTask>>,
    /// Go `status`.
    pub status: std::sync::Arc<PlanReplayerDumpTaskStatus>,
    /// The receiving end, until a worker takes it.
    receiver: Mutex<Option<Receiver<PlanReplayerDumpTask>>>,
}

impl PlanReplayerTaskDumpHandle {
    /// Go `make(chan *PlanReplayerDumpTask, capacity)` plus a fresh status.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        let (tx, rx) = tidb_goruntime::chan::bounded(capacity);
        Self {
            task_ch: Some(tx),
            status: std::sync::Arc::new(PlanReplayerDumpTaskStatus::new()),
            receiver: Mutex::new(Some(rx)),
        }
    }

    /// Go `GetTaskStatus` — "used for test", and by the GC checker.
    #[must_use]
    pub fn get_task_status(&self) -> std::sync::Arc<PlanReplayerDumpTaskStatus> {
        std::sync::Arc::clone(&self.status)
    }

    /// The receiving end of the channel, for the worker loop. Go's workers
    /// each hold `taskCH` directly; here it is taken once.
    pub fn take_receiver(&self) -> Option<Receiver<PlanReplayerDumpTask>> {
        self.receiver
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    /// Go `Close`: `close(h.taskCH)`, which ends every worker's `range`.
    pub fn close(&mut self) {
        self.task_ch = None;
    }

    /// Go `DrainTask` — "drain a task for unit test". Blocks, as Go's `<-`
    /// does; `None` when the channel is closed and empty.
    #[must_use]
    pub fn drain_task(&self) -> Option<PlanReplayerDumpTask> {
        let guard = self
            .receiver
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.as_ref().and_then(|rx| rx.recv().ok())
    }
}

/// Go `planReplayerHandle` (`plan_replayer.go:217`): the collector and the
/// dump handle, embedded together so `SendTask` can reach both.
pub struct PlanReplayerHandle<E> {
    /// Go's embedded `*planReplayerTaskCollectorHandle`.
    pub collector: PlanReplayerTaskCollectorHandle<E>,
    /// Go's embedded `*planReplayerTaskDumpHandle`.
    pub dump_handle: PlanReplayerTaskDumpHandle,
}

impl<E: SqlExecutor> PlanReplayerHandle<E> {
    /// Both halves of the handle.
    pub fn new(collector: PlanReplayerTaskCollectorHandle<E>, capacity: usize) -> Self {
        Self {
            collector,
            dump_handle: PlanReplayerTaskDumpHandle::new(capacity),
        }
    }

    /// Go `SendTask` (`plan_replayer.go:223`): offer the task to the dump
    /// channel without ever blocking.
    ///
    /// On success a *non-continuous* task is removed from the collector
    /// immediately — Go's comment: "if the task was failed to dump, the task
    /// handle will re-add the task in next loop". On a full channel the task
    /// is discarded so the query that produced it is never blocked.
    ///
    /// # Panics
    /// When the channel has been closed, mirroring Go's panic on "send on
    /// closed channel". A discarded task and a closed pipeline are different
    /// failures and are not collapsed into the same `false`.
    pub fn send_task(&self, task: PlanReplayerDumpTask) -> bool {
        let Some(tx) = self.dump_handle.task_ch.as_ref() else {
            panic!("plan replayer: send on closed task channel");
        };
        match tx.try_send(task.clone()) {
            Ok(()) => {
                if !task.is_continues_capture {
                    self.collector.remove_task(&task.key);
                }
                domain_metrics::plan_replayer_capture_task_send_counter().inc();
                true
            }
            Err(TrySendError::Full(_)) => {
                domain_metrics::plan_replayer_capture_task_discard_counter().inc();
                // directly discard the task if the task channel is full in order not to block the query process
                tidb_logutil::bg_logger().warn(
                    "discard one plan replayer dump task",
                    &[
                        Field::string("sql-digest", task.key.sql_digest.as_str()),
                        Field::string("plan-digest", task.key.plan_digest.as_str()),
                    ],
                );
                false
            }
            Err(TrySendError::Disconnected(_)) => {
                panic!("plan replayer: send on closed task channel")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::sync::Arc;

    use super::*;
    use tidb_replayer::generate_plan_replayer_file_name;

    /// Upstream `plan_replayer_test.go` is reachable in part:
    /// `TestDumpGCFileParseTime` and `TestPlanReplayerDifferentGC` are
    /// transcreated below against a scripted [`DumpFileStorage`], and
    /// `TestSendTask` against the real channel. `plan_replayer_handle_test.go`
    /// is testkit-bound end to end (`testkit.CreateMockStoreAndDomain`,
    /// `dom.GetPlanReplayerHandle()`, real `mysql.plan_replayer_task` rows);
    /// its *assertions* about task counting are transcreated against the
    /// scripted executor instead.
    #[derive(Default)]
    struct MockExec {
        /// Rows the `plan_replayer_task` select returns; `None` is a nil
        /// record set.
        task_rows: Option<Vec<(String, String)>>,
        /// Status rows per `sql_digest`; absent means zero rows.
        status_rows: std::collections::HashMap<String, usize>,
        /// A nil record set for the status probe.
        status_nil: bool,
        fail_query: bool,
        statements: Mutex<Vec<(String, Vec<String>)>>,
        fail_first_insert: bool,
    }

    impl MockExec {
        /// Go's record set of `rows` one-column rows.
        fn record_set(rows: Vec<Vec<Datum>>) -> Box<dyn tidb_sqlexec::RecordSet> {
            let fields = vec![tidb_model::GoShared::new(tidb_resolve::ResultField {
                column: Some(tidb_model::GoShared::new(tidb_model::ColumnInfo {
                    field_type: tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::VarString),
                    ..tidb_model::ColumnInfo::default()
                })),
                ..tidb_resolve::ResultField::default()
            })];
            let width = rows.first().map_or(1, Vec::len);
            Box::new(tidb_sqlexec::SimpleRecordSet::new(
                fields.into_iter().cycle().take(width).collect(),
                rows,
                8,
            ))
        }
    }

    impl SqlExecutor for MockExec {
        fn execute(
            &self,
            _context: &dyn tidb_sqlexec::ExecutionContext,
            _sql: &str,
        ) -> tidb_sqlexec::Result<Vec<Box<dyn tidb_sqlexec::RecordSet>>> {
            unreachable!("plan replayer runs ExecuteInternal")
        }

        fn execute_internal(
            &self,
            _context: &dyn tidb_sqlexec::ExecutionContext,
            sql: &str,
            _arguments: &[SqlArg<'_>],
        ) -> tidb_sqlexec::Result<Option<Box<dyn tidb_sqlexec::RecordSet>>> {
            if self.fail_query {
                return Err("boom".into());
            }
            if sql == COLLECT_ALL_TASKS_SQL {
                return Ok(self.task_rows.clone().map(|rows| {
                    Self::record_set(
                        rows.into_iter()
                            .map(|(sql_digest, plan_digest)| {
                                vec![
                                    Datum::new_string_datum(sql_digest),
                                    Datum::new_string_datum(plan_digest),
                                ]
                            })
                            .collect(),
                    )
                }));
            }
            self.statements
                .lock()
                .unwrap()
                .push((sql.to_owned(), Vec::new()));
            if self.status_nil {
                return Ok(None);
            }
            let digest = sql
                .split("sql_digest = '")
                .nth(1)
                .and_then(|rest| rest.split('\'').next())
                .unwrap_or_default()
                .to_owned();
            let count = self.status_rows.get(&digest).copied().unwrap_or(0);
            Ok(Some(Self::record_set(vec![vec![Datum::new_string_datum(digest)]; count])))
        }

        fn execute_stmt(
            &self,
            _context: &dyn tidb_sqlexec::ExecutionContext,
            _statement: &Stmt,
        ) -> tidb_sqlexec::Result<Option<Box<dyn tidb_sqlexec::RecordSet>>> {
            unreachable!("plan replayer runs ExecuteInternal")
        }
    }

    impl RestrictedSqlExecutor for MockExec {
        fn parse_with_params(
            &self,
            _context: &dyn tidb_sqlexec::ExecutionContext,
            _sql: &str,
            _arguments: &[SqlArg<'_>],
        ) -> tidb_sqlexec::Result<Stmt> {
            unreachable!("plan replayer runs ExecRestrictedSQL")
        }

        fn exec_restricted_stmt(
            &self,
            _context: &dyn tidb_sqlexec::ExecutionContext,
            _statement: &Stmt,
            _options: &[tidb_sqlexec::OptionFuncAlias],
        ) -> tidb_sqlexec::Result<(Vec<Vec<Datum>>, Vec<tidb_resolve::ResultFieldRef>)> {
            unreachable!("plan replayer runs ExecRestrictedSQL")
        }

        fn exec_restricted_sql(
            &self,
            _context: &dyn tidb_sqlexec::ExecutionContext,
            _options: &[tidb_sqlexec::OptionFuncAlias],
            sql: &str,
            arguments: &[SqlArg<'_>],
        ) -> tidb_sqlexec::Result<(Vec<Vec<Datum>>, Vec<tidb_resolve::ResultFieldRef>)> {
            self.statements.lock().unwrap().push((
                sql.to_owned(),
                arguments
                    .iter()
                    .map(|argument| match argument {
                        SqlArg::String(text) => String::from_utf8_lossy(text).into_owned(),
                        other => panic!("plan replayer binds strings, not {other:?}"),
                    })
                    .collect(),
            ));
            if self.fail_first_insert && sql == INSERT_SUCCESS_STATUS_SQL {
                return Err("too long".into());
            }
            Ok((Vec::new(), Vec::new()))
        }
    }

    struct MockInfo(Option<ServerInfo>);

    impl ServerInfoSource for MockInfo {
        fn get_server_info(&self) -> Result<ServerInfo, PlanReplayerError> {
            self.0
                .clone()
                .ok_or_else(|| PlanReplayerError::Other("no info".to_owned()))
        }
    }

    #[derive(Default)]
    struct MockStorage {
        files: RefCell<Vec<String>>,
        walk_err: bool,
        undeletable: Vec<String>,
    }

    impl DumpFileStorage for MockStorage {
        fn walk_dir(&self, sub_dir: &str) -> Result<Vec<String>, PlanReplayerError> {
            if self.walk_err {
                return Err(PlanReplayerError::Other("walk failed".to_owned()));
            }
            Ok(self
                .files
                .borrow()
                .iter()
                .filter(|f| f.starts_with(sub_dir))
                .cloned()
                .collect())
        }

        fn delete_file(&self, file_name: &str) -> Result<(), PlanReplayerError> {
            if self.undeletable.iter().any(|f| f == file_name) {
                return Err(PlanReplayerError::Other("locked".to_owned()));
            }
            self.files.borrow_mut().retain(|f| f != file_name);
            Ok(())
        }
    }

    fn nanos(t: DateTime<Utc>) -> i64 {
        t.timestamp_nanos_opt().unwrap()
    }

    fn task_key(sql_digest: &str, plan_digest: &str) -> PlanReplayerTaskKey {
        PlanReplayerTaskKey {
            sql_digest: sql_digest.to_owned(),
            plan_digest: plan_digest.to_owned(),
        }
    }

    /// TRANSCREATED from `TestDumpGCFileParseTime`
    /// (`plan_replayer_test.go:98`), including all eight generator calls.
    #[test]
    fn dump_gc_file_parse_time() {
        let now = Utc::now();
        let name1 = format!("replayer_single_xxxxxx_{}.zip", nanos(now));
        assert_eq!(parse_time(&name1).unwrap(), now);

        // One extra digit: 20 digits no longer fit in an i64.
        let name2 = format!("replayer_single_xxxxxx_{}1.zip", nanos(now));
        assert!(parse_time(&name2).is_err());

        // The last '_' now sits *after* the last '.'.
        let name3 = format!("replayer_single_xxxxxx_{}._zip", nanos(now));
        assert!(parse_time(&name3).is_err());

        let name4 = "extract_-brq6zKMarD9ayaifkHc4A==_1678168728477502000.zip";
        assert!(parse_time(name4).is_ok());

        for is_capture in [false, true] {
            for is_continues_capture in [false, true] {
                let name = generate_plan_replayer_file_name(is_capture, is_continues_capture).unwrap();
                assert!(parse_time(&name).is_ok(), "{name}");
            }
        }
    }

    /// WRITTEN. The three rejections, one at a time.
    #[test]
    fn parse_time_rejects_names_without_a_number_between_underscore_and_dot() {
        assert_eq!(
            parse_time("nounderscore.zip"),
            Err(PlanReplayerError::ParseFileTime(
                "nounderscore.zip".to_owned()
            ))
        );
        assert!(parse_time("replayer_123").is_err());
        // endIdx == startIdx + 1: an empty number.
        assert!(parse_time("replayer_.zip").is_err());
        assert!(parse_time("replayer_abc.zip").is_err());
        // Negative values parse, as Go's ParseInt accepts them.
        assert!(parse_time("replayer_-1000.zip").is_ok());
    }

    fn file_named(prefix: &str, t: DateTime<Utc>) -> String {
        format!("replayer/{prefix}_key_{}.zip", nanos(t))
    }

    /// TRANSCREATED from `TestPlanReplayerDifferentGC`
    /// (`plan_replayer_test.go:30`): four files at the upstream ages, the
    /// same `(1h, 7*24h)` cutoffs, the same four expectations, and the same
    /// follow-up `(0, 0)` round that must remove everything.
    #[test]
    fn plan_replayer_different_gc() {
        let now = Utc::now();
        let hour = chrono::Duration::hours(1);
        // isCapture=true -> "capture_normal_replayer".
        let f1 = file_named("capture_normal_replayer", now - hour * 7 * 25);
        let f2 = file_named("capture_normal_replayer", now - hour * 7 * 23);
        let f3 = file_named("replayer", now - hour * 2);
        let f4 = file_named("replayer", now);
        let storage = MockStorage {
            files: RefCell::new(vec![f1.clone(), f2.clone(), f3.clone(), f4.clone()]),
            ..MockStorage::default()
        };
        let checker: DumpFileGcChecker<MockExec> =
            DumpFileGcChecker::new(chrono::Duration::zero(), vec!["replayer".to_owned()]);

        for res in checker.gc_dump_files(&storage, now, hour, hour * 24 * 7) {
            res.unwrap();
        }
        let left = storage.files.borrow().clone();
        assert!(!left.contains(&f1), "capture file past its cutoff survives");
        assert!(left.contains(&f2), "capture file inside its cutoff removed");
        assert!(!left.contains(&f3), "plain file past its cutoff survives");
        assert!(left.contains(&f4));

        // Zero durations: the cutoff is `now`, and the comparison is
        // inclusive, so everything goes.
        for res in checker.gc_dump_files(
            &storage,
            now,
            chrono::Duration::zero(),
            chrono::Duration::zero(),
        ) {
            res.unwrap();
        }
        assert!(storage.files.borrow().is_empty());
    }

    /// WRITTEN. Module doc behavior 1: a file created exactly at the cutoff
    /// is deleted, one nanosecond later is not.
    #[test]
    fn the_gc_cutoff_is_inclusive_to_the_nanosecond() {
        let now = Utc::now();
        let cutoff = now - chrono::Duration::hours(1);
        let exact = file_named("replayer", cutoff);
        let after = file_named("replayer", cutoff + chrono::Duration::nanoseconds(1));
        let storage = MockStorage {
            files: RefCell::new(vec![exact.clone(), after.clone()]),
            ..MockStorage::default()
        };
        let checker: DumpFileGcChecker<MockExec> =
            DumpFileGcChecker::new(chrono::Duration::zero(), vec!["replayer".to_owned()]);
        checker
            .gc_dump_files_by_path(
                &storage,
                "replayer",
                now,
                chrono::Duration::hours(1),
                chrono::Duration::hours(1),
            )
            .unwrap();
        assert_eq!(storage.files.borrow().clone(), vec![after]);
    }

    /// WRITTEN. Module doc behaviors 3 and 4: deleting a replayer file
    /// deletes its status row (keyed by the *base* name) and clears the whole
    /// finished set; deleting a non-replayer file does neither.
    #[test]
    fn deleting_a_replayer_file_clears_its_status_and_the_finished_set() {
        let now = Utc::now();
        let old = now - chrono::Duration::hours(2);
        let replayer_file = file_named("replayer", old);
        let extract_file = file_named("extract", old);
        let storage = MockStorage {
            files: RefCell::new(vec![replayer_file.clone(), extract_file]),
            ..MockStorage::default()
        };
        let status = Arc::new(PlanReplayerDumpTaskStatus::new());
        status.set_task_finished(&PlanReplayerDumpTask {
            key: task_key("a", "b"),
            ..PlanReplayerDumpTask::default()
        });
        let mut checker: DumpFileGcChecker<MockExec> =
            DumpFileGcChecker::new(chrono::Duration::zero(), vec!["replayer".to_owned()]);
        checker.setup_sctx(GcStatusHook {
            sctx: MockExec::default(),
            task_status: Arc::clone(&status),
        });

        checker
            .gc_dump_files_by_path(
                &storage,
                "replayer",
                now,
                chrono::Duration::hours(1),
                chrono::Duration::hours(1),
            )
            .unwrap();

        assert!(storage.files.borrow().is_empty());
        assert_eq!(status.get_finished_task_status_len(), 0);
        let hook = checker.status_hook.as_ref().unwrap();
        let stmts = hook.sctx.statements.lock().unwrap();
        assert_eq!(
            stmts.len(),
            1,
            "only the replayer file deletes a status row"
        );
        assert_eq!(stmts[0].0, DELETE_STATUS_BY_TOKEN_SQL);
        assert_eq!(stmts[0].1, vec![base_name(&replayer_file).to_owned()]);
    }

    /// WRITTEN. A file that cannot be deleted leaves the status row alone.
    #[test]
    fn a_failed_delete_skips_the_status_cleanup() {
        let now = Utc::now();
        let stuck = file_named("replayer", now - chrono::Duration::hours(2));
        let storage = MockStorage {
            files: RefCell::new(vec![stuck.clone()]),
            undeletable: vec![stuck.clone()],
            ..MockStorage::default()
        };
        let mut checker: DumpFileGcChecker<MockExec> =
            DumpFileGcChecker::new(chrono::Duration::zero(), vec!["replayer".to_owned()]);
        checker.setup_sctx(GcStatusHook {
            sctx: MockExec::default(),
            task_status: Arc::new(PlanReplayerDumpTaskStatus::new()),
        });
        checker
            .gc_dump_files_by_path(
                &storage,
                "replayer",
                now,
                chrono::Duration::hours(1),
                chrono::Duration::hours(1),
            )
            .unwrap();
        assert_eq!(storage.files.borrow().clone(), vec![stuck]);
        assert!(checker
            .status_hook
            .as_ref()
            .unwrap()
            .sctx
            .statements
            .lock()
            .unwrap()
            .is_empty());
    }

    /// WRITTEN. An unparseable name is skipped, not deleted — the GC never
    /// removes a file it cannot date.
    #[test]
    fn an_unparseable_name_is_never_deleted() {
        let now = Utc::now();
        let storage = MockStorage {
            files: RefCell::new(vec!["replayer/garbage".to_owned()]),
            ..MockStorage::default()
        };
        let checker: DumpFileGcChecker<MockExec> =
            DumpFileGcChecker::new(chrono::Duration::zero(), vec!["replayer".to_owned()]);
        checker
            .gc_dump_files_by_path(
                &storage,
                "replayer",
                now,
                chrono::Duration::zero(),
                chrono::Duration::zero(),
            )
            .unwrap();
        assert_eq!(storage.files.borrow().len(), 1);
    }

    /// WRITTEN. A failing walk is reported per path and the other paths still
    /// run.
    #[test]
    fn a_failing_walk_is_reported_per_path() {
        let storage = MockStorage {
            walk_err: true,
            ..MockStorage::default()
        };
        let checker: DumpFileGcChecker<MockExec> = DumpFileGcChecker::new(
            chrono::Duration::zero(),
            vec!["a".to_owned(), "b".to_owned()],
        );
        let results = checker.gc_dump_files(
            &storage,
            Utc::now(),
            chrono::Duration::zero(),
            chrono::Duration::zero(),
        );
        assert_eq!(results.len(), 2);
        assert!(results.iter().all(Result::is_err));
    }

    /// WRITTEN. `net.JoinHostPort` brackets an IPv6 literal.
    #[test]
    fn instance_is_host_and_port_with_ipv6_bracketed() {
        assert_eq!(join_host_port("10.0.0.1", 4000), "10.0.0.1:4000");
        assert_eq!(join_host_port("::1", 4000), "[::1]:4000");
    }

    /// WRITTEN. A record with a failure reason takes the error insert; one
    /// without takes the success insert. The empty string means "success",
    /// not "unknown reason".
    #[test]
    fn records_are_routed_by_their_failed_reason() {
        let exec = MockExec::default();
        let info = MockInfo(Some(ServerInfo {
            ip: "10.0.0.1".to_owned(),
            port: 4000,
        }));
        insert_plan_replayer_status(
            &exec,
            &info,
            &[
                PlanReplayerStatusRecord {
                    sql_digest: "s1".to_owned(),
                    plan_digest: "p1".to_owned(),
                    origin_sql: "select 1".to_owned(),
                    token: "t1".to_owned(),
                    failed_reason: String::new(),
                },
                PlanReplayerStatusRecord {
                    sql_digest: "s2".to_owned(),
                    plan_digest: "p2".to_owned(),
                    origin_sql: "select 2".to_owned(),
                    token: String::new(),
                    failed_reason: "nope".to_owned(),
                },
                PlanReplayerStatusRecord {
                    sql_digest: "s3".to_owned(),
                    plan_digest: "p3".to_owned(),
                    origin_sql: "\nSELECT * from tableA where SUBSTRING_INDEX(tableA.columnC, '_', 1) = tableA.columnA\n".to_owned(),
                    token: "t3".to_owned(),
                    failed_reason: String::new(),
                },
            ],
        );
        let stmts = exec.statements.lock().unwrap();
        assert_eq!(stmts[0].0, INSERT_SUCCESS_STATUS_SQL);
        assert_eq!(
            stmts[0].1,
            vec!["s1", "p1", "select 1", "t1", "10.0.0.1:4000"]
        );
        assert_eq!(stmts[1].0, INSERT_ERROR_STATUS_SQL);
        assert_eq!(
            stmts[1].1,
            vec!["s2", "p2", "select 2", "nope", "10.0.0.1:4000"]
        );
        // Go TestInsertPlanReplayerStatus: retain quoted origin SQL verbatim.
        assert_eq!(stmts.len(), 3);
        assert_eq!(stmts[2].0, INSERT_SUCCESS_STATUS_SQL);
        assert_eq!(
            stmts[2].1,
            vec!["s3", "p3", "\nSELECT * from tableA where SUBSTRING_INDEX(tableA.columnC, '_', 1) = tableA.columnA\n", "t3", "10.0.0.1:4000"]
        );
    }

    /// WRITTEN. Module doc behavior 5: the success insert retries once
    /// without `origin_sql`, and the failure of that retry is swallowed.
    #[test]
    fn a_failed_success_insert_is_retried_without_the_origin_sql() {
        let exec = MockExec {
            fail_first_insert: true,
            ..MockExec::default()
        };
        insert_plan_replayer_success_status_record(
            &exec,
            "inst",
            &PlanReplayerStatusRecord {
                sql_digest: "s".to_owned(),
                plan_digest: "p".to_owned(),
                origin_sql: "huge".to_owned(),
                token: "t".to_owned(),
                failed_reason: String::new(),
            },
        );
        let stmts = exec.statements.lock().unwrap();
        assert_eq!(stmts.len(), 2);
        assert_eq!(stmts[1].0, INSERT_SUCCESS_STATUS_NO_SQL);
        assert_eq!(stmts[1].1, vec!["s", "p", "t", "inst"]);
    }

    /// WRITTEN. The error insert has no retry.
    #[test]
    fn the_error_insert_is_not_retried() {
        let exec = MockExec {
            fail_first_insert: true,
            ..MockExec::default()
        };
        insert_plan_replayer_error_status_record(
            &exec,
            "inst",
            &PlanReplayerStatusRecord {
                failed_reason: "boom".to_owned(),
                ..PlanReplayerStatusRecord::default()
            },
        );
        assert_eq!(exec.statements.lock().unwrap().len(), 1);
    }

    /// WRITTEN. An unavailable server info yields the literal "unknown".
    #[test]
    fn a_missing_server_info_writes_the_unknown_instance() {
        let exec = MockExec::default();
        insert_plan_replayer_status(
            &exec,
            &MockInfo(None),
            &[PlanReplayerStatusRecord::default()],
        );
        let stmts = exec.statements.lock().unwrap();
        assert_eq!(stmts[0].1.last().unwrap(), UNKNOWN_INSTANCE);
    }

    /// WRITTEN. The two nil-record-set readings, which are opposites.
    #[test]
    fn a_nil_record_set_means_unhandled_but_also_not_existing() {
        let exec = MockExec {
            status_nil: true,
            ..MockExec::default()
        };
        assert_eq!(
            check_un_handled_replayer_task(&exec, &task_key("a", "b")),
            Ok(true)
        );
        assert_eq!(check_plan_replayer_task_exists(&exec, "a", "b"), Ok(false));
    }

    /// WRITTEN. With rows present the two answers flip.
    #[test]
    fn a_present_status_row_marks_the_task_handled() {
        let exec = MockExec {
            status_rows: [("a".to_owned(), 1usize)].into_iter().collect(),
            ..MockExec::default()
        };
        assert_eq!(
            check_un_handled_replayer_task(&exec, &task_key("a", "b")),
            Ok(false)
        );
        assert_eq!(
            check_un_handled_replayer_task(&exec, &task_key("z", "b")),
            Ok(true)
        );
        assert_eq!(check_plan_replayer_task_exists(&exec, "a", "b"), Ok(true));
    }

    /// TRANSCREATED from `TestPlanReplayerHandleCollectTask`
    /// (`plan_replayer_handle_test.go:30`): two task rows, one of which
    /// already has a status row, leaves exactly one collected task, and an
    /// empty task table leaves none.
    /// Go master #72730: the digests are bound as `%?`, so a quote in one
    /// stays inside its string literal.
    #[test]
    fn the_task_statements_bind_their_digests() {
        assert_eq!(
            check_plan_replayer_task_exists_sql("a' or '1'='1", "*"),
            r"select * from mysql.plan_replayer_task where sql_digest = 'a\' or \'1\'=\'1' and plan_digest = '*'"
        );
        assert_eq!(
            check_unhandled_replayer_task_sql(&task_key("1'", "2")),
            r"select * from mysql.plan_replayer_status where sql_digest = '1\'' and plan_digest = '2' and fail_reason is null"
        );
    }

    #[test]
    fn collect_keeps_only_the_unhandled_tasks() {
        let exec = MockExec {
            task_rows: Some(vec![
                ("123".to_owned(), "123".to_owned()),
                ("345".to_owned(), "345".to_owned()),
            ]),
            status_rows: [("123".to_owned(), 1usize)].into_iter().collect(),
            ..MockExec::default()
        };
        let mut handle = PlanReplayerTaskCollectorHandle::new(exec);
        handle.collect_plan_replayer_task().unwrap();
        assert_eq!(handle.get_tasks(), vec![task_key("345", "345")]);

        assert!(handle
            .sctx
            .statements
            .lock()
            .unwrap()
            .iter()
            .any(|(sql, _)| *sql == check_unhandled_replayer_task_sql(&task_key("123", "123"))));
        // A failed status is absent from the successful-row probe.
        handle.sctx.status_rows.clear();
        handle.collect_plan_replayer_task().unwrap();
        let tasks = handle.get_tasks();
        assert_eq!(tasks.len(), 2);
        assert!(tasks.contains(&task_key("123", "123")));
        assert!(tasks.contains(&task_key("345", "345")));
        handle.sctx.task_rows = Some(vec![("123".to_owned(), "123".to_owned())]);
        handle.collect_plan_replayer_task().unwrap();
        assert_eq!(handle.get_tasks(), vec![task_key("123", "123")]);
        handle.sctx.task_rows = Some(vec![]);
        handle.collect_plan_replayer_task().unwrap();
        assert!(handle.get_tasks().is_empty());

        let empty = PlanReplayerTaskCollectorHandle::new(MockExec {
            task_rows: Some(vec![]),
            ..MockExec::default()
        });
        empty.collect_plan_replayer_task().unwrap();
        assert!(empty.get_tasks().is_empty());
    }

    /// The process-wide answer follows each collector's tasks: set up,
    /// removed, and dropped while holding some.
    #[test]
    fn any_capture_tasks_counts_collectors_holding_tasks() {
        use std::sync::atomic::Ordering;
        let count = || super::COLLECTORS_WITH_TASKS.load(Ordering::Acquire);
        let before = count();
        let handle = PlanReplayerTaskCollectorHandle::new(MockExec::default());
        handle.setup_tasks(vec![task_key("a", "p"), task_key("b", "p")]);
        assert_eq!(count(), before + 1);
        assert!(super::any_capture_tasks());
        handle.setup_tasks(vec![task_key("c", "p")]);
        assert_eq!(count(), before + 1, "still one collector");
        handle.remove_task(&task_key("c", "p"));
        assert_eq!(count(), before);
        handle.setup_tasks(vec![task_key("d", "p")]);
        drop(handle);
        assert_eq!(count(), before, "a dropped collector holds none");
    }

    /// WRITTEN. Go `collectAllPlanReplayerTask` reads each row's
    /// `GetString(0)` as the SQL digest and `GetString(1)` as the plan digest.
    #[test]
    fn collected_keys_take_the_sql_then_the_plan_digest_column() {
        let handle = PlanReplayerTaskCollectorHandle::new(MockExec {
            task_rows: Some(vec![("sql".to_owned(), "plan".to_owned())]),
            ..MockExec::default()
        });
        assert_eq!(
            handle.collect_all_plan_replayer_task().unwrap(),
            vec![task_key("sql", "plan")]
        );
    }

    /// WRITTEN. A nil record set from the task select collects nothing, and a
    /// failing check leaves the previous set in place.
    #[test]
    fn a_failing_collection_leaves_the_previous_task_set() {
        let nil = PlanReplayerTaskCollectorHandle::new(MockExec::default());
        nil.collect_plan_replayer_task().unwrap();
        assert!(nil.get_tasks().is_empty());

        let handle = PlanReplayerTaskCollectorHandle::new(MockExec {
            task_rows: Some(vec![("1".to_owned(), "1".to_owned())]),
            fail_query: true,
            ..MockExec::default()
        });
        handle.setup_tasks(vec![task_key("old", "old")]);
        assert!(handle.collect_plan_replayer_task().is_err());
        assert_eq!(handle.get_tasks(), vec![task_key("old", "old")]);
    }

    /// WRITTEN. The task set is replaced wholesale, and `remove_task` takes
    /// one key out.
    #[test]
    fn setup_replaces_the_task_set_and_remove_takes_one_key() {
        let handle = PlanReplayerTaskCollectorHandle::new(MockExec::default());
        handle.setup_tasks(vec![task_key("a", "a"), task_key("b", "b")]);
        assert_eq!(handle.get_tasks().len(), 2);
        handle.remove_task(&task_key("a", "a"));
        assert_eq!(handle.get_tasks(), vec![task_key("b", "b")]);
        handle.setup_tasks(vec![task_key("c", "c")]);
        assert_eq!(handle.get_tasks(), vec![task_key("c", "c")]);
    }

    /// WRITTEN. The running set is a claim: the second occupant is refused
    /// until the first releases.
    #[test]
    fn a_running_task_key_can_only_be_occupied_once() {
        let status = PlanReplayerDumpTaskStatus::new();
        let task = PlanReplayerDumpTask {
            key: task_key("s", "p"),
            ..PlanReplayerDumpTask::default()
        };
        assert!(status.occupy_running_task_key(&task));
        assert!(!status.occupy_running_task_key(&task));
        assert_eq!(status.get_running_task_status_len(), 1);
        status.release_running_task_key(&task);
        assert_eq!(status.get_running_task_status_len(), 0);
        assert!(status.occupy_running_task_key(&task));
    }

    /// WRITTEN. The finished set, and both of Go's clearing methods.
    #[test]
    fn the_finished_set_records_and_clears() {
        let status = PlanReplayerDumpTaskStatus::new();
        let task = PlanReplayerDumpTask {
            key: task_key("s", "p"),
            ..PlanReplayerDumpTask::default()
        };
        assert!(!status.check_task_key_finished_before(&task));
        status.set_task_finished(&task);
        assert!(status.check_task_key_finished_before(&task));
        assert_eq!(status.get_finished_task_status_len(), 1);
        status.clean_finished_task_status();
        assert_eq!(status.get_finished_task_status_len(), 0);
        status.set_task_finished(&task);
        status.clear_finished_task();
        assert_eq!(status.get_finished_task_status_len(), 0);
    }

    struct MockDumper {
        generate_err: bool,
        dump_err: bool,
        generated: RefCell<Vec<(bool, bool)>>,
        dumped: RefCell<Vec<PlanReplayerDumpTask>>,
    }

    impl Default for MockDumper {
        fn default() -> Self {
            Self {
                generate_err: false,
                dump_err: false,
                generated: RefCell::new(Vec::new()),
                dumped: RefCell::new(Vec::new()),
            }
        }
    }

    impl PlanReplayerDumper for MockDumper {
        fn generate_plan_replayer_file(
            &self,
            is_capture: bool,
            is_continues_capture: bool,
        ) -> Result<String, PlanReplayerError> {
            self.generated.borrow_mut().push((is_capture, is_continues_capture));
            if self.generate_err {
                return Err(PlanReplayerError::Other("no file".to_owned()));
            }
            Ok("replayer_key_1.zip".to_owned())
        }

        fn dump_plan_replayer_info(
            &self,
            task: &PlanReplayerDumpTask,
        ) -> Result<(), PlanReplayerError> {
            self.dumped.borrow_mut().push(task.clone());
            if self.dump_err {
                return Err(PlanReplayerError::Other("dump failed".to_owned()));
            }
            Ok(())
        }
    }

    fn worker(
        exec: MockExec,
        dumper: MockDumper,
    ) -> PlanReplayerTaskDumpWorker<MockExec, MockDumper> {
        PlanReplayerTaskDumpWorker::new(exec, dumper, Arc::new(PlanReplayerDumpTaskStatus::new()))
    }

    /// Go `handleTask`'s `defer util.Recover(metrics.LabelDomain,
    /// "PlanReplayerTaskDumpWorker", nil, false)`: a dump that panics ends its
    /// task, and the worker takes the next one.
    #[test]
    fn a_panicking_dump_leaves_the_worker_running() {
        struct Panics;
        impl PlanReplayerDumper for Panics {
            fn generate_plan_replayer_file(&self, _: bool, _: bool) -> Result<String, PlanReplayerError> {
                panic!("no plan to dump");
            }
            fn dump_plan_replayer_info(&self, _: &PlanReplayerDumpTask) -> Result<(), PlanReplayerError> {
                unreachable!()
            }
        }
        let w = PlanReplayerTaskDumpWorker::new(MockExec::default(), Panics, Arc::new(PlanReplayerDumpTaskStatus::new()));
        for digest in ["s1", "s2"] {
            let task = PlanReplayerDumpTask { key: task_key(digest, "p"), ..PlanReplayerDumpTask::default() };
            assert_eq!(w.handle_task(&task), (true, true, true), "{digest}");
        }
    }

    /// WRITTEN. Module doc behavior 7: a continuous capture that already
    /// finished never even tries to occupy the key.
    #[test]
    fn a_finished_continuous_capture_is_skipped_before_occupying() {
        let w = worker(MockExec::default(), MockDumper::default());
        let task = PlanReplayerDumpTask {
            key: task_key("s", "p"),
            is_continues_capture: true,
            ..PlanReplayerDumpTask::default()
        };
        w.status.set_task_finished(&task);
        assert_eq!(w.handle_task(&task), (false, true, true));
        assert_eq!(w.status.get_running_task_status_len(), 0);
        assert!(w.dumper.dumped.borrow().is_empty());
    }

    /// WRITTEN. A key already claimed by another worker is dropped without
    /// releasing it — the claim belongs to the other worker.
    #[test]
    fn an_occupied_key_is_left_to_its_owner() {
        let w = worker(MockExec::default(), MockDumper::default());
        let task = PlanReplayerDumpTask {
            key: task_key("s", "p"),
            ..PlanReplayerDumpTask::default()
        };
        assert!(w.status.occupy_running_task_key(&task));
        assert_eq!(w.handle_task(&task), (true, false, true));
        assert_eq!(w.status.get_running_task_status_len(), 1);
    }

    /// WRITTEN. A successful continuous capture is marked finished; a
    /// successful one-shot capture is not.
    #[test]
    fn only_a_continuous_capture_is_marked_finished() {
        let w = worker(MockExec::default(), MockDumper::default());
        let one_shot = PlanReplayerDumpTask {
            key: task_key("s", "p"),
            is_capture: true,
            ..PlanReplayerDumpTask::default()
        };
        assert_eq!(w.handle_task(&one_shot), (true, true, true));
        assert_eq!(w.status.get_finished_task_status_len(), 0);
        assert_eq!(w.status.get_running_task_status_len(), 0);

        let continuous = PlanReplayerDumpTask {
            key: task_key("s2", "p2"),
            is_continues_capture: true,
            ..PlanReplayerDumpTask::default()
        };
        assert_eq!(w.handle_task(&continuous), (true, true, true));
        assert_eq!(w.status.get_finished_task_status_len(), 1);
    }

    /// WRITTEN. Module doc behavior 8: an already-handled task reports
    /// success without dumping — and so marks a continuous capture finished.
    #[test]
    fn an_already_handled_task_succeeds_without_dumping() {
        let exec = MockExec {
            status_rows: [("s".to_owned(), 1usize)].into_iter().collect(),
            ..MockExec::default()
        };
        let w = worker(exec, MockDumper::default());
        let task = PlanReplayerDumpTask {
            key: task_key("s", "p"),
            is_continues_capture: true,
            ..PlanReplayerDumpTask::default()
        };
        assert_eq!(w.handle_task(&task), (true, true, true));
        assert!(w.dumper.dumped.borrow().is_empty());
        assert_eq!(w.status.get_finished_task_status_len(), 1);
    }

    /// WRITTEN. Each failure path answers false and leaves the key
    /// unfinished, but always releases the running claim.
    #[test]
    fn every_dump_failure_releases_the_key_without_finishing_it() {
        for (exec, dumper) in [
            (
                MockExec {
                    fail_query: true,
                    ..MockExec::default()
                },
                MockDumper::default(),
            ),
            (
                MockExec::default(),
                MockDumper {
                    generate_err: true,
                    ..MockDumper::default()
                },
            ),
            (
                MockExec::default(),
                MockDumper {
                    dump_err: true,
                    ..MockDumper::default()
                },
            ),
        ] {
            let w = worker(exec, dumper);
            let task = PlanReplayerDumpTask {
                key: task_key("s", "p"),
                is_continues_capture: true,
                ..PlanReplayerDumpTask::default()
            };
            assert_eq!(w.handle_task(&task), (true, true, false));
            assert_eq!(w.status.get_finished_task_status_len(), 0);
            assert_eq!(w.status.get_running_task_status_len(), 0);
        }
    }

    /// WRITTEN. The generated file name lands on the task the dumper sees,
    /// and the capture flags reach the generator unchanged.
    #[test]
    fn the_generated_file_name_reaches_the_dumper() {
        let w = worker(MockExec::default(), MockDumper::default());
        let task = PlanReplayerDumpTask {
            key: task_key("s", "p"),
            is_capture: true,
            ..PlanReplayerDumpTask::default()
        };
        assert!(w.handle_task_inner(&task));
        assert_eq!(*w.dumper.generated.borrow(), vec![(true, false)]);
        assert_eq!(
            w.dumper.dumped.borrow()[0].file_name.as_deref(),
            Some("replayer_key_1.zip")
        );
    }

    /// TRANSCREATED from `TestSendTask` (`plan_replayer_test.go:161`): a
    /// channel of capacity one accepts the first task and refuses the second.
    #[test]
    fn send_task_discards_when_the_channel_is_full() {
        let h =
            PlanReplayerHandle::new(PlanReplayerTaskCollectorHandle::new(MockExec::default()), 1);
        assert!(h.send_task(PlanReplayerDumpTask::default()));
        assert!(!h.send_task(PlanReplayerDumpTask::default()));
    }

    /// WRITTEN. Module doc behavior 6: a delivered one-shot task leaves the
    /// collector; a continuous one stays for the next round.
    #[test]
    fn only_a_non_continuous_task_is_removed_from_the_collector() {
        let h =
            PlanReplayerHandle::new(PlanReplayerTaskCollectorHandle::new(MockExec::default()), 4);
        let one_shot = task_key("a", "a");
        let continuous = task_key("b", "b");
        h.collector
            .setup_tasks(vec![one_shot.clone(), continuous.clone()]);

        assert!(h.send_task(PlanReplayerDumpTask {
            key: one_shot.clone(),
            is_capture: true,
            ..PlanReplayerDumpTask::default()
        }));
        assert!(h.send_task(PlanReplayerDumpTask {
            key: continuous.clone(),
            is_capture: true,
            is_continues_capture: true,
            ..PlanReplayerDumpTask::default()
        }));
        assert_eq!(h.collector.get_tasks(), vec![continuous.clone()]);

        // Share the handle's status with the worker, as Go's dump path does.
        let status = h.dump_handle.get_task_status();
        let worker = PlanReplayerTaskDumpWorker::new(
            MockExec::default(),
            MockDumper::default(),
            Arc::clone(&status),
        );
        for key in [&one_shot, &continuous] {
            let drained = h.dump_handle.drain_task().expect("queued task");
            assert_eq!(&drained.key, key);
            assert_eq!(worker.handle_task(&drained), (true, true, true));
            assert_eq!(status.get_running_task_status_len(), 0);
            assert_eq!(h.collector.get_tasks(), vec![continuous.clone()]);
        }
        status.clean_finished_task_status();
        assert_eq!(status.get_finished_task_status_len(), 0);

        // A discarded task is not removed either: the channel is the gate.
        let full =
            PlanReplayerHandle::new(PlanReplayerTaskCollectorHandle::new(MockExec::default()), 1);
        full.collector.setup_tasks(vec![one_shot.clone()]);
        assert!(full.send_task(PlanReplayerDumpTask {
            key: task_key("z", "z"),
            ..PlanReplayerDumpTask::default()
        }));
        assert!(!full.send_task(PlanReplayerDumpTask {
            key: one_shot.clone(),
            ..PlanReplayerDumpTask::default()
        }));
        assert_eq!(full.collector.get_tasks(), vec![one_shot]);
    }

    /// WRITTEN. `DrainTask` hands back what was sent, in order.
    #[test]
    fn drain_task_returns_the_sent_tasks_in_order() {
        let h =
            PlanReplayerHandle::new(PlanReplayerTaskCollectorHandle::new(MockExec::default()), 2);
        h.send_task(PlanReplayerDumpTask {
            key: task_key("1", "1"),
            ..PlanReplayerDumpTask::default()
        });
        h.send_task(PlanReplayerDumpTask {
            key: task_key("2", "2"),
            ..PlanReplayerDumpTask::default()
        });
        assert_eq!(h.dump_handle.drain_task().unwrap().key, task_key("1", "1"));
        assert_eq!(h.dump_handle.drain_task().unwrap().key, task_key("2", "2"));
    }

    /// WRITTEN. A closed handle panics on send, as Go does.
    #[test]
    #[should_panic(expected = "send on closed task channel")]
    fn sending_on_a_closed_channel_panics() {
        let mut h =
            PlanReplayerHandle::new(PlanReplayerTaskCollectorHandle::new(MockExec::default()), 1);
        h.dump_handle.close();
        h.send_task(PlanReplayerDumpTask::default());
    }

    /// WRITTEN. The worker loop drains until the sender is gone.
    #[test]
    fn the_worker_loop_drains_the_channel_and_exits_on_close() {
        let (tx, rx) = tidb_goruntime::chan::bounded(2);
        tx.send(PlanReplayerDumpTask {
            key: task_key("a", "a"),
            ..PlanReplayerDumpTask::default()
        })
        .unwrap();
        tx.send(PlanReplayerDumpTask {
            key: task_key("b", "b"),
            ..PlanReplayerDumpTask::default()
        })
        .unwrap();
        drop(tx);
        let w = worker(MockExec::default(), MockDumper::default());
        w.run(&rx);
        assert_eq!(w.dumper.dumped.borrow().len(), 2);
    }

    /// WRITTEN. `filepath.Base` as this file needs it.
    #[test]
    fn base_name_takes_the_last_segment() {
        assert_eq!(base_name("replayer/replayer_k_1.zip"), "replayer_k_1.zip");
        assert_eq!(base_name("replayer_k_1.zip"), "replayer_k_1.zip");
    }
}

/* `plan_replayer_dump.go`: the archive file names, the sql-meta TOML keys,
 * the `dumpSQLMeta` record builder and `DumpPlanReplayerInfo`. */

/// Go `plan_replayer_dump.go`'s archive file names.
pub mod dump_file {
    /// Go `PlanReplayerSQLMetaFile`: indicates sql meta path for plan replayer
    pub const PLAN_REPLAYER_SQL_META_FILE: &str = "sql_meta.toml";
    /// Go `PlanReplayerConfigFile`: indicates config file path for plan replayer
    pub const PLAN_REPLAYER_CONFIG_FILE: &str = "config.toml";
    /// Go `PlanReplayerMetaFile`: meta file path for plan replayer
    pub const PLAN_REPLAYER_META_FILE: &str = "meta.txt";
    /// Go `PlanReplayerVariablesFile`: indicates for session variables file path for plan replayer
    pub const PLAN_REPLAYER_VARIABLES_FILE: &str = "variables.toml";
    /// Go `PlanReplayerTiFlashReplicasFile`: indicates for table tiflash replica file path for plan
    /// replayer
    pub const PLAN_REPLAYER_TIFLASH_REPLICAS_FILE: &str = "table_tiflash_replica.txt";
    /// Go `PlanReplayerSessionBindingFile`: indicates session binding file path for plan replayer
    pub const PLAN_REPLAYER_SESSION_BINDING_FILE: &str = "session_bindings.sql";
    /// Go `PlanReplayerGlobalBindingFile`: indicates global binding file path for plan replayer
    pub const PLAN_REPLAYER_GLOBAL_BINDING_FILE: &str = "global_bindings.sql";
    /// Go `PlanReplayerSchemaMetaFile`: indicates the schema meta
    pub const PLAN_REPLAYER_SCHEMA_META_FILE: &str = "schema_meta.txt";
    /// Go `PlanReplayerErrorMessageFile`: the file name for error messages
    pub const PLAN_REPLAYER_ERROR_MESSAGE_FILE: &str = "errors.txt";
}

/// Go `plan_replayer_dump.go`'s sql-meta TOML keys.
pub mod sql_meta_key {
    /// The statement's start TS.
    pub const START_TS: &str = "startTS";
    /// Whether the dump is a capture.
    pub const IS_CAPTURE: &str = "isCapture";
    /// Whether the dump is a continuous capture.
    pub const IS_CONTINUES: &str = "isContinues";
    /// The statement's SQL digest.
    pub const SQL_DIGEST: &str = "sqlDigest";
    /// The statement's plan digest.
    pub const PLAN_DIGEST: &str = "planDigest";
}

/// Go `dumpSQLMeta`'s record set: the `sql_meta.toml` key/value pairs for
/// one task. A Go `toml` encoder writes the map with alphabetically sorted
/// keys, which the `BTreeMap` reproduces.
#[must_use]
pub fn build_sql_meta_records(task: &PlanReplayerDumpTask) -> std::collections::BTreeMap<String, String> {
    let mut records = std::collections::BTreeMap::new();
    records.insert(sql_meta_key::START_TS.to_owned(), task.start_ts.to_string());
    records.insert(
        sql_meta_key::IS_CAPTURE.to_owned(),
        task.is_capture.to_string(),
    );
    records.insert(
        sql_meta_key::IS_CONTINUES.to_owned(),
        task.is_continues_capture.to_string(),
    );
    records.insert(sql_meta_key::SQL_DIGEST.to_owned(), task.key.sql_digest.clone());
    records.insert(
        sql_meta_key::PLAN_DIGEST.to_owned(),
        task.key.plan_digest.clone(),
    );
    records
}

#[cfg(test)]
mod dump_seed_tests {
    use super::*;
    

    /// Go `dumpSQLMeta`: every task field lands in `sql_meta.toml` under its
    /// pinned key.
    #[test]
    fn sql_meta_records_cover_every_field() {
        let task = PlanReplayerDumpTask {
            start_ts: 4_377_391_814_500_000_000,
            is_capture: true,
            is_continues_capture: false,
            key: PlanReplayerTaskKey { sql_digest: "dig".to_owned(), plan_digest: "pdig".to_owned() },
            ..PlanReplayerDumpTask::default()
        };
        let records = build_sql_meta_records(&task);
        assert_eq!(
            records.get(sql_meta_key::START_TS).map(String::as_str),
            Some("4377391814500000000")
        );
        assert_eq!(
            records.get(sql_meta_key::IS_CAPTURE).map(String::as_str),
            Some("true")
        );
        assert_eq!(
            records.get(sql_meta_key::IS_CONTINUES).map(String::as_str),
            Some("false")
        );
        assert_eq!(
            records.get(sql_meta_key::SQL_DIGEST).map(String::as_str),
            Some("dig")
        );
        assert_eq!(
            records.get(sql_meta_key::PLAN_DIGEST).map(String::as_str),
            Some("pdig")
        );
        assert_eq!(records.len(), 5);
    }
}

/// Go `dumpConfig`'s file body: the global config serialized as TOML, with
/// the default RU formulas in place of the configured ones, which stay out of
/// the archive.
///
/// # Errors
/// Whatever the TOML serializer reports.
pub fn build_config_toml() -> Result<String, toml::ser::Error> {
    if tidb_keyspace::is_multi_keyspace_mode() {
        return Ok("# Withheld: this server serves other keyspaces too, and its configuration is its operator's.\n".to_owned());
    }
    let mut config = (*tidb_config::config_tree::config::get_global_config()).clone();
    config.ru_v2.ru_formula = tidb_config::config_tree::sections::RuFormula::default();
    tidb_config::config_tree::to_toml(&config)
}

/// Go `dumpMeta`'s file body: `printer.GetTiDBInfo()` verbatim.
#[must_use]
pub fn build_meta_txt() -> String {
    tidb_printer::get_tidb_info()
}

#[cfg(test)]
mod dump_body_tests {
    use super::*;

    /// Go `dumpConfig`: `config.toml` carries the global config as TOML.
    #[test]
    fn build_config_toml_serializes_the_global_config() {
        let toml_text = build_config_toml().unwrap();
        assert!(
            toml_text.contains("port") || !toml_text.is_empty(),
            "the serialized config must not be empty"
        );
        // It holds the default RU formulas whatever the server's are.
        tidb_config::config_tree::config::update_global(|config| config.ru_v2.ru_formula.tidb_ru = "cpuwork".to_owned());
        let toml_text = build_config_toml().unwrap();
        let (_, formulas) = toml_text.split_once("[ru-v2.ru_formula]").expect("the formula section");
        assert_eq!(formulas.lines().filter(|line| line.ends_with(" = \"0\"")).count(), 4, "{formulas}");
    }

    /// Go `dumpMeta`: `meta.txt` carries `printer.GetTiDBInfo()` verbatim.
    #[test]
    fn build_meta_txt_carries_the_server_info() {
        let meta = build_meta_txt();
        // Go's GetTiDBInfo emits "Release Version" as its first line.
        assert!(meta.contains("Release Version"), "meta.txt head: {meta}");
    }
}

/* `plan_replayer_dump.go`'s table-name extractor (`tableNameExtractor`,
 * `findFK`, `handleIsView`): the AST walk that turns one statement into the
 * full set of databases/tables the dump must carry — views keep their flag,
 * CTE names are skipped, and foreign keys pull in the referenced tables. */

/// One entry of the extractor's result: a lowercased `db.table` pair plus
/// whether it is a view. Go `tableNamePair`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TableNamePair {
    /// Lowercased schema name (`DBName.L`).
    pub db_name: String,
    /// Lowercased table name (`TableName.L`).
    pub table_name: String,
    /// Whether the table is a view.
    pub is_view: bool,
}

/// The two probes the extractor makes against the info schema, mirroring
/// `infoschema.InfoSchema`'s `TableExists` / `TableByName` + `Meta()` usage.
pub trait ExtractSchemaSource {
    /// Go `infoschema.TableExists`.
    fn table_exists(&self, db: &str, table: &str) -> bool;
    /// Go `infoschema.TableIsView`.
    fn is_view(&self, db: &str, table: &str) -> bool;
    /// Go `is.TableByName(...).Meta().View.SelectStmt` for a view.
    fn view_select_stmt(&self, db: &str, table: &str) -> Option<String>;
    /// Go `tblInfo.Meta().ForeignKeys`, as the lowercased
    /// `(ref_schema, ref_table)` pairs.
    fn foreign_keys(&self, db: &str, table: &str) -> Vec<(String, String)>;
}

/// Go `tne.executor.ParseWithParams(ctx, sql)` followed by
/// `ast.Walk(node, tne)`: parse a view's SELECT and walk it with the same
/// extractor.
pub trait ExtractViewParser {
    /// Parses a view's SELECT into a walkable statement.
    ///
    /// # Errors
    /// Whatever the parse reports; the extractor records it and stops.
    fn parse(&self, sql: &str) -> Result<Stmt, PlanReplayerError>;
}

/// Go `tableNameExtractor`.
pub struct TableNameExtractor<'a> {
    /// Go `tne.is` — the info-schema probes.
    pub schema: &'a dyn ExtractSchemaSource,
    /// Go `tne.executor` — parses a view's SELECT for the recursive walk.
    pub parser: &'a dyn ExtractViewParser,
    /// Go `tne.curDB`.
    pub cur_db: String,
    /// Go `tne.names`.
    pub names: BTreeSet<TableNamePair>,
    /// Go `tne.cteNames`.
    pub cte_names: HashSet<String>,
    /// Go `tne.err`.
    pub err: Option<PlanReplayerError>,
}

impl TableNameExtractor<'_> {
    /// Go `(*tableNameExtractor).getTablesAndViews`: views pass through,
    /// CTE-named tables are skipped, and every foreign key pulls its
    /// referenced table into the result.
    pub fn get_tables_and_views(&mut self) -> Result<BTreeSet<TableNamePair>, PlanReplayerError> {
        let mut result = BTreeSet::new();
        for pair in std::mem::take(&mut self.names) {
            if pair.is_view {
                result.insert(pair);
                continue;
            }
            // remove cte in table names
            if !self.cte_names.contains(&pair.table_name) {
                result.insert(pair.clone());
            }
            // if the table has a foreign key, we need to add the referenced
            // table to the list
            self.find_fk(&pair.db_name, &pair.table_name, &mut result)?;
        }
        Ok(result)
    }

    /// Go `findFK`: the recursive foreign-key walk. The visited set is the
    /// result itself, so a table already collected stops that branch.
    fn find_fk(
        &self,
        db: &str,
        table: &str,
        result: &mut BTreeSet<TableNamePair>,
    ) -> Result<(), PlanReplayerError> {
        for (ref_schema, ref_table) in self.schema.foreign_keys(db, table) {
            let key = TableNamePair {
                db_name: ref_schema.clone(),
                table_name: ref_table.clone(),
                is_view: false,
            };
            // Skip already visited tables to prevent infinite recursion in
            // case of circular foreign key definitions.
            if result.contains(&key) {
                continue;
            }
            result.insert(key);
            self.find_fk(&ref_schema, &ref_table, result)?;
        }
        Ok(())
    }

    /// Go `handleIsView`: for a view, parse its SELECT and walk it with this
    /// same extractor; returns whether the table is a view.
    fn handle_is_view(&mut self, t: &TableRef) -> Result<bool, PlanReplayerError> {
        let (schema, table) = resolve_schema_table(t, &self.cur_db);
        if !self.schema.is_view(&schema, &table) {
            return Ok(false);
        }
        let Some(sql) = self.schema.view_select_stmt(&schema, &table) else {
            return Ok(false);
        };
        let mut stmt = self.parser.parse(&sql)?;
        stmt.accept(self);
        Ok(true)
    }
}

/// Go `t.Schema`/`t.Name` with the empty-schema default to the current db.
fn resolve_schema_table(t: &TableRef, cur_db: &str) -> (String, String) {
    match t.name.as_slice() {
        [db, table] => (db.to_string(), table.to_string()),
        [table] => (cur_db.to_owned(), table.to_string()),
        _ => (String::new(), String::new()),
    }
}

/// Go `(*tableNameExtractor).Leave` (the `Enter` half returns `false` to
/// walk children): TableName nodes resolve against the info schema and
/// SelectStmt nodes contribute their CTE names.
impl Visitor for TableNameExtractor<'_> {
    fn enter(&mut self, _node: &mut dyn std::any::Any) -> bool {
        false
    }

    fn leave(&mut self, node: &mut dyn std::any::Any) -> bool {
        if self.err.is_some() {
            return true;
        }
        if let Some(t) = node.downcast_ref::<TableRef>() {
            let (schema, table) = resolve_schema_table(t, &self.cur_db);
            let is_view = match self.handle_is_view(t) {
                Ok(is_view) => is_view,
                Err(error) => {
                    self.err = Some(error);
                    return true;
                }
            };
            let schema = go_simple_lowercase(&schema);
            let table = go_simple_lowercase(&table);
            if self.schema.table_exists(&schema, &table) {
                self.names.insert(TableNamePair {
                    db_name: schema,
                    table_name: table,
                    is_view,
                });
            }
            return true;
        }
        if let Some(select) = node.downcast_mut::<SelectStmt>() {
            if let Some(with) = &select.with {
                for cte in &with.ctes {
                    self.cte_names.insert(go_simple_lowercase(&cte.name));
                }
            }
        }
        true
    }
}

#[cfg(test)]
pub(crate) mod table_name_extractor_tests {
    use super::*;
    

    struct FakeSchema {
        tables: Vec<(String, String)>,              // (db, table), lowercased
        views: Vec<(String, String, String)>,       // (db, table, view select sql)
        fks: Vec<(String, String, String, String)>, // (db, table, ref_db, ref_table)
    }

    impl ExtractSchemaSource for FakeSchema {
        fn table_exists(&self, db: &str, table: &str) -> bool {
            self.has_table(db, table)
        }
        fn is_view(&self, db: &str, table: &str) -> bool {
            self.views.iter().any(|(d, t, _)| d == db && t == table)
        }
        fn view_select_stmt(&self, db: &str, table: &str) -> Option<String> {
            self.views
                .iter()
                .find(|(d, t, _)| d == db && t == table)
                .map(|(_, _, sql)| sql.clone())
        }
        fn foreign_keys(&self, db: &str, table: &str) -> Vec<(String, String)> {
            self.fks
                .iter()
                .filter(|(d, t, _, _)| d == db && t == table)
                .map(|(_, _, rd, rt)| (rd.clone(), rt.clone()))
                .collect()
        }
    }

    impl FakeSchema {
        fn has_table(&self, db: &str, table: &str) -> bool {
            self.tables.iter().any(|(d, t)| d == db && t == table)
                || self.views.iter().any(|(d, t, _)| d == db && t == table)
        }
    }

    /// Parses real SQL and walks it, exactly the production wiring.
    pub(crate) struct RealParser;

    impl ExtractViewParser for RealParser {
        fn parse(&self, sql: &str) -> Result<Stmt, PlanReplayerError> {
            
            tidb_parser::parse(sql)
                .map_err(|error| PlanReplayerError::Other(error.compatibility_message(sql)))
        }
    }

    fn extractor<'a>(
        schema: &'a FakeSchema,
        parser: &'a RealParser,
        cur_db: &str,
    ) -> TableNameExtractor<'a> {
        TableNameExtractor {
            schema,
            parser,
            cur_db: cur_db.to_owned(),
            names: BTreeSet::new(),
            cte_names: HashSet::new(),
            err: None,
        }
    }

    fn walk_sql(schema: &FakeSchema, sql: &str) -> BTreeSet<TableNamePair> {
        let parser = RealParser;
        let mut extractor = extractor(schema, &parser, "db1");
        let mut stmt = tidb_parser::parse(sql).unwrap();
        stmt.accept(&mut extractor);
        extractor.get_tables_and_views().unwrap()
    }

    #[test]
    fn names_views_and_follows_foreign_keys() {
        let schema = FakeSchema {
            tables: vec![
                ("db1".to_owned(), "t1".to_owned()),
                ("db1".to_owned(), "t2".to_owned()),
                ("db2".to_owned(), "t3".to_owned()),
            ],
            views: vec![(
                "db1".to_owned(),
                "v1".to_owned(),
                "select * from db2.t3".to_owned(),
            )],
            fks: vec![(
                "db1".to_owned(),
                "t2".to_owned(),
                "db2".to_owned(),
                "t3".to_owned(),
            )],
        };
        let result = walk_sql(&schema, "select * from db1.v1, db1.t2");
        assert_eq!(result.len(), 3);
        assert!(result.contains(&TableNamePair {
            db_name: "db1".to_owned(),
            table_name: "v1".to_owned(),
            is_view: true
        }));
        assert!(result.contains(&TableNamePair {
            db_name: "db1".to_owned(),
            table_name: "t2".to_owned(),
            is_view: false
        }));
        // The view's body pulls in db2.t3 through the recursive walk.
        assert!(result.contains(&TableNamePair {
            db_name: "db2".to_owned(),
            table_name: "t3".to_owned(),
            is_view: false
        }));
    }

    #[test]
    fn cte_names_are_skipped() {
        let schema = FakeSchema {
            tables: vec![("db1".to_owned(), "t1".to_owned())],
            views: vec![],
            fks: vec![],
        };
        let result = walk_sql(
            &schema,
            "with c as (select * from db1.t1) select * from c, db1.t1",
        );
        // The CTE reference `c` is skipped; the real table stays.
        assert_eq!(result.len(), 1);
        assert!(result.contains(&TableNamePair {
            db_name: "db1".to_owned(),
            table_name: "t1".to_owned(),
            is_view: false
        }));
    }
}

/// The archive-writer seam the dump assembly writes through: Go creates one
/// `zip.Writer` entry per file; implementations receive the file name and
/// its full contents.
pub trait DumpArchiveWriter {
    /// # Errors
    /// Whatever the underlying archive reports.
    fn create_file(&mut self, name: &str, contents: &[u8]) -> Result<(), PlanReplayerError>;
}

/// The archive buffered until Go's deferred close.
impl DumpArchiveWriter for tidb_replayer::zip::ZipWriter<Vec<u8>> {
    fn create_file(&mut self, name: &str, contents: &[u8]) -> Result<(), PlanReplayerError> {
        tidb_replayer::zip::ZipWriter::create_file(self, name, contents)
            .map_err(|error| PlanReplayerError::Other(error.to_string()))
    }
}

/// Go `dumpSQLs`: one `sql/sqlN.sql` file per statement, in order.
pub fn dump_sqls(sqls: &[String], zw: &mut dyn DumpArchiveWriter) -> Result<(), PlanReplayerError> {
    for (index, sql) in sqls.iter().enumerate() {
        zw.create_file(&format!("sql/sql{index}.sql"), sql.as_bytes())?;
    }
    Ok(())
}

/// Go `dumpSessionBindRecords`' file body: every binding becomes one
/// tab-joined row of the nine columns Go selects, rows newline-terminated.
#[must_use]
pub fn build_session_bindings_sql(records: &[Vec<Vec<String>>]) -> String {
    let mut out = String::new();
    for record in records {
        for binding in record {
            // Go selects: OriginalSQL, BindSQL, Db, Status, CreateTime,
            // UpdateTime, Charset, Collation, Source.
            let row: Vec<String> = vec![
                binding[0].clone(),
                binding[1].clone(),
                binding[2].clone(),
                binding[3].clone(),
                binding[4].clone(),
                binding[5].clone(),
                binding[6].clone(),
                binding[7].clone(),
                binding[8].clone(),
            ];
            out.push_str(&row.join("\t"));
            out.push('\n');
        }
    }
    out
}

#[cfg(test)]
mod dump_archive_tests {
    use super::*;

    struct CollectingWriter {
        files: std::collections::BTreeMap<String, Vec<u8>>,
    }

    impl DumpArchiveWriter for CollectingWriter {
        fn create_file(&mut self, name: &str, contents: &[u8]) -> Result<(), PlanReplayerError> {
            self.files.insert(name.to_owned(), contents.to_vec());
            Ok(())
        }
    }

    /// Go `dumpSQLs`: one `sql/sqlN.sql` per statement, in order.
    #[test]
    fn dump_sqls_writes_one_file_per_statement() {
        let mut writer = CollectingWriter {
            files: std::collections::BTreeMap::new(),
        };
        dump_sqls(&["select 1".to_owned(), "select 2".to_owned()], &mut writer).unwrap();
        assert_eq!(
            writer.files.get("sql/sql0.sql").map(Vec::as_slice),
            Some(b"select 1".as_slice())
        );
        assert_eq!(
            writer.files.get("sql/sql1.sql").map(Vec::as_slice),
            Some(b"select 2".as_slice())
        );
    }

    /// Go `dumpSessionBindRecords`: nine tab-joined columns per binding row.
    #[test]
    fn build_session_bindings_sql_joins_with_tabs() {
        let row: Vec<String> = [
            "select * from t",
            "select * from t use index(i)",
            "test",
            "using",
            "2026-09-06 00:00:00",
            "2026-09-06 00:00:00",
            "utf8mb4",
            "utf8mb4_bin",
            "manual",
        ]
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
        let text = build_session_bindings_sql(&[vec![row]]);
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(1, lines.len());
        assert_eq!(9, lines[0].split('\t').count());
    }
}

/// Go `dumpVariables`' variable source: the sys-var registry with the
/// noop/SEM filters and the per-session value read.
pub trait VariablesDumpSource {
    /// Go `variable.GetSysVars()`'s names, in registry order.
    fn variable_names(&self) -> Vec<String>;
    /// Go `SysVar.IsNoop`.
    fn is_noop(&self, name: &str) -> bool;
    /// Go `infoschema.SysVarHiddenForSem(sctx, v.Name)` for the dumping
    /// session.
    fn hidden_for_sem(&self, name: &str) -> bool;
    /// Go `vardef.EnableNoopVariables.Load()`.
    fn enable_noop_variables(&self) -> bool;
}

/// Go `dumpVariables`' record set: the `variables.toml` key/value pairs.
/// Noop variables are skipped unless noop variables are enabled, SEM-hidden
/// variables are skipped, and the rest take the session-or-global value.
///
/// # Errors
/// Whatever the value read reports; Go aborts the whole file.
pub fn build_variables_records(
    source: &dyn VariablesDumpSource,
    session_vars: &PlanReplayerSessionVars,
) -> Result<std::collections::BTreeMap<String, String>, String> {
    let mut records = std::collections::BTreeMap::new();
    for name in source.variable_names() {
        if source.is_noop(&name) && !source.enable_noop_variables() {
            continue;
        }
        if source.hidden_for_sem(&name) {
            continue;
        }
        records.insert(name.clone(), session_vars.get_session_or_global_system_var(&name)?);
    }
    Ok(records)
}

#[cfg(test)]
pub(super) mod variables_dump_tests {
    use super::*;

    pub(super) struct FakeVars {
        pub(super) names: Vec<String>,
        pub(super) noop: HashSet<String>,
        pub(super) hidden: HashSet<String>,
        pub(super) enable_noop: bool,
    }

    impl VariablesDumpSource for FakeVars {
        fn variable_names(&self) -> Vec<String> {
            self.names.clone()
        }
        fn is_noop(&self, name: &str) -> bool {
            self.noop.contains(name)
        }
        fn hidden_for_sem(&self, name: &str) -> bool {
            self.hidden.contains(name)
        }
        fn enable_noop_variables(&self) -> bool {
            self.enable_noop
        }
    }

    /// Go `dumpVariables`: noop variables drop unless noop variables are
    /// enabled, SEM-hidden variables always drop, and the rest carry the
    /// session-or-global value.
    #[test]
    fn variables_records_apply_the_filters() {
        let session_vars = PlanReplayerSessionVars {
            current_db: String::new(),
            values: [
                ("windowing_use_high_precision".to_owned(), Ok("ON".to_owned())),
                ("tidb_enable_noop_func".to_owned(), Ok("OFF".to_owned())),
                ("hidden_one".to_owned(), Ok("x".to_owned())),
            ]
            .into_iter()
            .collect(),
        };
        let mut vars = FakeVars {
            names: session_vars.values.keys().cloned().collect(),
            noop: HashSet::from(["tidb_enable_noop_func".to_owned()]),
            hidden: HashSet::from(["hidden_one".to_owned()]),
            enable_noop: false,
        };
        let records = build_variables_records(&vars, &session_vars).unwrap();
        assert!(!records.contains_key("tidb_enable_noop_func"));
        assert!(!records.contains_key("hidden_one"));
        assert_eq!(
            records
                .get("windowing_use_high_precision")
                .map(String::as_str),
            Some("ON")
        );
        vars.enable_noop = true;
        let records = build_variables_records(&vars, &session_vars).unwrap();
        assert_eq!(records.get("tidb_enable_noop_func").map(String::as_str), Some("OFF"));
        // A registered variable the session cannot read fails the file.
        vars.names.push("unread".to_owned());
        assert!(build_variables_records(&vars, &session_vars).is_err());
    }
}

/// Go `PlanReplayerPresignExpire`: a plan replayer presigned download URL
/// stays valid for one hour.
pub const PLAN_REPLAYER_PRESIGN_EXPIRE: Duration = Duration::from_secs(60 * 60);

/// Go `getPresignedURL`'s storage probe: presign one dump file under the
/// replayer directory for the expire window.
pub trait PresignSource {
    /// Go `extstore.GetGlobalExtStorage(ctx)` reporting no configured
    /// storage: captures and dumps then keep an empty URL.
    fn has_global_storage(&self) -> bool;
    /// Go `storage.PresignFile(ctx, path, expire)`.
    ///
    /// # Errors
    /// Whatever the external storage reports.
    fn presign_file(&self, path: &str, expire: Duration) -> Result<String, String>;
}

/// Go `setTaskPresignedURL`: captures keep no URL; a failed presign only
/// logs (dropped here) and leaves the URL empty.
pub fn set_task_presigned_url(presign: &dyn PresignSource, task: &mut PlanReplayerDumpTask) {
    if task.is_capture {
        return;
    }
    if !presign.has_global_storage() {
        return;
    }
    let path = format!(
        "{}/{}",
        tidb_replayer::PLAN_REPLAYER_DIR_NAME,
        task.file_name.clone().unwrap_or_default()
    );
    if let Ok(url) = presign.presign_file(&path, PLAN_REPLAYER_PRESIGN_EXPIRE) {
        task.presigned_url = Some(url);
    }
}

/// Go `generateRecords`: presign first (captures skip it), then one status
/// record per executed statement with the file name as the token.
pub fn generate_status_records(
    presign: &dyn PresignSource,
    task: &mut PlanReplayerDumpTask,
    exec_stmts: &[String],
) -> Vec<PlanReplayerStatusRecord> {
    set_task_presigned_url(presign, task);
    let mut records = Vec::new();
    for exec_stmt in exec_stmts {
        records.push(PlanReplayerStatusRecord {
            sql_digest: task.key.sql_digest.clone(),
            plan_digest: task.key.plan_digest.clone(),
            origin_sql: exec_stmt.clone(),
            token: task.file_name.clone().unwrap_or_default(),
            failed_reason: String::new(),
        });
    }
    records
}

#[cfg(test)]
mod presign_tests {
    use super::*;
    use std::cell::RefCell;

    struct FakePresign {
        storage: bool,
        urls: RefCell<Vec<String>>,
        paths: RefCell<Vec<String>>,
    }

    impl PresignSource for FakePresign {
        fn has_global_storage(&self) -> bool {
            self.storage
        }
        fn presign_file(&self, path: &str, expire: Duration) -> Result<String, String> {
            assert_eq!(expire, PLAN_REPLAYER_PRESIGN_EXPIRE);
            self.paths.borrow_mut().push(path.to_owned());
            let url = format!("https://presigned/{path}");
            self.urls.borrow_mut().push(url.clone());
            Ok(url)
        }
    }

    /// Go `setTaskPresignedURL` + `generateRecords`: captures skip the
    /// presign; non-captures presign under the replayer dir and get one
    /// status record per statement with the file name as the token.
    #[test]
    fn presign_and_records_follow_go_order() {
        let presign = FakePresign {
            storage: true,
            urls: RefCell::new(Vec::new()),
            paths: RefCell::new(Vec::new()),
        };
        let mut capture = PlanReplayerDumpTask {
            is_capture: true,
            file_name: Some("capture_normal_replayer_x.zip".to_owned()),
            key: PlanReplayerTaskKey { sql_digest: "sdig".to_owned(), plan_digest: String::new() },
            ..PlanReplayerDumpTask::default()
        };
        assert!(
            generate_status_records(&presign, &mut capture, &["select 1".to_owned()],).is_empty()
                == false
        );
        // Capture: no presign attempted for it.
        assert!(capture.presigned_url.is_none());

        let mut dump = PlanReplayerDumpTask {
            is_capture: false,
            file_name: Some("replayer_y.zip".to_owned()),
            key: PlanReplayerTaskKey { sql_digest: "sdig".to_owned(), plan_digest: String::new() },
            ..PlanReplayerDumpTask::default()
        };
        let records = generate_status_records(
            &presign,
            &mut dump,
            &["select 1".to_owned(), "select 2".to_owned()],
        );
        // The dump was presigned under the replayer dir.
        assert!(dump.presigned_url.is_some());
        assert_eq!(2, records.len());
        for record in &records {
            assert_eq!("sdig", record.sql_digest);
            assert_eq!("replayer_y.zip", record.token);
            assert_eq!("sdig", record.sql_digest);
        }
    }
}

/// Go `dumpTiFlashReplica`'s probe: the table's TiFlash replica count, or
/// `None` when the table is missing (logged + skipped) or has no replica
/// configured.
pub trait TiFlashReplicaSource {
    /// The TiFlash replica count of `db`.`table`, if it has one.
    fn tiflash_replica_count(&self, db: &str, table: &str) -> Option<u64>;
}

/// Go `dumpTiFlashReplica`'s file body: one `db\ttable\tcount` line per
/// pair that has a replica configured.
#[must_use]
pub fn build_tiflash_replica_file(
    source: &dyn TiFlashReplicaSource,
    pairs: &BTreeSet<TableNamePair>,
) -> String {
    let mut out = String::new();
    for pair in pairs {
        if let Some(count) = source.tiflash_replica_count(&pair.db_name, &pair.table_name) {
            out.push_str(&format!(
                "{}\t{}\t{}\n",
                pair.db_name, pair.table_name, count
            ));
        }
    }
    out
}

/// Go `dumpSchemaMeta`'s file body: `db.table;` per non-view table.
#[must_use]
pub fn build_schema_meta_file(tables: &BTreeSet<TableNamePair>) -> String {
    let mut out = String::new();
    for table in tables {
        out.push_str(&format!("{}.{};", table.db_name, table.table_name));
    }
    out
}

#[cfg(test)]
mod tiflash_replica_tests {
    use super::*;
    use std::collections::HashMap;

    struct FakeReplica {
        counts: HashMap<(String, String), u64>,
    }

    impl TiFlashReplicaSource for FakeReplica {
        fn tiflash_replica_count(&self, db: &str, table: &str) -> Option<u64> {
            self.counts.get(&(db.to_owned(), table.to_owned())).copied()
        }
    }

    /// Go `dumpTiFlashReplica`: only pairs with a configured replica produce
    /// a `db\ttable\tcount` line, in sorted pair order.
    #[test]
    fn tiflash_replica_file_lists_configured_pairs() {
        let mut counts = HashMap::new();
        counts.insert(("db1".to_owned(), "t1".to_owned()), 1_u64);
        counts.insert(("db2".to_owned(), "t2".to_owned()), 2_u64);
        let source = FakeReplica { counts };
        let mut pairs = BTreeSet::new();
        pairs.insert(TableNamePair {
            db_name: "db1".to_owned(),
            table_name: "t1".to_owned(),
            is_view: false,
        });
        pairs.insert(TableNamePair {
            db_name: "db2".to_owned(),
            table_name: "t2".to_owned(),
            is_view: false,
        });
        pairs.insert(TableNamePair {
            db_name: "db3".to_owned(),
            table_name: "t4".to_owned(),
            is_view: false,
        });
        let text = build_tiflash_replica_file(&source, &pairs);
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(2, lines.len());
        assert_eq!("db1\tt1\t1", lines[0]);
        assert_eq!("db2\tt2\t2", lines[1]);
    }

    /// Go `dumpSchemaMeta`: `db.table;` per non-view table, in sorted order.
    #[test]
    fn schema_meta_file_lists_tables_with_semicolons() {
        let mut tables = BTreeSet::new();
        tables.insert(TableNamePair {
            db_name: "db1".to_owned(),
            table_name: "t2".to_owned(),
            is_view: false,
        });
        tables.insert(TableNamePair {
            db_name: "db1".to_owned(),
            table_name: "t1".to_owned(),
            is_view: false,
        });
        let text = build_schema_meta_file(&tables);
        assert_eq!("db1.t1;db1.t2;", text);
    }
}

/// The stats-provider probes the two stats file bodies use.
pub trait StatsDumpSource {
    /// The table's in-memory stats sections (`dumpStatsMemStatus`):
    /// `[INDEX]` lines then `[COLUMN]` lines, `None` when the table has no
    /// in-memory stats.
    ///
    /// # Errors
    /// The `TableByName` failure Go aborts the whole file with.
    fn stats_mem_sections(
        &self,
        db: &str,
        table: &str,
    ) -> Result<Option<(Vec<String>, Vec<String>)>, PlanReplayerError>;

    /// Go `getStatsForTable`: the table's stats JSON.
    ///
    /// # Errors
    /// Whatever the stats provider reports.
    fn stats_json_for_table(&self, db: &str, table: &str) -> Result<String, PlanReplayerError>;
}

/// Go `dumpStatsMemStatus`: one `statsMem/<db>.<table>.txt` per non-view
/// table, `[INDEX]` lines then `[COLUMN]` lines.
pub fn dump_stats_mem_status(
    source: &dyn StatsDumpSource,
    pairs: &BTreeSet<TableNamePair>,
    zw: &mut dyn DumpArchiveWriter,
) -> Result<(), PlanReplayerError> {
    for pair in pairs {
        if pair.is_view {
            continue;
        }
        let Some((index_lines, column_lines)) =
            source.stats_mem_sections(&pair.db_name, &pair.table_name)?
        else {
            continue;
        };
        let mut body = String::from("[INDEX]\n");
        for line in &index_lines {
            body.push_str(line);
            body.push('\n');
        }
        body.push_str("[COLUMN]\n");
        for line in &column_lines {
            body.push_str(line);
            body.push('\n');
        }
        zw.create_file(
            &format!("statsMem/{}.{}.txt", pair.db_name, pair.table_name),
            body.as_bytes(),
        )?;
    }
    Ok(())
}

/// Go `dumpStats`: one `stats/<db>.<table>.json` per non-view table.
pub fn dump_stats(
    source: &dyn StatsDumpSource,
    pairs: &BTreeSet<TableNamePair>,
    zw: &mut dyn DumpArchiveWriter,
) -> Result<(), PlanReplayerError> {
    for pair in pairs {
        if pair.is_view {
            continue;
        }
        let json = source.stats_json_for_table(&pair.db_name, &pair.table_name)?;
        zw.create_file(&format!("stats/{}.{}.json", pair.db_name, pair.table_name), json.as_bytes())?;
    }
    Ok(())
}

#[cfg(test)]
mod stats_dump_tests {
    use super::*;
    use std::collections::HashMap;

    struct FakeStats {
        json: HashMap<(String, String), String>,
        mem: HashMap<(String, String), (Vec<String>, Vec<String>)>,
    }

    impl StatsDumpSource for FakeStats {
        fn stats_mem_sections(
            &self,
            db: &str,
            table: &str,
        ) -> Result<Option<(Vec<String>, Vec<String>)>, PlanReplayerError> {
            Ok(self.mem.get(&(db.to_owned(), table.to_owned())).cloned())
        }
        fn stats_json_for_table(&self, db: &str, table: &str) -> Result<String, PlanReplayerError> {
            match self.json.get(&(db.to_owned(), table.to_owned())) {
                Some(json) => Ok(json.clone()),
                None => Err(PlanReplayerError::Other(format!(
                    "no stats for {db}.{table}"
                ))),
            }
        }
    }

    struct Collecting {
        files: std::collections::BTreeMap<String, Vec<u8>>,
    }

    impl DumpArchiveWriter for Collecting {
        fn create_file(&mut self, name: &str, contents: &[u8]) -> Result<(), PlanReplayerError> {
            self.files.insert(name.to_owned(), contents.to_vec());
            Ok(())
        }
    }

    /// Go `dumpStats`: one JSON file per non-view table.
    #[test]
    fn dump_stats_writes_json_files() {
        let mut json = HashMap::new();
        json.insert(("db1".to_owned(), "t1".to_owned()), "{\"t1\":1}".to_owned());
        json.insert(("db2".to_owned(), "t2".to_owned()), "{\"t2\":2}".to_owned());
        let source = FakeStats {
            json,
            mem: HashMap::new(),
        };
        let mut pairs = BTreeSet::new();
        pairs.insert(TableNamePair {
            db_name: "db1".to_owned(),
            table_name: "t1".to_owned(),
            is_view: false,
        });
        pairs.insert(TableNamePair {
            db_name: "db2".to_owned(),
            table_name: "t2".to_owned(),
            is_view: true,
        });
        let mut writer = Collecting {
            files: std::collections::BTreeMap::new(),
        };
        dump_stats(&source, &pairs, &mut writer).unwrap();
        // db2.t2 is a view in this fixture: views produce no JSON file.
        assert!(writer.files.contains_key("stats/db1.t1.json"));
        assert!(!writer.files.contains_key("stats/db2.t2.json"));
    }

    /// Go `dumpStatsMemStatus`: one `statsMem/<db>.<table>.txt` per
    /// non-view table with the `[INDEX]`/`[COLUMN]` sections.
    #[test]
    fn dump_stats_mem_status_writes_sectioned_files() {
        let mut mem = HashMap::new();
        mem.insert(
            ("db1".to_owned(), "t1".to_owned()),
            (
                vec!["idx_a=analyzed".to_owned()],
                vec!["col_b=allEvicted".to_owned()],
            ),
        );
        let mut source = FakeStats {
            json: HashMap::new(),
            mem,
        };
        source
            .mem
            .insert(("db1".to_owned(), "skip_view".to_owned()), (vec![], vec![]));
        // A view pair must be skipped entirely.
        let mut pairs = BTreeSet::new();
        pairs.insert(TableNamePair {
            db_name: "db1".to_owned(),
            table_name: "t1".to_owned(),
            is_view: false,
        });
        pairs.insert(TableNamePair {
            db_name: "db1".to_owned(),
            table_name: "v9".to_owned(),
            is_view: true,
        });
        let mut writer = Collecting {
            files: std::collections::BTreeMap::new(),
        };
        dump_stats_mem_status(&source, &pairs, &mut writer).unwrap();
        assert!(writer.files.contains_key("statsMem/db1.t1.txt"));
        let body = writer.files.get("statsMem/db1.t1.txt").unwrap();
        let text = std::str::from_utf8(body).unwrap();
        assert!(text.starts_with("[INDEX]\n"));
        assert!(text.contains("idx_a=analyzed"));
        assert!(text.contains("[COLUMN]\n"));
        assert!(text.contains("col_b=allEvicted"));
        source.mem.remove(&("db1".to_owned(), "t1".to_owned()));
    }
}

/// The seams `DumpPlanReplayerInfo` needs, gathered once (Go reaches them
/// through `sessionctx`, `Domain` and the info schema).
pub struct DumpSeams<'a> {
    /// Go `sctx.GetSQLExecutor()`: the dumping session's own statements.
    pub sql: &'a dyn PlanReplayerSessionContext,
    /// The schema source the dump reads table definitions from.
    pub extract_schema: &'a dyn ExtractSchemaSource,
    /// Parses views to find the tables they read.
    pub view_parser: &'a dyn ExtractViewParser,
    /// Go `DumpStatsToJSON`: the tables' statistics.
    pub stats: &'a dyn StatsDumpSource,
    /// The in-memory statistics, dumped with `historical_stats` off.
    pub mem_stats: &'a dyn StatsDumpSource,
    /// The tables' TiFlash replicas.
    pub tiflash: &'a dyn TiFlashReplicaSource,
    /// Presigns the dump file's download URL.
    pub presign: &'a dyn PresignSource,
    /// The registry and the dumping session's SEM view `dumpVariables`
    /// filters on.
    pub variables: &'a dyn VariablesDumpSource,
}

/// The observable outcome of one dump: the status records the caller
/// inserts, plus the error Go would have returned (the defer stamps every
/// record's `failed_reason` with it).
pub struct DumpOutcome {
    /// The status records to insert.
    pub records: Vec<PlanReplayerStatusRecord>,
    /// The error the dump returned.
    pub error: Option<PlanReplayerError>,
}

/// A flat `map[string]string` as Go's `toml.NewEncoder(...).Encode(map)`
/// renders it: alphabetically sorted `key = "value"` lines.
#[must_use]
pub fn flat_toml(records: &std::collections::BTreeMap<String, String>) -> String {
    let mut out = String::new();
    for (key, value) in records {
        out.push_str(&toml_maybe_quoted_key(key));
        out.push_str(" = ");
        out.push_str(&toml_quoted(value));
        out.push('\n');
    }
    out
}

/// BurntSushi/toml `Key.maybeQuoted`: a bare key stays bare.
fn toml_maybe_quoted_key(key: &str) -> String {
    if key.is_empty() {
        return "\"\"".to_owned();
    }
    if key.chars().all(|r| r.is_ascii_alphanumeric() || r == '_' || r == '-') {
        return key.to_owned();
    }
    toml_quoted(key)
}

/// BurntSushi/toml `Encoder.writeQuoted`: `"` + `dblQuotedReplacer` + `"`.
fn toml_quoted(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\u{c}' => out.push_str("\\f"),
            '\r' => out.push_str("\\r"),
            '\u{0}'..='\u{1f}' | '\u{7f}' => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// Go `sessionctx.Context` as the dump drives the dumping session: its
/// `GetSQLExecutor()` and `GetSessionVars().InPlanReplayer`.
pub trait PlanReplayerSessionContext {
    /// Go `GetSQLExecutor()`.
    fn get_sql_executor(&self) -> &dyn SqlExecutor;

    /// Go `GetRestrictedSQLExecutor()`, which the extract worker reads
    /// statement summaries through.
    fn get_restricted_sql_executor(&self) -> &dyn RestrictedSqlExecutor;

    /// Go `SessionVars.InPlanReplayer`, set around `dumpExplain`.
    fn set_in_plan_replayer(&self, in_plan_replayer: bool);
}

/// Go `ctx.GetSQLExecutor().Execute(context.Background(), sql)` followed by
/// `resultSetToStringSlice(ctx, recordSets[0], emptyAsNil)`.
///
/// # Errors
/// The statement's error, or the drain's.
pub fn execute_to_string_slice(
    sctx: &dyn PlanReplayerSessionContext,
    sql: &str,
    empty_as_nil: bool,
) -> Result<Vec<Vec<String>>, PlanReplayerError> {
    let ctx = tidb_sqlexec::BackgroundContext;
    let mut record_sets = sctx.get_sql_executor().execute(&ctx, sql).map_err(sql_exec_error)?;
    if record_sets.is_empty() {
        return Err(PlanReplayerError::Other(
            "runtime error: index out of range [0] with length 0".to_owned(),
        ));
    }
    result_set_to_string_slice(&ctx, record_sets.swap_remove(0).as_mut(), empty_as_nil)
}

/// Go `resultSetToStringSlice`: the drained rows (`getRows`) as Go
/// `Datum.ToString` prints them, NULL as `<nil>`, and so is an empty value
/// when `empty_as_nil`.
///
/// # Errors
/// The drain's or the close's error, or a value `ToString` refuses.
pub fn result_set_to_string_slice(
    ctx: &dyn tidb_sqlexec::ExecutionContext,
    rs: &mut dyn tidb_sqlexec::RecordSet,
    empty_as_nil: bool,
) -> Result<Vec<Vec<String>>, PlanReplayerError> {
    let rows = tidb_sqlexec::drain_record_set(ctx, rs, 1024).map_err(sql_exec_error)?;
    rs.close().map_err(sql_exec_error)?;
    rows.into_iter()
        .map(|row| {
            row.into_iter()
                .map(|datum| match datum {
                    Datum::Null => Ok("<nil>".to_owned()),
                    datum => {
                        let text = datum
                            .sql_string()
                            .map_err(|error| PlanReplayerError::Other(error.to_string()))?;
                        Ok(if text.is_empty() && empty_as_nil { "<nil>".to_owned() } else { text })
                    }
                })
                .collect()
        })
        .collect()
}

/// Tab-joined lines, each ending in a newline (Go `fmt.Fprintf(bf,
/// "%s\n", strings.Join(row, "\t"))`).
fn tab_lines(rows: &[Vec<String>]) -> String {
    rows.iter().map(|row| format!("{}\n", row.join("\t"))).collect()
}

/// Go `getShowCreateTable`: `show create table` of the pair into its view or
/// schema file, behind `create database if not exists`/`use`.
fn get_show_create_table(
    pair: &TableNamePair,
    zw: &mut dyn DumpArchiveWriter,
    sql: &dyn PlanReplayerSessionContext,
) -> Result<(), PlanReplayerError> {
    let rows = execute_to_string_slice(
        sql,
        &format!("show create table `{}`.`{}`", pair.db_name, pair.table_name),
        false,
    )?;
    let (file, width, what) = if pair.is_view {
        (format!("view/{}.{}.view.txt", pair.db_name, pair.table_name), 4, "view")
    } else {
        (format!("schema/{}.{}.schema.txt", pair.db_name, pair.table_name), 2, "table")
    };
    let Some(row) = rows.first().filter(|row| row.len() == width) else {
        // Go creates the file before it checks the row.
        zw.create_file(&file, b"")?;
        return Err(PlanReplayerError::Other(format!(
            "plan replayer: get create {what} {}.{} failed",
            pair.db_name, pair.table_name
        )));
    };
    let body = format!(
        "create database if not exists `{0}`; use `{0}`;{1}",
        pair.db_name, row[1]
    );
    zw.create_file(&file, body.as_bytes())
}

/// Go `dumpSchemas`: every pair's `SHOW CREATE`, then the schema meta of
/// the non-view tables.
pub(crate) fn dump_schemas(
    pairs: &BTreeSet<TableNamePair>,
    zw: &mut dyn DumpArchiveWriter,
    sql: &dyn PlanReplayerSessionContext,
) -> Result<(), PlanReplayerError> {
    let mut tables = BTreeSet::new();
    for pair in pairs {
        get_show_create_table(pair, zw, sql)?;
        if !pair.is_view {
            tables.insert(pair.clone());
        }
    }
    zw.create_file(
        &format!("schema/{}", dump_file::PLAN_REPLAYER_SCHEMA_META_FILE),
        build_schema_meta_file(&tables).as_bytes(),
    )
}

/// Go `dumpGlobalBindings`.
pub(crate) fn dump_global_bindings(
    sql: &dyn PlanReplayerSessionContext,
    zw: &mut dyn DumpArchiveWriter,
) -> Result<(), PlanReplayerError> {
    let global_bindings = execute_to_string_slice(sql, "show global bindings", false)?;
    zw.create_file(dump_file::PLAN_REPLAYER_GLOBAL_BINDING_FILE, tab_lines(&global_bindings).as_bytes())
}

/// Go `dumpExplain`: `explain [analyze]` of each statement, all in
/// `explain.txt` (separated by `<--------->`) for one statement, else one
/// `explain/explain<i>.txt` each. Go never collects a debug trace here.
fn dump_explain(
    sql: &dyn PlanReplayerSessionContext,
    zw: &mut dyn DumpArchiveWriter,
    is_analyze: bool,
    sqls: &[String],
    empty_as_nil: bool,
) -> Result<(), PlanReplayerError> {
    sql.set_in_plan_replayer(true);
    let result = (|| {
        let use_separate_files = sqls.len() > 1;
        let mut single = String::new();
        for (index, statement) in sqls.iter().enumerate() {
            let text = if is_analyze {
                format!("explain analyze {statement}")
            } else {
                format!("explain {statement}")
            };
            let rows = execute_to_string_slice(sql, &text, empty_as_nil)?;
            if use_separate_files {
                zw.create_file(&format!("explain/explain{index}.txt"), tab_lines(&rows).as_bytes())?;
            } else {
                single.push_str(&tab_lines(&rows));
                if index + 1 < sqls.len() {
                    single.push_str("<--------->\n");
                }
            }
        }
        if !use_separate_files && !sqls.is_empty() {
            zw.create_file("explain.txt", single.as_bytes())?;
        }
        Ok(())
    })();
    sql.set_in_plan_replayer(false);
    result
}

/// Go `DumpPlanReplayerInfo`: every dump file in Go's order, the presigned
/// URL, and the status records -- stamped with the error when the dump
/// fails, which the caller inserts (Go's deferred `insertPlanReplayerStatus`).
#[allow(clippy::too_many_lines)]
pub fn dump_plan_replayer_info(
    seams: &DumpSeams<'_>,
    task: &mut PlanReplayerDumpTask,
    zw: &mut dyn DumpArchiveWriter,
) -> DumpOutcome {
    let exec_stmts = task.exec_stmts.clone();
    let exec_stmts = exec_stmts.as_slice();
    let mut records = Vec::new();
    let mut err_msgs: Vec<String> = Vec::new();
    let result = (|| -> Result<(), PlanReplayerError> {
        // Dump SQLMeta
        zw.create_file(
            dump_file::PLAN_REPLAYER_SQL_META_FILE,
            flat_toml(&build_sql_meta_records(task)).as_bytes(),
        )?;
        // Dump config
        zw.create_file(
            dump_file::PLAN_REPLAYER_CONFIG_FILE,
            build_config_toml().unwrap_or_default().as_bytes(),
        )?;
        // Dump meta
        zw.create_file(dump_file::PLAN_REPLAYER_META_FILE, build_meta_txt().as_bytes())?;
        // Retrieve all tables
        let mut extractor = TableNameExtractor {
            schema: seams.extract_schema,
            parser: seams.view_parser,
            cur_db: task.session_vars.current_db.clone(),
            names: BTreeSet::new(),
            cte_names: HashSet::new(),
            err: None,
        };
        let invalid = |e: &dyn std::fmt::Display| {
            PlanReplayerError::Other(format!("plan replayer: invalid SQL text, err: {e}"))
        };
        for statement in exec_stmts {
            let mut stmt = seams.view_parser.parse(statement).map_err(|e| invalid(&e))?;
            stmt.accept(&mut extractor);
        }
        let pairs = extractor.get_tables_and_views().map_err(|e| invalid(&e))?;
        // Dump Schema and View
        dump_schemas(&pairs, zw, seams.sql)?;
        // Dump tables tiflash replicas
        zw.create_file(
            dump_file::PLAN_REPLAYER_TIFLASH_REPLICAS_FILE,
            build_tiflash_replica_file(seams.tiflash, &pairs).as_bytes(),
        )?;
        // Dump stats
        dump_stats(seams.stats, &pairs, zw)?;
        dump_stats_mem_status(seams.mem_stats, &pairs, zw)?;
        // Dump variables
        let variables = build_variables_records(seams.variables, &task.session_vars).map_err(PlanReplayerError::Other)?;
        zw.create_file(dump_file::PLAN_REPLAYER_VARIABLES_FILE, flat_toml(&variables).as_bytes())?;
        // Dump sql
        dump_sqls(exec_stmts, zw)?;
        // Dump session bindings
        let session_bindings = if task.session_bindings.is_empty() {
            execute_to_string_slice(seams.sql, "show bindings", true)?
        } else {
            task.session_bindings.clone()
        };
        zw.create_file(
            dump_file::PLAN_REPLAYER_SESSION_BINDING_FILE,
            tab_lines(&session_bindings).as_bytes(),
        )?;
        // Dump global bindings
        dump_global_bindings(seams.sql, zw)?;
        if task.encoded_plan.is_empty() {
            // Go `dumpPlanReplayerExplain`: an explain failure is reported in
            // the error file, not as the dump's error.
            set_task_presigned_url(seams.presign, task);
            for statement in exec_stmts {
                records.push(PlanReplayerStatusRecord {
                    origin_sql: statement.clone(),
                    token: task.file_name.clone().unwrap_or_default(),
                    ..PlanReplayerStatusRecord::default()
                });
            }
            if let Err(error) = dump_explain(seams.sql, zw, task.analyze, exec_stmts, false) {
                err_msgs.push(error.to_string());
            }
        } else {
            records = generate_status_records(seams.presign, task, exec_stmts);
            let rows = execute_to_string_slice(
                seams.sql,
                &format!("select tidb_decode_plan('{}')", task.encoded_plan),
                false,
            )?;
            zw.create_file("explain/sql.txt", tab_lines(&rows).as_bytes())?;
        }
        // Go `dumpDebugTrace`: no trace still writes one empty file.
        zw.create_file("debug_trace/debug_trace0.json", b"")?;
        if !err_msgs.is_empty() {
            let body: String = err_msgs.iter().map(|msg| format!("{msg}\n")).collect();
            zw.create_file(dump_file::PLAN_REPLAYER_ERROR_MESSAGE_FILE, body.as_bytes())?;
        }
        Ok(())
    })();
    // Go's deferred result counter, one per dump attempt.
    match result {
        Ok(()) => {
            domain_metrics::plan_replayer_dump_task_success().inc();
            DumpOutcome { records, error: None }
        }
        Err(error) => {
            domain_metrics::plan_replayer_dump_task_failed().inc();
            for record in &mut records {
                record.failed_reason = error.to_string();
            }
            DumpOutcome { records, error: Some(error) }
        }
    }
}

#[cfg(test)]
mod dump_assembly_tests {
    use super::table_name_extractor_tests::RealParser;
    use super::*;

    struct EmptySchema;

    impl ExtractSchemaSource for EmptySchema {
        fn table_exists(&self, _db: &str, _table: &str) -> bool {
            true
        }
        fn is_view(&self, _db: &str, _table: &str) -> bool {
            false
        }
        fn view_select_stmt(&self, _db: &str, _table: &str) -> Option<String> {
            None
        }
        fn foreign_keys(&self, _db: &str, _table: &str) -> Vec<(String, String)> {
            Vec::new()
        }
    }

    struct EmptyStats;

    impl StatsDumpSource for EmptyStats {
        fn stats_mem_sections(
            &self,
            _db: &str,
            _table: &str,
        ) -> Result<Option<(Vec<String>, Vec<String>)>, PlanReplayerError> {
            Ok(None)
        }
        fn stats_json_for_table(&self, db: &str, table: &str) -> Result<String, PlanReplayerError> {
            Ok(format!("json-for-{db}.{table}"))
        }
    }

    struct NoReplica;

    impl TiFlashReplicaSource for NoReplica {
        fn tiflash_replica_count(&self, _db: &str, _table: &str) -> Option<u64> {
            None
        }
    }

    struct NoPresign;

    impl PresignSource for NoPresign {
        fn has_global_storage(&self) -> bool {
            false
        }
        fn presign_file(&self, _path: &str, _expire: Duration) -> Result<String, String> {
            Err("no storage".to_owned())
        }
    }

    /// A session answering Go's dump statements from fixed rows, keeping
    /// what it ran.
    #[derive(Default)]
    struct ScriptedSql {
        ran: tidb_goruntime::sync::Mutex<Vec<String>>,
        in_plan_replayer: tidb_goruntime::sync::Mutex<Vec<bool>>,
    }

    impl PlanReplayerSessionContext for ScriptedSql {
        fn get_sql_executor(&self) -> &dyn SqlExecutor {
            self
        }
        fn get_restricted_sql_executor(&self) -> &dyn RestrictedSqlExecutor {
            unimplemented!("the dump runs no restricted SQL")
        }
        fn set_in_plan_replayer(&self, in_plan_replayer: bool) {
            self.in_plan_replayer.lock().unwrap().push(in_plan_replayer);
        }
    }

    impl SqlExecutor for ScriptedSql {
        fn execute(
            &self,
            _context: &dyn tidb_sqlexec::ExecutionContext,
            sql: &str,
        ) -> tidb_sqlexec::Result<Vec<Box<dyn tidb_sqlexec::RecordSet>>> {
            self.ran.lock().unwrap().push(sql.to_owned());
            let text = |value: &str| Datum::new_string_datum(value);
            let rows = match sql {
                "show create table `db1`.`t1`" => vec![vec![text("t1"), text("CREATE TABLE `t1` (`a` int)")]],
                "show bindings" => vec![vec![text("select ?"), text(""), Datum::Null]],
                "show global bindings" => Vec::new(),
                "explain select * from db1.t1" => vec![vec![text("TableReader_5"), text("10000.00")]],
                other => return Err(format!("unexpected {other}").into()),
            };
            let width = rows.first().map_or(1, Vec::len);
            let field = tidb_model::GoShared::new(tidb_resolve::ResultField {
                column: Some(tidb_model::GoShared::new(tidb_model::ColumnInfo {
                    field_type: tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::VarString),
                    ..tidb_model::ColumnInfo::default()
                })),
                ..tidb_resolve::ResultField::default()
            });
            Ok(vec![Box::new(tidb_sqlexec::SimpleRecordSet::new(
                std::iter::repeat_n(field, width).collect(),
                rows,
                8,
            )) as Box<dyn tidb_sqlexec::RecordSet>])
        }

        fn execute_internal(
            &self,
            _context: &dyn tidb_sqlexec::ExecutionContext,
            _sql: &str,
            _arguments: &[SqlArg<'_>],
        ) -> tidb_sqlexec::Result<Option<Box<dyn tidb_sqlexec::RecordSet>>> {
            unreachable!("the dump runs Execute")
        }

        fn execute_stmt(
            &self,
            _context: &dyn tidb_sqlexec::ExecutionContext,
            _statement: &Stmt,
        ) -> tidb_sqlexec::Result<Option<Box<dyn tidb_sqlexec::RecordSet>>> {
            unreachable!("the dump runs Execute")
        }
    }

    struct Collecting {
        files: std::collections::BTreeMap<String, Vec<u8>>,
        order: Vec<String>,
    }

    impl DumpArchiveWriter for Collecting {
        fn create_file(&mut self, name: &str, contents: &[u8]) -> Result<(), PlanReplayerError> {
            self.files.insert(name.to_owned(), contents.to_vec());
            self.order.push(name.to_owned());
            Ok(())
        }
    }

    fn text_of(writer: &Collecting, name: &str) -> String {
        String::from_utf8(writer.files[name].clone()).unwrap()
    }

    #[test]
    fn dump_plan_replayer_info_assembles_the_archive() {
        let empty_schema = EmptySchema;
        let view_parser = RealParser;
        let stats = EmptyStats;
        let mem_stats = EmptyStats;
        let tiflash = NoReplica;
        let session_vars = PlanReplayerSessionVars {
            current_db: "db1".to_owned(),
            values: [("sql_mode".to_owned(), Ok("STRICT".to_owned()))].into_iter().collect(),
        };
        let registry = super::variables_dump_tests::FakeVars {
            names: vec!["sql_mode".to_owned()],
            noop: HashSet::new(),
            hidden: HashSet::new(),
            enable_noop: false,
        };
        let presign = NoPresign;
        let sql = ScriptedSql::default();
        let seams = DumpSeams {
            sql: &sql,
            extract_schema: &empty_schema,
            view_parser: &view_parser,
            stats: &stats,
            mem_stats: &mem_stats,
            tiflash: &tiflash,
            presign: &presign,
            variables: &registry,
        };
        let mut task = PlanReplayerDumpTask {
            key: PlanReplayerTaskKey { sql_digest: "sdig".to_owned(), plan_digest: String::new() },
            session_vars: session_vars.clone(),
            exec_stmts: vec!["select * from db1.t1".to_owned()],
            ..PlanReplayerDumpTask::default()
        };
        let mut writer = Collecting {
            files: std::collections::BTreeMap::new(),
            order: Vec::new(),
        };
        let success = domain_metrics::plan_replayer_dump_task_success().get();
        let outcome = dump_plan_replayer_info(&seams, &mut task, &mut writer);
        assert!(outcome.error.is_none(), "{:?}", outcome.error);
        assert_eq!(domain_metrics::plan_replayer_dump_task_success().get(), success + 1.0);
        assert_eq!(1, outcome.records.len());
        assert_eq!(outcome.records[0].origin_sql, "select * from db1.t1");
        // Go's files, in Go's order of creation.
        assert_eq!(
            writer.order,
            [
                "sql_meta.toml",
                "config.toml",
                "meta.txt",
                "schema/db1.t1.schema.txt",
                "schema/schema_meta.txt",
                "table_tiflash_replica.txt",
                "stats/db1.t1.json",
                "variables.toml",
                "sql/sql0.sql",
                "session_bindings.sql",
                "global_bindings.sql",
                "explain.txt",
                "debug_trace/debug_trace0.json",
            ]
        );
        assert_eq!(
            text_of(&writer, "schema/db1.t1.schema.txt"),
            "create database if not exists `db1`; use `db1`;CREATE TABLE `t1` (`a` int)"
        );
        assert_eq!(text_of(&writer, "schema/schema_meta.txt"), "db1.t1;");
        // The task's captured variables, not the dumping session's.
        assert_eq!(text_of(&writer, "variables.toml"), "sql_mode = \"STRICT\"\n");
        // `show bindings` turns an empty value into `<nil>` too.
        assert_eq!(text_of(&writer, "session_bindings.sql"), "select ?\t<nil>\t<nil>\n");
        assert_eq!(text_of(&writer, "explain.txt"), "TableReader_5\t10000.00\n");
        assert_eq!(*sql.in_plan_replayer.lock().unwrap(), [true, false]);

        // An explain failure goes to the error file; the dump still succeeds.
        let mut writer = Collecting { files: std::collections::BTreeMap::new(), order: Vec::new() };
        let mut task = PlanReplayerDumpTask {
            analyze: true,
            session_vars: session_vars.clone(),
            exec_stmts: vec!["select * from db1.t1".to_owned()],
            ..PlanReplayerDumpTask::default()
        };
        let outcome = dump_plan_replayer_info(&seams, &mut task, &mut writer);
        assert!(outcome.error.is_none());
        assert_eq!(text_of(&writer, "errors.txt"), "unexpected explain analyze select * from db1.t1\n");

        // A failed `SHOW CREATE` is the dump's error, stamped on no record.
        let mut writer = Collecting { files: std::collections::BTreeMap::new(), order: Vec::new() };
        let mut task = PlanReplayerDumpTask {
            session_vars: PlanReplayerSessionVars { current_db: "db2".to_owned(), ..session_vars },
            exec_stmts: vec!["select * from t9".to_owned()],
            ..PlanReplayerDumpTask::default()
        };
        let failed = domain_metrics::plan_replayer_dump_task_failed().get();
        let outcome = dump_plan_replayer_info(&seams, &mut task, &mut writer);
        assert_eq!(outcome.error.unwrap().to_string(), "unexpected show create table `db2`.`t9`");
        assert_eq!(domain_metrics::plan_replayer_dump_task_failed().get(), failed + 1.0);
        assert!(outcome.records.is_empty());
    }
}

#[cfg(test)]
mod flat_toml_tests {
    use super::flat_toml;

    /// BurntSushi/toml's `Encode(map[string]string)`: sorted keys, quoted
    /// values escaped by `dblQuotedReplacer`, keys bare unless they need
    /// quoting, so `LoadConfigForPlanReplayerLoad` decodes them back.
    #[test]
    fn flat_toml_escapes_like_gos_encoder() {
        let records = [
            ("ft_boolean_syntax", "+ -><()~*:\"\"&|"),
            ("a.b", "x"),
            ("path", "C:\\tmp\n\t\r\u{1}\u{7f}é"),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect();
        let text = flat_toml(&records);
        assert_eq!(
            text,
            "\"a.b\" = \"x\"\nft_boolean_syntax = \"+ -><()~*:\\\"\\\"&|\"\npath = \"C:\\\\tmp\\n\\t\\r\\u0001\\u007fé\"\n"
        );
        let decoded: std::collections::BTreeMap<String, String> = toml::from_str(&text).unwrap();
        assert_eq!(decoded, records);
    }
}
