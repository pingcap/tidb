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

//! The parts of Go `pkg/domain/plan_replayer.go` the executor names: the
//! dump task it builds and the archive's file names. The handle, its workers
//! and the dump itself are `tidb_domain_core::domain::plan_replayer` and
//! `plan_replayer_dump`.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tidb_replayer::PlanReplayerTaskKey;
use tidb_terror::MysqlError;
use tikv_client::trace::TraceContext;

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

/// Go `PlanReplayerPresignExpire` is how long a plan replayer presigned
/// download URL stays valid.
pub const PLAN_REPLAYER_PRESIGN_EXPIRE: Duration = Duration::from_secs(60 * 60);

/// Go `PlanReplayerDumpTask` wrap the params for plan replayer dump.
#[derive(Default)]
pub struct PlanReplayerDumpTask {
    /// Go's embedded `replayer.PlanReplayerTaskKey`.
    pub key: PlanReplayerTaskKey,
    // tmp variables stored during the query
    /// Go `EncodedPlan`.
    pub encoded_plan: String,
    // variables used to dump the plan
    /// Go `StartTS`.
    pub start_ts: u64,
    /// Go `SessionBindings`, each as the fields `dumpSessionBindRecords`
    /// writes.
    pub session_bindings: Vec<Vec<String>>,
    /// Go `SessionVars`, read when the task is made.
    pub session_vars: PlanReplayerSessionVars,
    /// Go `ExecStmts`.
    pub exec_stmts: Vec<tidb_ast::Stmt>,
    /// Go `Analyze`.
    pub analyze: bool,
    /// Go `FileName`.
    pub file_name: String,
    /// Go `Zf`.
    pub zf: Option<Box<dyn tidb_replayer::WriteCloser + Send>>,
    /// Go `PresignedURL`: the presigned URL for downloading the dump file.
    pub presigned_url: String,
    /// Go `IsCapture` indicates whether the task is from capture.
    pub is_capture: bool,
    /// Go `IsContinuesCapture` indicates whether the task is from continues
    /// capture.
    pub is_continues_capture: bool,
}

/// What a dump reads of a `*variable.SessionVars` that belongs to another
/// session: its current database and every variable's session or global
/// value.
#[derive(Clone, Debug, Default)]
pub struct PlanReplayerSessionVars {
    /// Go `CurrentDB`.
    pub current_db: String,
    values: BTreeMap<&'static str, Result<String, String>>,
}

impl PlanReplayerSessionVars {
    /// `vars` as they are now.
    #[must_use]
    pub fn new(vars: &tidb_variable::SessionVars) -> Self {
        let value = |name| (name, vars.get_system(name).map_err(|error| error.to_string()));
        Self {
            current_db: vars.current_db.clone(),
            values: tidb_variable::sysvar::sys_vars().into_iter().map(|v| value(v.name)).collect(),
        }
    }

    /// Go `sessionVars.GetSessionOrGlobalSystemVar(ctx, name)`.
    ///
    /// # Errors
    /// The read's error, or an unknown variable.
    pub fn get_session_or_global_system_var(&self, name: &str) -> Result<String, String> {
        self.values.get(name).cloned().unwrap_or_else(|| Err(format!("unknown system variable '{name}'")))
    }
}

/// Go `kv.WithInternalSourceType(ctx, kv.InternalTxnStatsForegroundPriority)`.
#[must_use]
pub fn plan_replayer_ctx() -> TraceContext {
    tikv_client::util::with_internal_source_type(
        &TraceContext::new(),
        tidb_kv::INTERNAL_TXN_STATS_FOREGROUND_PRIORITY,
    )
}

/// The failure a SQL executor's error carries.
#[must_use]
pub fn exec_error(error: tidb_sqlexec::SqlExecError) -> MysqlError {
    MysqlError::of_cause(&*error)
}

/// How many collectors hold capture tasks: every user statement asks
/// whether there are any (Go `checkPlanReplayerCaptureTask`), and with none
/// it answers here instead of reaching its domain's collector.
pub static COLLECTORS_WITH_TASKS: AtomicUsize = AtomicUsize::new(0);

/// Whether any collector holds a plan replayer capture task.
#[must_use]
pub fn any_capture_tasks() -> bool {
    COLLECTORS_WITH_TASKS.load(Ordering::Acquire) != 0
}
