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

//! Go `pkg/ddl/util/util.go`: the etcd paths DDL and the domain share, the
//! session TTL, and what every submitter of a job does to it. Go's other
//! functions in that package live with their callers' ports.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use tidb_model::{AdminCommandOperator, Job, JobState};
use tidb_terror::TerrorError;

mod etcd;
pub mod watcher;

pub use etcd::{log_put_kv_failed, put_kv_to_etcd, EtcdPut};

/// Go `OnExist`: what creating an object does on a name collision.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OnExist {
    /// Go `OnExistError`: throws an error on name collision.
    #[default]
    Error,
    /// Go `OnExistIgnore`: skips creating the new object.
    Ignore,
    /// Go `OnExistReplace`: replaces the old object by the new object. This
    /// is only supported by VIEWs at the moment; for other object types it
    /// is equivalent to `Error`.
    Replace,
}

impl OnExist {
    /// What a statement's IF NOT EXISTS asks for.
    #[must_use]
    pub fn if_not_exists(if_not_exists: bool) -> Self {
        if if_not_exists {
            Self::Ignore
        } else {
            Self::Error
        }
    }
}

/// Go `CreateTableConfig`: the configuration of `CreateTableWithInfo`
/// (Go's `WithOnExist` / `WithIDAllocated` options set its fields).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CreateTableConfig {
    /// Go `OnExist`.
    pub on_exist: OnExist,
    /// Go `IDAllocated`: the job has allocated all IDs for the tables it
    /// affects, so DDL does not allocate them again. Only BR uses it.
    pub id_allocated: bool,
}

/// Go `DDLOwnerKey`: the ddl owner path that is saved to etcd.
pub const DDL_OWNER_KEY: &str = "/tidb/ddl/fg/owner";
/// Go `DDLAllSchemaVersions`: the path on etcd that is used to store all
/// servers current schema versions.
pub const DDL_ALL_SCHEMA_VERSIONS: &str = "/tidb/ddl/all_schema_versions";
/// Go `DDLAllSchemaVersionsByJob`: the path on etcd that is used to store
/// all servers current schema versions, by job.
pub const DDL_ALL_SCHEMA_VERSIONS_BY_JOB: &str = "/tidb/ddl/all_schema_by_job_versions";
/// Go `DDLGlobalSchemaVersion`: the path on etcd that is used to store the
/// latest schema versions.
pub const DDL_GLOBAL_SCHEMA_VERSION: &str = "/tidb/ddl/global_schema_version";
/// Go `AddingDDLJobNotifyKey`: the key that notifies a new DDL job.
pub const ADDING_DDL_JOB_NOTIFY_KEY: &str = "/tidb/ddl/add_ddl_job_general";
/// Go `ServerGlobalState`: the path on etcd that is used to store the
/// server global state.
pub const SERVER_GLOBAL_STATE: &str = "/tidb/server/global_state";
/// Go `SessionTTL`: the etcd session's TTL in seconds.
pub const SESSION_TTL: i64 = 90;

/// Go `getRaftKvVersionSQL`.
const GET_RAFT_KV_VERSION_SQL: &str = "select `value` from information_schema.cluster_config where type = 'tikv' and `key` = 'storage.engine'";
/// Go `raftKv2`.
const RAFT_KV2: &str = "raft-kv2";

/// Go `IsRaftKv2`: whether raft-kv2 is enabled. All nodes should have the
/// same type of engine.
///
/// # Errors
///
/// The cluster's configuration cannot be read.
pub fn is_raft_kv2(
    context: &dyn tidb_sqlexec::ExecutionContext,
    executor: &dyn tidb_sqlexec::SqlExecutor,
) -> tidb_sqlexec::Result<bool> {
    if let Some(value) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/util/IsRaftKv2") {
        return Ok(value.as_bool().unwrap_or(false));
    }
    let rows = tidb_sqlexec::exec_sql(context, executor, GET_RAFT_KV_VERSION_SQL, &[])?;
    Ok(rows.first().is_some_and(|row| row[0].as_raw_bytes() == Some(RAFT_KV2.as_bytes())))
}

/// Go `emulatorGCEnable`: whether the delete-range emulator works off the
/// recorded ranges. The default is enabled; some unit tests stop it.
static EMULATOR_GC_ENABLE: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(1);

/// Go `EmulatorGCEnable`: enables emulator GC. It exports for testing.
pub fn emulator_gc_enable() {
    EMULATOR_GC_ENABLE.store(1, std::sync::atomic::Ordering::SeqCst);
}

/// Go `EmulatorGCDisable`: disables emulator GC. It exports for testing.
pub fn emulator_gc_disable() {
    EMULATOR_GC_ENABLE.store(0, std::sync::atomic::Ordering::SeqCst);
}

/// Go `IsEmulatorGCEnable`: whether emulator GC is enabled. It exports for
/// testing.
#[must_use]
pub fn is_emulator_gc_enable() -> bool {
    EMULATOR_GC_ENABLE.load(std::sync::atomic::Ordering::SeqCst) == 1
}

/// Go `HasSysDB`: whether the job involves a system-related database.
#[must_use]
pub fn has_sys_db(job: &Job) -> bool {
    job.get_involving_schema_info()
        .snapshot()
        .iter()
        .any(|info| tidb_metadef::is_system_related_db(&info.database.to_utf8_lossy_go()))
}

/// Go `PauseRunningJob`.
///
/// # Errors
///
/// `ErrPausedDDLJob` for a pausing or paused job, `ErrCannotPauseDDLJob`
/// for one that cannot pause in its state.
pub fn pause_running_job(job: &mut Job, by_who: AdminCommandOperator) -> Result<(), TerrorError> {
    if job.is_pausing() || job.is_paused() {
        return Err(tidb_dbterror::ERR_PAUSED_DDL_JOB.gen_with_stack_by_args(&[job.id.into()]));
    }
    if !job.is_pausable() {
        let message = format!(
            "state [{}] or schema state [{}]",
            job.state, job.schema_state
        );
        return Err(tidb_dbterror::ERR_CANNOT_PAUSE_DDL_JOB
            .gen_with_stack_by_args(&[job.id.into(), message.into()]));
    }
    job.state = JobState::PAUSING;
    job.admin_operator = by_who;
    Ok(())
}
