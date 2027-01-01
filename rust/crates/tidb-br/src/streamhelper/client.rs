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


//! Go `streamhelper/client.go`: the log backup metadata in PD's etcd, the
//! parts TiDB reads and writes. Go pages prefix scans (`prefixScanner`);
//! the etcd client here reads a prefix in one range request.

use std::sync::Arc;

use prost::Message as _;
use tidb_pd_client::EtcdClient;
use tidb_proto::backup::StreamBackupTaskInfo;

use super::models::{pause, prefix_of_task, ranges_of, Range};
use super::prefix_scanner::scan_etcd_prefix;
use crate::errors::{self, Result};

/// Go `SeverityError`.
pub const SEVERITY_ERROR: &str = "ERROR";
/// Go `SeverityManual`.
pub const SEVERITY_MANUAL: &str = "MANUAL";

/// An etcd request that timed out or found no reachable member: Go's
/// `context.DeadlineExceeded` and `codes.Unavailable`, which the advancer's
/// metadata requests retry.
#[derive(Debug)]
pub struct RetryableMetaError(pub String);

impl std::fmt::Display for RetryableMetaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for RetryableMetaError {}

/// `e` as BR's error.
pub(super) fn etcd_error(e: tidb_pd_client::EtcdError) -> errors::Error {
    match &e {
        tidb_pd_client::EtcdError::Unreachable { code, .. }
            if ["timeout", "DeadlineExceeded", "Unavailable"].contains(&code.as_str()) =>
        {
            Arc::new(RetryableMetaError(e.to_string()))
        }
        _ => errors::errorf(e.to_string()),
    }
}

/// Go `PauseV2`: why and by whom a task was paused, stored as the pause
/// key's JSON value.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PauseV2 {
    /// Go `Severity`.
    pub severity: String,
    /// Go `OperatorHostName`.
    #[serde(rename = "operation_hostname")]
    pub operator_host_name: String,
    /// Go `OperatorPID`.
    #[serde(rename = "operation_pid")]
    pub operator_pid: i64,
    /// Go `OperationTime`: RFC 3339.
    pub operation_time: String,
    /// Go `PayloadType`.
    pub payload_type: String,
    /// Go `Payload`, base64 in JSON as Go's `[]byte`.
    #[serde(with = "tidb_goruntime::go_json::bytes")]
    pub payload: Vec<u8>,
}

use tidb_go_time_layout::now_rfc3339;

impl PauseV2 {
    /// Go `NewLocalPauseV2`.
    #[must_use]
    pub fn new_local() -> Self {
        Self {
            severity: SEVERITY_MANUAL.to_owned(),
            operator_host_name: tidb_goruntime::go_os::hostname().unwrap_or_else(|err| format!("[err: {err}]")),
            operator_pid: i64::from(std::process::id()),
            operation_time: now_rfc3339(),
            ..Default::default()
        }
    }

    /// Go `SetTextMessage`.
    pub fn set_text_message(&mut self, t: &str) {
        "text/plain;charset=UTF-8".clone_into(&mut self.payload_type);
        self.payload = t.as_bytes().to_vec();
    }
}

/// Go `PauseTaskOption`.
pub type PauseTaskOption = Box<dyn FnOnce(&mut PauseV2) + Send>;

/// Go `PauseWithMessage`.
pub fn pause_with_message(m: String) -> PauseTaskOption {
    Box::new(move |p| p.set_text_message(&m))
}

/// Go `PauseWithErrorSeverity`.
pub fn pause_with_error_severity() -> PauseTaskOption {
    Box::new(|p| SEVERITY_ERROR.clone_into(&mut p.severity))
}

/// Go `MetaDataClient`: the log backup metadata over PD's etcd.
#[derive(Clone)]
pub struct MetaDataClient {
    /// Go's embedded `*clientv3.Client`.
    pub client: Arc<EtcdClient>,
}

/// Go `Task`: a task read from the metadata, bound to its client.
#[derive(Clone)]
pub struct Task {
    cli: MetaDataClient,
    /// Go `Info`.
    pub info: StreamBackupTaskInfo,
}

impl MetaDataClient {
    /// Go `NewMetaDataClient`.
    #[must_use]
    pub fn new(client: Arc<EtcdClient>) -> Self {
        Self { client }
    }

    /// Go `PauseTask`.
    ///
    /// # Errors
    /// The write error.
    pub fn pause_task(&self, task_name: &str, opts: Vec<PauseTaskOption>) -> Result<()> {
        let mut p = PauseV2::new_local();
        for opt in opts {
            opt(&mut p);
        }
        let data = serde_json::to_vec(&p).map_err(|e| errors::errorf(e.to_string()))?;
        self.client
            .put(pause(task_name).as_bytes(), &data)
            .map_err(|e| errors::annotate(etcd_error(e), format!("failed to pause task {task_name}")))
    }

    /// Go `TaskByInfo`.
    #[must_use]
    pub fn task_by_info(&self, info: StreamBackupTaskInfo) -> Task {
        Task { cli: self.clone(), info }
    }

    /// Go `GetAllTasksWithRevision`.
    ///
    /// # Errors
    /// The read or decode error.
    pub fn get_all_tasks_with_revision(&self) -> Result<(Vec<Task>, i64)> {
        let (kvs, revision) = self.client.get_prefix_metadata_with_revision(prefix_of_task().as_bytes()).map_err(etcd_error)?;
        let tasks = kvs
            .into_iter()
            .map(|kv| {
                StreamBackupTaskInfo::decode(kv.value.as_slice())
                    .map(|info| self.task_by_info(info))
                    .map_err(|e| errors::errorf(e.to_string()))
            })
            .collect::<Result<_>>()?;
        Ok((tasks, revision))
    }

    /// Go `GetAllTasks`.
    ///
    /// # Errors
    /// The read or decode error.
    pub fn get_all_tasks(&self) -> Result<Vec<Task>> {
        self.get_all_tasks_with_revision().map(|(t, _)| t)
    }
}

impl Task {
    /// Go `Ranges`: the task's ranges from its range keys.
    ///
    /// # Errors
    /// The read error.
    pub fn ranges(&self) -> Result<Vec<Range>> {
        let prefix = ranges_of(&self.info.name);
        let kvs = scan_etcd_prefix(&self.cli.client, &prefix)
            .all_pages(64)
            .map_err(|e| errors::annotate(e, format!("failed to fetch ranges of task {}", self.info.name)))?;
        Ok(kvs
            .into_iter()
            .map(|(k, v)| Range { start_key: k[prefix.len()..].to_vec(), end_key: v })
            .collect())
    }
}
