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

//! Go `Domain.StartTTLJobManager`, `Domain.TTLJobManager` and the TTL half
//! of `Domain.Close`.
//!
//! Go's job manager holds a pooled session for its loop's whole life, and a
//! pooled session holds its domain, so the domain's `Drop` cannot be what
//! stops it: as Go's `Domain.Close` stops it explicitly, the
//! [`TtlJobManagerGuard`] the caller keeps stops it when dropped.

use std::sync::Arc;
use std::time::Duration;

use tidb_config::external_workload::{ExternalWorkloadRole, ROLE_MASTER, ROLE_TTL_TASK_WORKER};
use tidb_ttl_ttlworker::JobManager;

use super::Domain;

/// The TTL half of Go's `Domain.Close`: stops the job manager and waits for
/// it (10s in test, 30s otherwise) when dropped.
pub struct TtlJobManagerGuard {
    manager: Arc<JobManager>,
}

impl Drop for TtlJobManagerGuard {
    fn drop(&mut self) {
        tidb_logutil::bg_logger().info("stopping ttlJobManager", &[]);
        self.manager.stop();
        let timeout = if tidb_intest::in_test() {
            Duration::from_secs(10)
        } else {
            Duration::from_secs(30)
        };
        match self
            .manager
            .wait_stopped(&tidb_ttl_client::Context::background(), timeout)
        {
            Ok(()) => tidb_logutil::bg_logger().info("ttlJobManager exited.", &[]),
            Err(error) => tidb_logutil::bg_logger().warn(
                "fail to wait until the ttl job manager stop",
                &[tidb_log::Field::string("error", error.to_string())],
            ),
        }
    }
}

impl Domain {
    /// Go `StartTTLJobManager`: `ttlworker.NewJobManager(do.ddl.GetID(),
    /// do.advancedSysSessionPool, do.store, do.etcdClient,
    /// do.ddl.OwnerManager().IsOwner)`, started. A second call keeps the
    /// first manager and returns no guard.
    pub fn start_ttl_job_manager(self: &Arc<Self>) -> Option<TtlJobManagerGuard> {
        let mut skip = false;
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/domain/skipStartTTLJobManager", |_| skip = true);
        if skip {
            return None;
        }
        if self.ttl_job_manager.get().is_some() {
            return None;
        }
        let ext_workload = tidb_extworkload::get_manager_from_store();
        let role = ttl_external_workload_role(ext_workload.as_deref());
        if !should_start_ttl_job_manager(ext_workload.as_deref(), role.as_ref()) {
            let role = role.map(|role| tidb_log::Field::string("role", role.0));
            tidb_logutil::bg_logger().info("don't run ttl job manager", role.as_slice());
            return None;
        }
        let id = self.ddl_id();
        let ddl = Arc::clone(&self.ddl);
        let pool: Arc<dyn tidb_syssession::Pool<dyn crate::sys_session::DomainSysSession>> =
            self.advanced_sys_session_pool();
        let manager = JobManager::new_with_external_workload_manager(
            &id,
            pool,
            self.region_store.clone(),
            self.etcd_client(),
            Box::new(move || ddl.is_owner()),
            ext_workload,
        );
        if self.ttl_job_manager.set(Arc::clone(&manager)).is_err() {
            return None;
        }
        manager.start();
        Some(TtlJobManagerGuard { manager })
    }

    /// Go `TTLJobManager()`, absent until started.
    pub fn ttl_job_manager(&self) -> Option<Arc<JobManager>> {
        self.ttl_job_manager.get().cloned()
    }
}

/// Go `Domain.ttlExternalWorkloadRole`: this node's role, `None` when no
/// external workload is configured.
fn ttl_external_workload_role(manager: Option<&dyn tidb_extworkload::Manager>) -> Option<ExternalWorkloadRole> {
    if let Some(manager) = manager {
        return Some(manager.role());
    }
    let cfg = tidb_config::config_tree::config::get_global_config().external_workload.clone();
    if !cfg.enable {
        return None;
    }
    if cfg.role.0.is_empty() {
        return Some(ExternalWorkloadRole(ROLE_MASTER.to_owned()));
    }
    Some(cfg.role)
}

/// Go `Domain.shouldStartTTLJobManager`.
///
/// Once external workload is configured, TTL jobs must run only on the
/// dedicated TTL task worker with a live controller manager. Falling back to
/// local TTL scheduling when controller coordination is unavailable can cause
/// split-brain ownership with externally assigned TTL tasks.
fn should_start_ttl_job_manager(
    manager: Option<&dyn tidb_extworkload::Manager>,
    role: Option<&ExternalWorkloadRole>,
) -> bool {
    role.is_none_or(|role| manager.is_some() && role.0 == ROLE_TTL_TASK_WORKER)
}
