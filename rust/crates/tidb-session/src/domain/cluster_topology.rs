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

//! Go Domain.closestReplicaReadCheckLoop: immediate check, minute cadence, joined shutdown.

use std::sync::Arc;
use tidb_goruntime::chan as mpsc;
use tidb_goruntime::proc::JoinHandle;
use std::time::Duration;
use tidb_domain::cluster_topology::ClusterTopology;
use crate::GlobalSysvars;

/// Go `Domain.closestReplicaReadCheckLoop`: keeps `tidb_replica_read`'s
/// closest-replica check current with the cluster's zones.
pub struct ReplicaReadChecker {
    stop: mpsc::Sender<()>,
    worker: Option<JoinHandle<()>>,
}

impl ReplicaReadChecker {
    /// Starts the check over `topology`, publishing into `globals` every minute.
    pub fn start(
        topology: Arc<ClusterTopology>,
        globals: GlobalSysvars,
    ) -> std::io::Result<Self> {
        Self::start_with_interval(topology, globals, Duration::from_secs(60))
    }

    fn start_with_interval(
        topology: Arc<ClusterTopology>,
        globals: GlobalSysvars,
        interval: Duration,
    ) -> std::io::Result<Self> {
        let (stop, stopped) = mpsc::unbounded();
        let worker = tidb_goruntime::go::Builder::new()
            .name("closest-replica-read".into())
            .spawn(tidb_util::misc::logged_exit(tidb_logutil::bg_logger(), "closestReplicaReadCheckLoop exited.", move || loop {
                let setting = globals.get("tidb_replica_read").unwrap_or_default();
                if let Err(error) = topology.check_replica_read(&setting) {
                    tidb_logutil::bg_logger().warn(
                        "refresh replicaRead flag failed",
                        &[crate::domain::zap_error(error)],
                    );
                }
                match stopped.recv_timeout(interval) {
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                    _ => break,
                }
            }))?;
        Ok(Self {
            stop,
            worker: Some(worker),
        })
    }
}

impl Drop for ReplicaReadChecker {
    fn drop(&mut self) {
        let _ = self.stop.send(());
        if let Some(worker) = self.worker.take() {
            if let Err(payload) = worker.join() {
                tidb_util::misc::recover("domain", "closestReplicaReadCheckLoop", payload);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_domain::cluster_topology::{ClusterDiscovery, ClusterServer, ClusterStore};
    struct Discovery(mpsc::Sender<()>);
    impl ClusterDiscovery for Discovery {
        fn pd_servers(&self, _: &mut Vec<String>) -> Result<Vec<ClusterServer>, String> {
            unreachable!()
        }
        fn stores(&self) -> Result<Vec<ClusterStore>, String> {
            self.0.send(()).unwrap();
            Ok(Vec::new())
        }
        fn microservice_servers(
            &self,
            _: &str,
            _: &mut Vec<String>,
        ) -> Result<Vec<ClusterServer>, String> {
            unreachable!()
        }
    }
    #[test]
    fn domain_checker_reads_live_global_setting_and_joins() {
        // Sets `tidb_replica_read` off the leader, which Go's NextGen kernel refuses.
        if tidb_config_kerneltype::is_next_gen() {
            return;
        }
        let mut info = tidb_domain_serverinfo::serverinfo::ServerInfo::default();
        info.dynamic_info.labels.insert("zone".into(), "z1".into());
        let syncer = Arc::new(tidb_domain_serverinfo::serverinfo_syncer::Syncer::new(info, None));
        let (called, calls) = mpsc::unbounded();
        let topology = Arc::new(ClusterTopology::new(
            syncer,
            Some(Arc::new(Discovery(called))),
        ));
        let globals = GlobalSysvars::default();
        globals
            .set("tidb_replica_read", "closest-adaptive".into())
            .unwrap();
        let worker = ReplicaReadChecker::start_with_interval(
            topology.clone(),
            globals.clone(),
            Duration::from_millis(20),
        )
        .unwrap();
        calls.recv_timeout(Duration::from_secs(2)).unwrap();
        calls.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(!topology.adaptive_enabled());
        globals.set("tidb_replica_read", "leader".into()).unwrap();
        drop(worker);
        while calls.try_recv().is_ok() {}
        assert!(matches!(
            calls.recv_timeout(Duration::from_millis(60)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        assert!(!topology.adaptive_enabled());
    }
}
