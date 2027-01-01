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

//! The journal and the job scheduler must both receive each DDL election.

use std::sync::{mpsc, Arc};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use super::new_ddl;

/// The domain has not supplied its syncer yet. Observe the journal worker's
/// first request for it without connecting to PD or changing process settings.
struct WaitingPool(mpsc::Sender<ThreadId>);

impl tidb_ddl_build::session_pool::DdlSessionPool for WaitingPool {
    fn keyspace_id(&self) -> u32 {
        u32::MAX
    }

    fn info_syncer(&self) -> Option<Arc<tidb_domain_infosync::info_syncer::InfoSyncer>> {
        let worker = thread::current();
        if worker.name() == Some("ddl-pd-reconciler") {
            let _ = self.0.send(worker.id());
        }
        None
    }

    fn system_session(&self) -> Box<dyn tidb_ddl_build::session_context::DdlSessionContext> {
        panic!("no session is bound")
    }

    fn restricted_sql_executor(&self) -> Arc<dyn tidb_sqlexec::RestrictedSqlExecutor> {
        panic!("no session is bound")
    }
}

#[test]
fn ddl_start_keeps_the_pd_journal_listener_on_each_election() {
    let (started, requests) = mpsc::channel();
    let ddl = new_ddl(Arc::new(WaitingPool(started)));
    let timeout = Duration::from_secs(10);
    let scheduled = || ddl.scheduler.worker.lock().unwrap().is_some();
    let elected = |previous| {
        tidb_goruntime::testify::eventually(|| ddl.owner.is_owner(), timeout, Duration::from_millis(10));
        let deadline = Instant::now() + timeout;
        while !scheduled() {
            assert!(Instant::now() < deadline, "the owner starts its job scheduler");
            tidb_goruntime::proc::sleep(Duration::from_millis(10));
        }
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let id = requests.recv_timeout(remaining).expect("the owner starts its PD journal reconciler");
            // A request from the previous term may already be queued.
            if Some(id) != previous {
                return id;
            }
        }
    };

    ddl.start(crate::StartMode::Normal, true).unwrap();
    let first = elected(None);
    ddl.owner.campaign_cancel();
    assert!(!ddl.owner.is_owner());
    assert!(!scheduled());
    ddl.owner.campaign_owner(&[]).unwrap();
    elected(Some(first));
}
