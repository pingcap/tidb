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

//! Go `daemon.go`: background maintenance the DXF owner runs during one
//! ownership term.

use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock, RwLock};
use std::time::Duration;

use tidb_gocontext::Context;

use crate::TaskManager;

/// Go `Daemon`: runs background maintenance during one DXF ownership term.
/// `run` must keep running until `ctx` is cancelled and return promptly
/// afterward. Implementations must tolerate overlap with the previous
/// owner's in-flight work.
pub trait Daemon: Send {
    /// Go `Run`.
    fn run(&mut self, ctx: &Context);
}

/// Go `kv.Storage` as the daemons read it (Go `DaemonParam.Store`).
pub trait DaemonStore: Send + Sync {
    /// Go `GetKeyspace`.
    fn get_keyspace(&self) -> String;
    /// Go `GetCodec().GetKeyspaceID()`.
    fn keyspace_id(&self) -> u32;
    /// Go `store.(kv.StorageWithPD)` with a non-nil `GetPDClient()`;
    /// `None` for a store without one.
    fn pd_client(&self) -> Option<Arc<dyn DaemonPdClient>>;
}

/// The PD client calls the daemons make.
pub trait DaemonPdClient: Send + Sync {
    /// Go `LoadKeyspace(ctx, name).GetId()`.
    ///
    /// # Errors
    /// PD's error.
    fn load_keyspace_id(&self, ctx: &Context, name: &str) -> Result<u32, String>;
    /// Go `GetGCStatesClient(keyspaceID).SetGCBarrier(ctx, id, ts, ttl)`.
    ///
    /// # Errors
    /// PD's error.
    fn set_gc_barrier(
        &self,
        ctx: &Context,
        keyspace_id: u32,
        barrier_id: &str,
        barrier_ts: u64,
        ttl: Duration,
    ) -> Result<(), String>;
}

/// Go `DaemonParam`: supplies dependencies without exposing the scheduler
/// manager.
#[derive(Clone)]
pub struct DaemonParam {
    /// Go `Store`.
    pub store: Option<Arc<dyn DaemonStore>>,
    /// Go `TaskManager`.
    pub task_manager: Option<Arc<dyn TaskManager>>,
    /// Go `Logger`.
    pub logger: tidb_logutil::Logger,
}

/// Go `DaemonFactory`: creates a new daemon for each ownership term; `None`
/// disables the daemon for this deployment.
pub type DaemonFactory = Arc<dyn Fn(DaemonParam) -> Option<Box<dyn Daemon>> + Send + Sync>;

/// Go `daemonFactories`, with what this package's `init`s register.
pub(crate) static DAEMON_FACTORIES: LazyLock<RwLock<BTreeMap<String, DaemonFactory>>> =
    LazyLock::new(|| {
        let mut factories: BTreeMap<String, DaemonFactory> = BTreeMap::new();
        // Go `orphan_data_daemon.go`'s `init`.
        factories.insert(
            "orphan-data-cleaner".to_owned(),
            Arc::new(crate::orphan_data_daemon::new_orphan_data_daemon),
        );
        RwLock::new(factories)
    });

/// Go `RegisterDaemon`: registers scheduler-side background maintenance at
/// startup.
pub fn register_daemon(name: &str, factory: DaemonFactory) {
    DAEMON_FACTORIES
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(name.to_owned(), factory);
}

/// Go `getDaemonFactories`: a copy of the registered factories.
pub(crate) fn get_daemon_factories() -> BTreeMap<String, DaemonFactory> {
    DAEMON_FACTORIES
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

/// Go `RunPeriodic`: invokes `f` immediately and then on every interval
/// tick until `ctx` is cancelled.
pub fn run_periodic(ctx: &Context, interval: Duration, mut f: impl FnMut(&Context)) {
    f(ctx);
    let ticker = crossbeam_channel::tick(interval);
    let done = ctx.done();
    loop {
        crossbeam_channel::select! {
            recv(done) -> _ => return,
            recv(ticker) -> _ => f(ctx),
        }
    }
}
