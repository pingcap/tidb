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

//! Internal SQL ownership for HTTP GLOBAL settings and the peer coprocessor:
//! the pieces of the status port's handlers that run SQL on this node. The
//! status port itself is the server's.
use super::*;

/// The domain's settings and peer hooks that run on the session package's sessions.
pub trait DomainSessionSettings {
    /// Go `rpcServer.createSession`: a session on this node's store for
    /// each peer coprocessor request, holding no client connection.
    fn peer_session_builder(
        self: &Arc<Self>,
    ) -> Arc<dyn Fn() -> Result<Session, String> + Send + Sync>;

    /// Go `IsFromRemote` plans run on this instance alone: an internal
    /// session runs a received broadcast statement marked as from remote.
    fn broadcast_query_runner(
        self: &Arc<Self>,
    ) -> Arc<dyn Fn(&str) -> Result<(), String> + Send + Sync>;

    /// The HTTP status port's GLOBAL setter: a fixed handler name and a
    /// validated ON/OFF value become a `SET GLOBAL` on an internal session.
    fn http_global_setter(
        self: &Arc<Self>,
    ) -> Arc<dyn Fn(&str, &str) -> Result<(), String> + Send + Sync>;
}

/// Runs one statement on a session of the domain's pool, which does not take a
/// session back whose statement failed.
fn run_on_internal_session(domain: &Arc<Domain>, sql: &str, from_remote: bool) -> Result<(), String> {
    domain
        .advanced_sys_session_pool()
        .with_session(|lease| {
            lease.with_session_context(|context| {
                let result = cluster_stats_session(context)
                    .with_session(|session| {
                        session.session.from_remote = from_remote;
                        let result = (|| -> Result<(), String> {
                            let mut result = session.reborrow().execute(sql).map_err(|e| e.message)?;
                            let source = result.source();
                            source.finish().map_err(|e| e.to_string())?;
                            source.close().map_err(|e| e.to_string())
                        })();
                        session.session.from_remote = false;
                        Ok(result)
                    })
                    .map_err(|error| tidb_syssession::SysSessionError::new(error.to_string()))?;
                if result.is_err() {
                    lease.avoid_reuse();
                }
                Ok(result)
            })
        })
        .map_err(|e| e.to_string())?
}

fn running(domain: &std::sync::Weak<Domain>) -> Result<Arc<Domain>, String> {
    domain.upgrade().ok_or_else(|| "the node's domain is stopped".to_owned())
}

impl DomainSessionSettings for Domain {
    fn peer_session_builder(
        self: &Arc<Self>,
    ) -> Arc<dyn Fn() -> Result<Session, String> + Send + Sync> {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT_PEER_CONNECTION_ID: AtomicU64 = AtomicU64::new(3_u64 << 61);
        let domain = Arc::downgrade(self);
        Arc::new(move || {
            let domain = running(&domain)?;
            domain
                .open_storage_session(NEXT_PEER_CONNECTION_ID.fetch_add(1, Ordering::Relaxed))
                .map_err(|error| error.message)
        })
    }

    fn broadcast_query_runner(
        self: &Arc<Self>,
    ) -> Arc<dyn Fn(&str) -> Result<(), String> + Send + Sync> {
        let domain = Arc::downgrade(self);
        Arc::new(move |query: &str| {
            let domain = running(&domain)?;
            // Go `pbToBroadcastQuery` plans the statement with `IsFromRemote`,
            // so it runs here and is never broadcast again.
            run_on_internal_session(&domain, query, true)
        })
    }

    fn http_global_setter(
        self: &Arc<Self>,
    ) -> Arc<dyn Fn(&str, &str) -> Result<(), String> + Send + Sync> {
        let domain = Arc::downgrade(self);
        Arc::new(move |name: &str, value: &str| {
                // Only the fixed handler names and validated ON/OFF values enter SQL.
                if !matches!(
                    name,
                    "tidb_enable_async_commit" | "tidb_enable_1pc" | "tidb_enable_mutation_checker"
                ) || !matches!(value, "ON" | "OFF")
                {
                    return Err("invalid HTTP global setting".into());
                }
                let domain = running(&domain)?;
                run_on_internal_session(&domain, &format!("SET GLOBAL {name} = '{value}'"), false)
            })
    }
}
