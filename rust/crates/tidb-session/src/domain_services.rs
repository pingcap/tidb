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

//! What Go's executors reach through the session's `Domain`
//! (`domain.GetDomain(sctx)`): the DDL owner that runs a job, the privilege
//! tables and their cache, the global variables and the statistics handle.
//! A cluster node
//! installs them on every session it opens; an in-process session has none,
//! its own catalog being the whole world.

use std::sync::Arc;

use tidb_stats_handle_analyze::Handle;

use crate::Session;

/// The domain's services one session's executors use.
#[derive(Clone)]
pub struct DomainServices {
    /// Go `domain.DDLExecutor()`.
    pub ddl: Arc<dyn tidb_ddl::Ddl>,
    /// Go `domain.GetDomain(sctx)`, for what the session reads off the
    /// domain itself (its plan replayer handle).
    pub domain: std::sync::Weak<tidb_domain_core::domain::Domain>,
}

impl Session {
    /// Installs the domain's services (a cluster node's
    /// `attach_connection`).
    pub fn install_domain_services(&mut self, services: DomainServices) {
        self.domain_services = Some(services);
    }

    /// The domain's services; `None` for an in-process session.
    #[must_use]
    pub fn domain_services(&self) -> Option<&DomainServices> {
        self.domain_services.as_ref()
    }

    /// Go `BindAnalyzeStatsHandle`: supplies a handle for one ANALYZE
    /// statement on a session without a domain. The answer is the handle
    /// bound before, which Go's restore function binds again.
    pub(crate) fn bind_analyze_stats_handle(&mut self, handle: Option<Arc<Handle>>) -> Option<Arc<Handle>> {
        std::mem::replace(&mut self.bound_analyze_stats_handle, handle)
    }

    /// Go `GetAnalyzeStatsHandle`: the stats handle that ANALYZE uses in the
    /// session: the one of the session's domain, or the one bound to the
    /// session when it has no domain.
    #[must_use]
    pub fn analyze_stats_handle(&self) -> Option<Arc<Handle>> {
        match self.domain_handle() {
            Some(domain) => Some(Arc::clone(domain.stats_handle().analyze_handle())),
            None => self.bound_analyze_stats_handle.clone(),
        }
    }
}
