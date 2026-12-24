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

//! Go `Domain.initResourceGroupsController`: the node's PD resource-group
//! controller, started over the store's PD client and stopped before the
//! store closes.

use std::sync::Arc;
use std::time::Duration;

use tidb_store_driver_error::sql_query_error::SqlQueryError;

use crate::domain::real_tikv_node::RunConfiguredNodeError;

/// Go `runaway.MaxWaitDuration`: the longest a request waits for its
/// resource group's tokens.
const RESOURCE_GROUP_MAX_WAIT_DURATION: Duration = Duration::from_secs(30);

/// Go `Domain.initResourceGroupsController`: the node's resource-group
/// controller over the store's PD client (`rmclient.NewResourceGroupController`
/// with the server ID as its client ID and the opened store's codec keyspace
/// ID), started and installed as the store's resource-control interceptor
/// (`tikv.SetResourceControlInterceptor`); see
/// [`start_resource_groups_controller_over`].
pub fn init_resource_groups_controller(
    store: &tidb_kv::driver::tikv_store::TikvStore,
    server_id: u64,
) -> Result<
    Arc<tikv_client::pd_resource_group::controller::ResourceGroupsController>,
    RunConfiguredNodeError,
> {
    start_resource_groups_controller_over(store, server_id, store.store().pd_client())
}

/// [`init_resource_groups_controller`] over any store and resource-manager
/// provider: Go takes the provider from `store.GetPDClient()`, which for
/// unistore is its mock `pdClient`.
pub fn start_resource_groups_controller_over<PdC: tikv_client::PdClient>(
    store: &tidb_kv::driver::tikv_store::TikvStore<PdC>,
    server_id: u64,
    provider: Arc<dyn tikv_client::pd_resource_group::controller::ResourceGroupProvider>,
) -> Result<
    Arc<tikv_client::pd_resource_group::controller::ResourceGroupsController>,
    RunConfiguredNodeError,
> {
    use tikv_client::pd_resource_group::controller as rmclient;
    let keyspace_id = store.store().keyspace().context_keyspace_id();
    let mut options = vec![rmclient::with_max_wait_duration(
        RESOURCE_GROUP_MAX_WAIT_DURATION,
    )];
    let source = sql_cpu_source(store.get_keyspace(), keyspace_id)
        .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?;
    if let Some(source) = source {
        options.push(rmclient::with_sql_cpu_source(source));
    }
    let controller = store
        .block_on(rmclient::new_resource_group_controller(
            server_id,
            provider,
            None,
            keyspace_id.unwrap_or(tikv_client::tikv::NULLSPACE_ID),
            options,
        ))
        .map_err(|error| {
            RunConfiguredNodeError::Engine(SqlQueryError::unknown(error.to_string()))
        })?;
    {
        let _runtime = tidb_goruntime::proc::enter(store.runtime().handle());
        controller.start();
    }
    // Go `tikv.SetResourceControlInterceptor(control)` sets client-go's
    // process-wide `client.ResourceControlInterceptor`, which every store's
    // `interceptedClient.SendRequest` reads: Go TiDB serves one keyspace per
    // process. Here each keyspace's store carries its own controller, so
    // every transaction, snapshot and plan made from it is charged to its
    // keyspace's controller, whichever keyspace opened last.
    store.store().set_resource_control(Some(controller.clone()));
    if !tidb_keyspace::is_multi_keyspace_mode() {
        // A single-keyspace node keeps Go's process-wide interceptor too,
        // for a store opened elsewhere in the process.
        tikv_client::set_resource_control_interceptor(controller.clone());
        // Go `SetupTopProfiling(..., dom)` binds the domain as the
        // process's RU-version provider; its `GetRUVersion` asks this
        // controller. A multi-keyspace node has no one domain to bind:
        // statements read their own domain's ([`bind_resource_groups_controller`]).
        tidb_topsql_stmtstats::bind_ru_version_provider(Some(Arc::new(DomainRuVersion(
            Arc::clone(&controller),
        ))));
    }
    Ok(controller)
}

/// How the node feeds a keyspace's own SQL CPU to its resource-group
/// controller (not in Go, which reads the process CPU clock in
/// single-group-by-keyspace mode and has no SQL CPU otherwise), from the
/// `TIDB_SQL_CPU_RU` environment variable:
/// - `off`: Go's behaviour;
/// - `report`: the CPU the scheduler measured for the keyspace's goroutines
///   (`tidb_goruntime::tenant`) is reported as request units every state
///   update (a metric), and charged to no group: no group's consumption
///   changes, so PD sees the same RU and `sql_layer_cpu_time_ms` (0) as
///   with `off`.
///
/// Unset, a multi-keyspace node reports and a single-keyspace node is off.
/// Any other value (`enforce` included: charging is not implemented) is a
/// startup error ([`check_sql_cpu_ru_env`]).
pub const SQL_CPU_RU_ENV: &str = "TIDB_SQL_CPU_RU";

/// Whether [`SQL_CPU_RU_ENV`] asks to report, or the error a value other
/// than `off` or `report` is.
fn sql_cpu_ru_reports() -> Result<bool, String> {
    let value = std::env::var(SQL_CPU_RU_ENV).ok();
    match value.as_deref().map(str::trim) {
        None | Some("") => Ok(tidb_keyspace::is_multi_keyspace_mode()),
        Some("off") => Ok(false),
        Some("report") => Ok(true),
        Some(other) => Err(format!(
            "invalid {SQL_CPU_RU_ENV}={other:?}: expected \"off\" or \"report\" \
             (SQL CPU is reported as request units, never charged)"
        )),
    }
}

/// Checks [`SQL_CPU_RU_ENV`] at startup, before any keyspace opens.
pub fn check_sql_cpu_ru_env() -> Result<(), String> {
    sql_cpu_ru_reports().map(|_| ())
}

fn sql_cpu_source(
    keyspace: &str,
    keyspace_id: Option<u32>,
) -> Result<Option<tikv_client::pd_resource_group::controller::SqlCpuSource>, String> {
    use tidb_goruntime::tenant;
    if !sql_cpu_ru_reports()? {
        return Ok(None);
    }
    // A single-keyspace node tags no goroutine: its one tenant is the
    // untagged slot. A multi-keyspace keyspace the ledger has no slot for
    // (a full table, or no name) has no CPU of its own to report.
    let slot = if tidb_keyspace::is_multi_keyspace_mode() {
        match tenant::register(keyspace, keyspace_id) {
            tenant::UNTAGGED => return Ok(None),
            slot => slot,
        }
    } else {
        tenant::UNTAGGED
    };
    let from = tenant::cpu_ns(slot);
    Ok(Some(tikv_client::pd_resource_group::controller::SqlCpuSource::new(
        move || tenant::cpu_ns(slot).saturating_sub(from) as f64 / 1e6,
        move |_cpu_ms, ru| tenant::add_reported_ru(slot, ru),
    )))
}

/// Go `dom.ResourceGroupsController()` as `GetDistSQLCtx` reads it, and Go
/// `Domain.GetRUVersion`: binds `controller` to `domain`, whose statements
/// read it. Each keyspace's domain has its own, so a keyspace's statements
/// never take another keyspace's answer for a group of the same name, or
/// another keyspace's RU version, whichever started last, and closing one
/// keyspace's runtime leaves the others' bound.
pub fn bind_resource_groups_controller(
    domain: &tidb_domain_core::domain::Domain,
    controller: &Arc<tikv_client::pd_resource_group::controller::ResourceGroupsController>,
) {
    let runtime = Arc::clone(controller);
    domain.install_resource_group_runtime_state(Arc::new(move |name: &str| {
        runtime
            .get_resource_group_runtime_state(name)
            .map(|state| state.has_limited_burst)
    }));
    domain.install_ru_version_provider(Arc::new(DomainRuVersion(Arc::clone(controller))));
}

/// Go `Domain.GetRUVersion`: the resource-groups controller's RU version.
struct DomainRuVersion(Arc<tikv_client::pd_resource_group::controller::ResourceGroupsController>);

impl tidb_topsql_stmtstats::RuVersionProvider for DomainRuVersion {
    fn get_ru_version(&self) -> tidb_pd_client::rm_client::RuVersion {
        tidb_pd_client::rm_client::RuVersion(self.0.get_ru_version())
    }
}

/// Go `Domain.Close`'s controller teardown: the interceptor is removed and
/// the controller's loop stopped. Only this store's interceptor goes: the
/// other keyspaces of a multi-keyspace node keep theirs.
pub fn stop_resource_groups_controller<PdC: tikv_client::PdClient>(
    store: &tidb_kv::driver::tikv_store::TikvStore<PdC>,
    controller: &Arc<tikv_client::pd_resource_group::controller::ResourceGroupsController>,
) {
    store.store().set_resource_control(None);
    if !tidb_keyspace::is_multi_keyspace_mode() {
        tikv_client::unset_resource_control_interceptor();
        // Go `topsql.Close`: `BindRUVersionProvider(nil)`.
        tidb_topsql_stmtstats::bind_ru_version_provider(None);
    }
    // Go cancels the controller's context and logs nothing.
    let _ = store.block_on(controller.stop());
}

/// Go `runaway.NewRunawayManager(control, ...)`: the domain's runaway manager
/// over the started controller.
pub fn start_runaway_manager<PdC: tikv_client::PdClient>(
    domain: &Arc<tidb_domain_core::domain::Domain>,
    store: &tidb_kv::driver::tikv_store::TikvStore<PdC>,
    controller: &Arc<tikv_client::pd_resource_group::controller::ResourceGroupsController>,
) {
    domain.start_runaway_manager(Arc::new(RunawayResourceGroups {
        store: store.clone(),
        controller: Arc::clone(controller),
    }));
}

/// Go `*rmclient.ResourceGroupsController.GetResourceGroup`, blocking.
struct RunawayResourceGroups<PdC: tikv_client::PdClient> {
    store: tidb_kv::driver::tikv_store::TikvStore<PdC>,
    controller: Arc<tikv_client::pd_resource_group::controller::ResourceGroupsController>,
}

impl<PdC: tikv_client::PdClient> tidb_resourcegroup_runaway::ResourceGroupsController for RunawayResourceGroups<PdC> {
    fn get_resource_group(&self, name: &str) -> Result<Option<Arc<tidb_proto::resource_manager::ResourceGroup>>, String> {
        use futures::FutureExt as _;
        // Go's lookup is the controller's cache first, which resolves on the
        // first poll; only a miss waits for the resource manager.
        let cached = {
            let _runtime = tidb_goruntime::proc::enter(self.store.runtime().handle());
            self.controller.get_resource_group(name).now_or_never()
        };
        cached
            .unwrap_or_else(|| self.store.block_on(self.controller.get_resource_group(name)))
            .map(Some)
            .map_err(|error| error.to_string())
    }

    fn runaway_settings(
        &self,
        name: &str,
    ) -> Result<Option<Option<tidb_proto::resource_manager::RunawaySettings>>, String> {
        // Go `GetResourceGroup` answers from the controller's cache; only a
        // miss enters the runtime and waits for the resource manager.
        match self.controller.cached_resource_group(name, |group| group.runaway_settings.clone()) {
            Some(cached) => cached.map(Some).map_err(|error| error.to_string()),
            None => Ok(self.get_resource_group(name)?.map(|group| group.runaway_settings.clone())),
        }
    }

    fn get_config(&self) -> Arc<tikv_client::pd_resource_group::controller::RUConfig> {
        self.controller.get_config()
    }
}

#[cfg(test)]
#[path = "resource_groups_keyspace_test.rs"]
mod keyspace_tests;

