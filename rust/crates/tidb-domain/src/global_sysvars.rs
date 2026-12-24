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

//! The node's `variable.GlobalVarAccessor`: what Go's session answers
//! through the domain (`session.GetGlobalSysVar` -> `Domain.GetGlobalVar`,
//! `SetGlobalSysVar` -> `mysql.global_variables` + `Domain.NotifyUpdateSysVarCache`),
//! plus the process-local INSTANCE tier Go keeps in `vardef` atomics.
//!
//! GLOBAL scope: [`GlobalSysvars`] is the shared, `Arc`-backed accessor
//! every session a factory opens is given -- over the domain's sysvar cache
//! ([`crate::sysvar_cache::SysVarCache`]), rebuilt from
//! `mysql.global_variables`. `SET GLOBAL x = v` writes the row and rebuilds
//! the cache; the setting session's own `@@x` is untouched (MySQL's rule: a
//! live session keeps whatever it already has). A brand new session copies
//! the cache's session view once, at connect
//! (`SessionVars::seed_from_globals`, Go `loadCommonGlobalVariablesIfNeeded`)
//! -- so a session opened AFTER the `SET GLOBAL` sees the new value as its
//! session default, while sessions already open do not. A `SkipInit`
//! variable is not copied: the session reads its GLOBAL value at first use
//! and keeps it.

use std::collections::HashMap;
use std::sync::Arc;
use tidb_goruntime::sync::{Mutex, RwLock};

use tidb_variable::sysvar::{alias_of, get_sys_var, SysVarDef, SCOPE_GLOBAL, SCOPE_INSTANCE};
use tidb_fixcontrol::OptimizerFixControl;
use tidb_variable::vars::{
    global_get_hook, validation_var_error,
    PdRegionPolicy, ResolvedGlobals,
};
use tidb_variable::VarError;

/// The node's global variable accessor every session of one
/// `tidb_variable::Session` factory holds a clone of: Go's `GlobalVarAccessor`
/// over the domain's `sysVarCache`, plus the process-local INSTANCE tier.
///
/// The GLOBAL tier is [`crate::sysvar_cache::SysVarCache`], rebuilt
/// from `mysql.global_variables` as Go's `rebuildSysVarCache` does:
/// `@@global.x` reads its global view (`Domain.GetGlobalVar`) and a new
/// session copies its session view (`Domain.GetSessionCache`). A cluster
/// node persists `SET GLOBAL` through its sysvar seam and rebuilds from the
/// cluster's table (`LoadSysVarCacheLoop` and the `/tidb/sysvars` etcd
/// notify).
#[derive(Clone, Debug)]
pub struct GlobalSysvars {
    /// Go `SysVar.SetGlobal` hooks other packages registered, by lowercase
    /// variable name.
    set_global_hooks: SetGlobalHooks,
    /// Go `SysVar.GetGlobal` hooks other packages registered, by lowercase
    /// variable name.
    get_global_hooks: GetGlobalHooks,
    /// Lock-free bitmap of registry indices that have a registered get_global hook.
    get_global_hook_bits: Arc<[std::sync::atomic::AtomicU64; 16]>,
    /// Set if a get_global hook was registered for a name outside the static registry.
    get_global_hook_unknown: Arc<std::sync::atomic::AtomicBool>,
    pd_region_policy: Arc<RwLock<Option<Arc<dyn PdRegionPolicy>>>>,
    /// Go `Domain.sysVarCache`: the global and session views every read and
    /// every new session is answered from. Shared by every clone.
    cache: Arc<crate::sysvar_cache::SysVarCache>,
    restricted_executor: RestrictedExecutor,
    /// The `mysql.global_variables` rows the cache was last rebuilt from (Go
    /// `fetchTableValues`). For a store-backed table (an in-process catalog,
    /// a cluster) every rebuild replaces them from the store's own table; for
    /// a cluster scratch copy and a storeless factory these rows ARE the
    /// table.
    table: Arc<Mutex<HashMap<String, String>>>,
    /// Go `variable.SetSysVar` at startup: a config-derived value replacing a
    /// GLOBAL variable's registry `Value`, which the cache serves for a
    /// variable with no row.
    startup: Arc<Mutex<HashMap<String, String>>>,
    /// Go `SysVar.IsInitedFromConfig`: the variables `setInstanceVar` gave
    /// a config value, which the cache keeps over any table row.
    inited_from_config: Arc<Mutex<std::collections::HashSet<String>>>,
    /// The INSTANCE tier: Go `vardef.ScopeInstance`. A per-node value, held
    /// beside the global one rather than in it because the two tiers differ
    /// in exactly one way that matters -- Go persists `ScopeGlobal` to
    /// `mysql.GLOBAL_VARIABLES` and holds `ScopeInstance` in this process's
    /// own memory (`SetInstanceSysVar` writes an `atomic` in `vardef`, never
    /// a row). Keeping them in one map would make [`Self::overrides`] offer
    /// a node-local value to the cluster writer as if it were cluster state.
    ///
    /// 28 entries have this scope alone; the six that carry
    /// `ScopeGlobal|ScopeInstance` live in `values`, matching Go's
    /// `setSysVariable`, which sends anything `IsGlobal` to
    /// `SetGlobalSysVar`.
    instances: Arc<Mutex<HashMap<String, String>>>,
    /// Ordered INSTANCE-only writes made against a cluster transaction's
    /// scratch table. Cluster rows never contain this tier, so the writer must
    /// replay these mutations into the live node only after the statement's
    /// durable GLOBAL half has committed.
    instance_mutations: Option<Arc<Mutex<Vec<InstanceMutation>>>>,
    /// Scratch registries validate cluster writes before commit. They must not
    /// publish process-wide runtime settings until [`Self::replace_from`]
    /// makes the committed state live.
    publishes_runtime_settings: bool,
    /// Go's SetGlobal hooks reach their packages only once the domain owns
    /// the sysvar cache (`initDomainSysVars`, then `LoadSysVarCacheLoop`'s
    /// first `rebuildSysVarCache`); the server's `setGlobalVars` runs before
    /// that and its `SetSysVar` only replaces registry values. Shared by
    /// every clone; see [`Self::before_domain`].
    domain_hooks: Arc<std::sync::atomic::AtomicBool>,
    /// The read-mostly image described on [`ResolvedGlobals`]. Writers swap it
    /// wholesale; readers clone the `Arc` under a read lock.
    resolved: Arc<RwLock<Arc<ResolvedGlobals>>>,
    /// Lock-free atomic mirror of the hot global flags published by
    /// `refresh_resolved` so statement hot paths never contend on `resolved`
    /// or `get_global_hooks`.
    atomic_settings: Arc<AtomicGlobalSettings>,
    /// Serializes rebuilds of `resolved`; see `refresh_resolved`.
    refresh_lock: Arc<Mutex<()>>,
    /// The values this table's `SetGlobal` hooks write the vardef global
    /// statics to (multi-keyspace design §6.3): the process statics, or the
    /// keyspace's own on a multi-keyspace node's other keyspaces.
    vardef: Arc<tidb_vardef::VardefSnapshot>,
    /// The store `tidb_external_ts` reads from for a keyspace that owns its
    /// vardef values (its domain installs it); a table over the process
    /// statics uses the process slot. Read-only: PD keeps one external
    /// timestamp per cluster, not per keyspace, so `tidb_external_ts` is a
    /// process variable (design §6.3) that only the configured keyspace
    /// writes. Shared by every clone.
    external_timestamp: Arc<std::sync::OnceLock<Arc<dyn tidb_variable::vars::ExternalTimestampProvider>>>,
}

#[derive(Debug)]
struct AtomicGlobalSettings {
    oom_action_is_log: std::sync::atomic::AtomicBool,
    tmp_storage_on_oom: std::sync::atomic::AtomicBool,
    check_mb4_value_in_utf8: std::sync::atomic::AtomicBool,
    enable_check_constraint: std::sync::atomic::AtomicBool,
    resource_control_enabled: std::sync::atomic::AtomicBool,
    resource_control_strict_mode: std::sync::atomic::AtomicBool,
    restricted_read_only: std::sync::atomic::AtomicBool,
    super_read_only: std::sync::atomic::AtomicBool,
    enable_instance_plan_cache: std::sync::atomic::AtomicBool,
    prepared_plan_cache_memory_monitor: std::sync::atomic::AtomicBool,
    /// `f64::to_bits` of the guard ratio.
    prepared_plan_cache_memory_guard_ratio: std::sync::atomic::AtomicU64,
    enable_noop_variables: std::sync::atomic::AtomicBool,
    query_log_max_len: std::sync::atomic::AtomicI32,
}

impl Default for AtomicGlobalSettings {
    fn default() -> Self {
        Self {
            oom_action_is_log: std::sync::atomic::AtomicBool::new(
                matches!(tidb_vardef::OomAction::default(), tidb_vardef::OomAction::Log),
            ),
            tmp_storage_on_oom: std::sync::atomic::AtomicBool::new(true),
            check_mb4_value_in_utf8: std::sync::atomic::AtomicBool::new(true),
            enable_check_constraint: std::sync::atomic::AtomicBool::new(false),
            resource_control_enabled: std::sync::atomic::AtomicBool::new(
                tidb_vardef::defaults::DEF_TIDB_ENABLE_RESOURCE_CONTROL,
            ),
            resource_control_strict_mode: std::sync::atomic::AtomicBool::new(
                tidb_vardef::defaults::DEF_TIDB_RESOURCE_CONTROL_STRICT_MODE,
            ),
            restricted_read_only: std::sync::atomic::AtomicBool::new(false),
            super_read_only: std::sync::atomic::AtomicBool::new(false),
            enable_instance_plan_cache: std::sync::atomic::AtomicBool::new(false),
            prepared_plan_cache_memory_monitor: std::sync::atomic::AtomicBool::new(true),
            prepared_plan_cache_memory_guard_ratio: std::sync::atomic::AtomicU64::new(
                tidb_vardef::defaults::DEF_TIDB_PREP_PLAN_CACHE_MEMORY_GUARD_RATIO.to_bits(),
            ),
            enable_noop_variables: std::sync::atomic::AtomicBool::new(
                tidb_vardef::defaults::DEF_TIDB_ENABLE_NOOP_VARIABLES,
            ),
            query_log_max_len: std::sync::atomic::AtomicI32::new(4096),
        }
    }
}

#[derive(Clone, Debug)]
enum InstanceMutation {
    Set(String, String),
    Reset(String),
}


/// Go `SetGlobal`: `TidbOptInt64(val, DefTiDBLowResolutionTSOUpdateInterval)`
/// milliseconds.
fn low_resolution_tso_update_interval(value: &str) -> std::time::Duration {
    let millis = tidb_variable::varsutil::tidb_opt_int64(
        value,
        tidb_vardef::defaults::DEF_TIDB_LOW_RESOLUTION_TSO_UPDATE_INTERVAL,
    );
    std::time::Duration::from_millis(u64::try_from(millis).unwrap_or_default())
}

// Go Domain converts fractional milliseconds to integer nanoseconds.
fn tso_batch_wait(value: &str) -> std::time::Duration {
    let milliseconds = tidb_variable::varsutil::parse_float(value).expect("validated TSO wait is numeric");
    std::time::Duration::from_nanos((milliseconds * 1_000_000.0) as u64)
}

/// Go `initDomainSysVars`'s `variable.SetPDClientDynamicOption` and
/// `variable.SetLowResolutionTSOUpdateInterval`: the PD client options'
/// `SetGlobal` reach this node's PD client through them (Go
/// `Domain.setPDClientDynamicOption`, which stores `vardef`'s value once the
/// client took it).
fn install_pd_client_dynamic_option(policy: Arc<RwLock<Option<Arc<dyn PdRegionPolicy>>>>) {
    use std::sync::atomic::Ordering::SeqCst;
    use tidb_vardef::tidb_vars::*;
    // Go `updatePDClient`: a store without a PD client takes no option.
    #[derive(Debug)]
    struct NoPdClient;
    impl PdRegionPolicy for NoPdClient {
        fn set_follower_handle(&self, _enabled: bool) {}
    }
    let current = move || -> Arc<dyn PdRegionPolicy> {
        policy
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .unwrap_or_else(|| Arc::new(NoPdClient))
    };
    let pd_for = current.clone();
    tidb_variable::domain_slots::set_pd_client_dynamic_option(Arc::new(move |name: &str, value: &str| {
        let pd = pd_for();
        let on = tidb_vardef::option_values::tidb_opt_on(value);
        match name {
            TIDB_TSO_CLIENT_BATCH_MAX_WAIT_TIME => {
                let millis = tidb_variable::varsutil::parse_float(value).map_err(VarError::unknown)?;
                pd.set_tso_batch_wait(tso_batch_wait(value));
                tidb_vardef::MAX_TSO_BATCH_WAIT_INTERVAL.store(millis.to_bits(), SeqCst);
            }
            TIDB_ENABLE_TSO_FOLLOWER_PROXY => {
                pd.set_tso_follower_proxy(on);
                tidb_vardef::ENABLE_TSO_FOLLOWER_PROXY.store(on, SeqCst);
            }
            // Note: EnableFollowerHandle is only used for region API now.
            PD_ENABLE_FOLLOWER_HANDLE_REGION => {
                pd.set_follower_handle(on);
                tidb_vardef::ENABLE_PD_FOLLOWER_HANDLE_REGION.store(on, SeqCst);
            }
            TIDB_TSO_CLIENT_RPC_MODE => {
                let concurrency = tidb_vardef::tidb_vars::tso_client_rpc_mode_to_concurrency(value);
                if concurrency == 0 {
                    return Err(tidb_terror::MysqlError::from_terror(
                        &tidb_variable::variable_errors::ERR_WRONG_VALUE_FOR_VAR
                            .gen_with_stack_by_args(&[name.into(), value.into()]),
                    ));
                }
                pd.set_tso_rpc_concurrency(concurrency);
            }
            TIDB_ENABLE_BATCH_QUERY_REGION => {
                pd.set_enable_router_client(on);
                tidb_vardef::ENABLE_BATCH_QUERY_REGION.store(on, SeqCst);
            }
            _ => {}
        }
        Ok(())
    }));
    tidb_variable::domain_slots::set_low_resolution_tso_update_interval_func(Arc::new(move |interval| {
        current().set_low_resolution_tso_update_interval(interval);
        Ok(())
    }));
}

/// Go `SysVar.SetGlobal` registered by a package outside the variable
/// registry (`variable.RegisterSysVar`): run with the stored GLOBAL value.
pub type SetGlobalHook = Arc<dyn Fn(&str) -> Result<(), String> + Send + Sync>;

#[derive(Clone, Default)]
struct SetGlobalHooks(Arc<RwLock<HashMap<String, SetGlobalHook>>>);

impl std::fmt::Debug for SetGlobalHooks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SetGlobalHooks")
    }
}

/// Go `SysVar.GetGlobal` registered from outside the registry: the global
/// value read from where the hook keeps it.
pub type GetGlobalHook = Arc<dyn Fn() -> String + Send + Sync>;

#[derive(Clone, Default)]
struct GetGlobalHooks(Arc<RwLock<HashMap<String, GetGlobalHook>>>);

impl std::fmt::Debug for GetGlobalHooks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("GetGlobalHooks")
    }
}

impl Default for GlobalSysvars {
    fn default() -> Self {
        tidb_variable::cloud_storage::install_validator(tidb_planner_extstore::validate_cloud_storage_uri);
        Self {
            set_global_hooks: SetGlobalHooks::default(),
            get_global_hooks: GetGlobalHooks::default(),
            get_global_hook_bits: Arc::new(std::array::from_fn(|_| std::sync::atomic::AtomicU64::new(0))),
            get_global_hook_unknown: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            pd_region_policy: Arc::default(),
            cache: Arc::default(),
            restricted_executor: RestrictedExecutor::default(),
            table: Arc::default(),
            startup: Arc::default(),
            inited_from_config: Arc::default(),
            instances: Arc::default(),
            instance_mutations: None,
            publishes_runtime_settings: true,
            domain_hooks: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            resolved: Arc::new(RwLock::new(EMPTY_RESOLVED.with(|it| it.clone()))),
            atomic_settings: Arc::new(AtomicGlobalSettings::default()),
            refresh_lock: Arc::default(),
            vardef: tidb_vardef::snapshot::process(),
            external_timestamp: Arc::default(),
        }
    }
}

/// Go `session`'s `GlobalVarAccessor` implementation over the domain.
impl tidb_variable::GlobalVarAccessor for GlobalSysvars {
    fn vardef(&self) -> Option<Arc<tidb_vardef::VardefSnapshot>> {
        self.vardef.is_per_keyspace().then(|| Arc::clone(&self.vardef))
    }

    fn run_set_global_hook(&self, name: &str, value: &str) -> Result<(), VarError> {
        let hook = self
            .set_global_hooks
            .0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&name.to_ascii_lowercase())
            .cloned();
        match hook {
            Some(hook) => hook(value).map_err(tidb_terror::MysqlError::unknown),
            None => Ok(()),
        }
    }

    fn get(&self, name: &str) -> Result<String, VarError> {
        GlobalSysvars::get(self, name)
    }

    fn get_for_global_scope(&self, name: &str) -> Result<String, VarError> {
        GlobalSysvars::get_for_global_scope(self, name)
    }

    fn get_by_registry_index(&self, index: usize) -> Result<String, VarError> {
        GlobalSysvars::get_by_registry_index(self, index)
    }

    fn set_with_time_zone(
        &self,
        name: &str,
        value: String,
        zone: &tidb_datatype::SessionTimeZone,
    ) -> Result<bool, VarError> {
        GlobalSysvars::set_with_time_zone(self, name, value, zone)
    }

    fn set_instance(&self, name: &str, value: String) -> Result<bool, VarError> {
        GlobalSysvars::set_instance(self, name, value)
    }

    fn reset(&self, name: &str) -> Result<(), VarError> {
        GlobalSysvars::reset(self, name)
    }

    fn reset_instance(&self, name: &str) -> Result<(), VarError> {
        GlobalSysvars::reset_instance(self, name)
    }

    fn session_cache(&self) -> HashMap<String, String> {
        GlobalSysvars::session_cache(self)
    }

    fn overrides(&self) -> HashMap<String, String> {
        GlobalSysvars::overrides(self)
    }

    fn statement_memory_policy(&self) -> (tidb_vardef::OomAction, bool) {
        GlobalSysvars::statement_memory_policy(self)
    }

    fn check_mb4_value_in_utf8(&self) -> bool {
        GlobalSysvars::check_mb4_value_in_utf8(self)
    }

    fn enable_check_constraint(&self) -> bool {
        GlobalSysvars::enable_check_constraint(self)
    }

    fn resource_control_enabled(&self) -> bool {
        GlobalSysvars::resource_control_enabled(self)
    }

    fn resource_control_strict_mode(&self) -> bool {
        GlobalSysvars::resource_control_strict_mode(self)
    }

    fn restricted_read_only(&self) -> bool {
        self.atomic_settings
            .restricted_read_only
            .load(std::sync::atomic::Ordering::Acquire)
    }

    fn super_read_only(&self) -> bool {
        self.atomic_settings
            .super_read_only
            .load(std::sync::atomic::Ordering::Acquire)
    }

    fn enable_instance_plan_cache(&self) -> bool {
        self.atomic_settings
            .enable_instance_plan_cache
            .load(std::sync::atomic::Ordering::Acquire)
    }

    fn prepared_plan_cache_memory_monitor(&self) -> bool {
        self.atomic_settings
            .prepared_plan_cache_memory_monitor
            .load(std::sync::atomic::Ordering::Acquire)
    }

    fn prepared_plan_cache_memory_guard_ratio(&self) -> f64 {
        f64::from_bits(
            self.atomic_settings
                .prepared_plan_cache_memory_guard_ratio
                .load(std::sync::atomic::Ordering::Acquire),
        )
    }

    fn enable_slow_log(&self) -> bool {
        if self.publishes_runtime_settings {
            return tidb_config::config_tree::config::with_global_config(|cfg| {
                cfg.instance.enable_slow_log.load()
            });
        }
        self.global_bool_value(tidb_vardef::tidb_vars::TIDB_ENABLE_SLOW_LOG, true)
    }

    fn slow_log_threshold(&self) -> i64 {
        if self.publishes_runtime_settings {
            return tidb_config::config_tree::config::with_global_config(|cfg| {
                cfg.instance.slow_threshold as i64
            });
        }
        self.get(tidb_vardef::tidb_vars::TIDB_SLOW_LOG_THRESHOLD)
            .ok()
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(300)
    }

    fn query_log_max_len(&self) -> i32 {
        self.atomic_settings
            .query_log_max_len
            .load(std::sync::atomic::Ordering::Acquire)
    }

    fn enable_noop_variables(&self) -> bool {
        self.atomic_settings
            .enable_noop_variables
            .load(std::sync::atomic::Ordering::Acquire)
    }
}

impl tidb_variable::GlobalSysvarAccessor for GlobalSysvars {
    fn get_global_sysvar(&self, name: &str) -> Option<String> {
        self.get(name).ok()
    }
}

thread_local! {
    /// The empty image `Default` starts from; `SYS_VARS`' length is not yet
    /// readable in a `const` context, so the first real build sizes the table.
    static EMPTY_RESOLVED: Arc<ResolvedGlobals> = Arc::default();
}

/// An explicit `SET INSTANCE` value, which stays authoritative in the
/// registry; otherwise the variable's own `GetGlobal` answers.
fn runtime_instance_value(globals: &GlobalSysvars, def: &'static SysVarDef) -> Option<String> {
    if !def.has_instance_scope() || def.has_global_scope() {
        return None;
    }
    let lowered = tidb_variable::sysvar::lowered_if_needed(def.name);
    if let Some(value) = globals
        .store(def)
        .lock()
        .expect("instance sysvar lock poisoned")
        .get(lowered.as_ref())
    {
        return Some(value.clone());
    }

    None
}



impl GlobalSysvars {
    /// This table with `other`'s registered `SetGlobal` hooks: Go's hooks
    /// live in the process-wide variable registry, not in one value table,
    /// so a statement's scratch copy runs the node's hooks.
    #[must_use]
    pub fn sharing_set_global_hooks(mut self, other: &Self) -> Self {
        // Not the GetGlobal hooks: the statement's own reads of its scratch
        // copy are of the values it assigns, which a hook would replace with
        // the stored ones (Go hands SetGlobal the assigned value directly).
        self.set_global_hooks = other.set_global_hooks.clone();
        self.vardef = Arc::clone(&other.vardef);
        self
    }

    /// This table with values of its own for the vardef global statics: a
    /// multi-keyspace node's keyspace other than its configured one (design
    /// §6.3). Its `SetGlobal` hooks write them and its `GetGlobal` hooks read
    /// them.
    #[must_use]
    pub fn with_keyspace_vardef(mut self) -> Self {
        self.vardef = Arc::new(tidb_vardef::VardefSnapshot::per_keyspace());
        self
    }

    /// The store this table's keyspace reads `tidb_external_ts` from, for a
    /// keyspace that owns its vardef values (design §6.3). The value is the
    /// PD cluster's; the keyspace never writes it.
    pub fn set_external_timestamp_provider(&self, provider: Arc<dyn tidb_variable::vars::ExternalTimestampProvider>) {
        let _ = self.external_timestamp.set(provider);
    }

    /// `tidb_external_ts` from this keyspace's own store, when it has one.
    fn own_external_timestamp(&self, name: &str) -> Option<&Arc<dyn tidb_variable::vars::ExternalTimestampProvider>> {
        if !name.eq_ignore_ascii_case(tidb_vardef::tidb_vars::TIDB_EXTERNAL_TS) {
            return None;
        }
        self.external_timestamp.get()
    }

    /// Whether this table publishes process-wide settings: a live table over
    /// the process statics. A keyspace that owns its vardef values never does
    /// (design §6.3).
    fn publishes_process_settings(&self) -> bool {
        self.publishes_runtime_settings && !self.vardef.is_per_keyspace()
    }

    /// The values this table's keyspace reads the vardef global statics
    /// from: the process statics unless it owns its own.
    pub fn vardef(&self) -> Arc<tidb_vardef::VardefSnapshot> {
        Arc::clone(&self.vardef)
    }


    /// Go `variable.RegisterSysVar`'s `GetGlobal` for `name`, from a package
    /// outside the registry.
    pub fn register_get_global_hook(&self, name: &str, hook: GetGlobalHook) {
        self.get_global_hooks
            .0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(name.to_ascii_lowercase(), hook);
        match tidb_variable::sysvar::sys_var_index_lookup(name) {
            Some(index) if (index >> 6) < self.get_global_hook_bits.len() => {
                self.get_global_hook_bits[index >> 6]
                    .fetch_or(1u64 << (index & 63), std::sync::atomic::Ordering::Release);
            }
            _ => {
                self.get_global_hook_unknown
                    .store(true, std::sync::atomic::Ordering::Release);
            }
        }
    }

    fn run_get_global_hook_at(&self, index: usize, name: &str) -> Option<String> {
        let word = index >> 6;
        if word < self.get_global_hook_bits.len()
            && (self.get_global_hook_bits[word].load(std::sync::atomic::Ordering::Acquire)
                & (1u64 << (index & 63)))
                == 0
            && !self
                .get_global_hook_unknown
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return None;
        }
        self.run_get_global_hook(name)
    }

    fn run_get_global_hook(&self, name: &str) -> Option<String> {
        let hooks = self
            .get_global_hooks
            .0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if hooks.is_empty() {
            return None;
        }
        let hook = if name.bytes().any(|b| b.is_ascii_uppercase()) {
            let lower = name.to_ascii_lowercase();
            hooks.get(lower.as_str()).cloned()
        } else {
            hooks.get(name).cloned()
        };
        drop(hooks);
        hook.map(|hook| hook())
    }

    /// Go `variable.RegisterSysVar`'s `SetGlobal` for `name`, from a
    /// package outside the registry.
    pub fn register_set_global_hook(&self, name: &str, hook: SetGlobalHook) {
        self.set_global_hooks
            .0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(name.to_ascii_lowercase(), hook);
    }

    /// A fresh registry with every variable at its default (Go's state on a
    /// cluster nobody has ever run `SET GLOBAL` against).
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The registry the server's `setGlobalVars` writes before the domain
    /// exists: no SetGlobal hook runs until [`Self::arm_domain_hooks`].
    #[must_use]
    pub fn before_domain() -> Self {
        let globals = Self::default();
        globals
            .domain_hooks
            .store(false, std::sync::atomic::Ordering::SeqCst);
        globals
    }

    /// Go `initDomainSysVars` and `LoadSysVarCacheLoop`'s first
    /// `rebuildSysVarCache`: the domain takes the sysvar cache over, and every
    /// variable's SetGlobal hook runs with the value the startup left it.
    pub fn arm_domain_hooks(&self) {
        // Go `initDomainSysVars`: the domain fills `variable`'s slots -- the
        // process's, so only a table over the process statics does (design
        // §6.3): another keyspace's open must not rebind them to its store.
        if self.publishes_process_settings() {
            install_pd_client_dynamic_option(Arc::clone(&self.pd_region_policy));
        }
        if self
            .domain_hooks
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            return;
        }
        let instances: Vec<(String, String)> = self
            .instances
            .lock()
            .expect("instance sysvar lock poisoned")
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        for (name, value) in instances {
            self.apply_set_global_hook(&name, &value);
        }
        let _ = self.rebuild_sys_var_cache();
    }

    /// Where a variable's node-wide value is written: a variable that has
    /// GLOBAL scope at all is a `mysql.global_variables` row (the cache is
    /// rebuilt from it) even when it ALSO has instance scope; only the
    /// instance-only ones are node-local.
    ///
    /// Every write goes through here, so a value can never be written to one
    /// tier and looked for in the other -- the failure mode that makes a
    /// `SET` a silent no-op.
    fn store(&self, def: &'static SysVarDef) -> &Arc<Mutex<HashMap<String, String>>> {
        if def.has_global_scope() {
            &self.table
        } else {
            &self.instances
        }
    }

    /// Go `Domain.GetGlobalVar` behind `session.GetGlobalSysVar`: the global
    /// view of the cache, rebuilt from the table first if it is empty. A
    /// variable the cache does not hold falls back to its registry value, as
    /// Go's accessor does once its table probe also misses.
    fn cached_global(&self, def: &'static SysVarDef) -> String {
        let value = self.cache
            .get_global_var(&SysVarCacheRebuild(self), def.name)
            .unwrap_or_else(|_| self.registry_value(def));
        // Go session.GetGlobalSysVar: the cache retains the stored value;
        // the accessor does type validation for values written by older
        // versions, without rerunning the variable's Validation hook.
        def.normalize_by_type(&value, SCOPE_GLOBAL)
            .map_or_else(|_| self.registry_value(def), |validated| validated.value)
    }

    /// Go `SysVar.Value` as this process has it: the registry default, or the
    /// startup value `variable.SetSysVar` replaced it with.
    fn registry_value(&self, def: &'static SysVarDef) -> String {
        self.startup
            .lock()
            .expect("startup sysvar lock poisoned")
            .get(def.name)
            .cloned()
            .unwrap_or_else(|| tidb_variable::sysvar::effective_default(def))
    }

    /// Go `rebuildSysVarCache`: rebuilds both cache views from the table
    /// rows, running every GLOBAL variable's SetGlobal hook with its value
    /// (which is how a peer's `SET GLOBAL` takes effect on this node), then
    /// republishes the read image derived from the cache.
    pub fn rebuild_sys_var_cache(&self) -> Result<(), crate::sysvar_cache::SysVarCacheError> {
        self.cache.rebuild(&SysVarCacheRebuild(self))?;
        self.refresh_resolved();
        Ok(())
    }

    /// Go `Domain.sysSessionPool`: bind this live cache to the domain's SQL
    /// executor. Scratch tables retain their own table as their source.
    pub fn set_restricted_sql_executor(&self, executor: Arc<dyn tidb_sqlexec::RestrictedSqlExecutor>) {
        *self.restricted_executor.0.write().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(executor);
    }

    /// Installs the node's PD policy and applies the current persisted/default value.
    pub fn set_pd_region_policy(&self, policy: Arc<dyn PdRegionPolicy>) {
        // Bind and initialize under the image lock so a concurrent publication
        // cannot be overwritten by an older value read before binding.
        let resolved = self
            .resolved
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let value = |name| {
            let index = tidb_variable::sysvar::sys_var_index_lookup(name).expect("PD policy is registered");
            resolved
                .values
                .get(index)
                .and_then(|slot| slot.as_deref())
                .map(str::to_owned)
                .unwrap_or_else(|| {
                    tidb_variable::sysvar::effective_default(tidb_variable::sysvar::sys_var_at(index))
                })
        };
        let enabled = |name| {
            let value = value(name);
            value.eq_ignore_ascii_case("ON") || value == "1"
        };
        *self
            .pd_region_policy
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(policy.clone());
        // The PD client options are process settings (design §6.3): only the
        // table over the process statics binds the process's option callbacks
        // to its store and seeds that store's client.
        if self.publishes_process_settings() {
            install_pd_client_dynamic_option(Arc::clone(&self.pd_region_policy));
            policy.set_follower_handle(enabled(
                tidb_vardef::tidb_vars::PD_ENABLE_FOLLOWER_HANDLE_REGION,
            ));
            policy.set_tso_follower_proxy(enabled(
                tidb_vardef::tidb_vars::TIDB_ENABLE_TSO_FOLLOWER_PROXY,
            ));
            policy.set_tso_batch_wait(tso_batch_wait(&value(
                tidb_vardef::tidb_vars::TIDB_TSO_CLIENT_BATCH_MAX_WAIT_TIME,
            )));
            policy.set_low_resolution_tso_update_interval(low_resolution_tso_update_interval(
                &value(tidb_vardef::tidb_vars::TIDB_LOW_RESOLUTION_TSO_UPDATE_INTERVAL),
            ));
            // Go 28be764dba4: an unsupported mode keeps the PD client's own
            // default.
            let concurrency = tidb_vardef::tidb_vars::tso_client_rpc_mode_to_concurrency(&value(
                tidb_vardef::tidb_vars::TIDB_TSO_CLIENT_RPC_MODE,
            ));
            if concurrency != 0 {
                policy.set_tso_rpc_concurrency(concurrency);
            }
            policy.set_enable_router_client(enabled(
                tidb_vardef::tidb_vars::TIDB_ENABLE_BATCH_QUERY_REGION,
            ));
        }
        drop(resolved);
    }

    /// Reads a node-wide value; oracle-backed variables bypass the cached image.
    pub fn get(&self, name: &str) -> Result<String, VarError> {
        if let Some(value) = self.run_get_global_hook(name) {
            return Ok(value);
        }
        if let Some(provider) = self.own_external_timestamp(name) {
            return provider.get().map(|ts| ts.to_string()).map_err(VarError::unknown);
        }
        let Some(index) = tidb_variable::sysvar::sys_var_index_lookup(name) else {
            return Err(tidb_terror::MysqlError::from_terror(
                &tidb_variable::variable_errors::ERR_UNKNOWN_SYSTEM_VAR
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            ));
        };
        let def = tidb_variable::sysvar::sys_var_at(index);
        // Go's retired partition-statistics concurrency variable has fixed
        // getters so upgraded persisted values cannot leak a stale setting.
        if let Some(value) = self.instance_plan_cache_limit_getter(def) {
            return Ok(value);
        }
        if def.name == tidb_vardef::tidb_vars::TIDB_MERGE_PARTITION_STATS_CONCURRENCY {
            return Ok("1".to_owned());
        }
        if self.publishes_runtime_settings {
            if let Some(value) = runtime_instance_value(self, def) {
                return Ok(value);
            }
            // Go `SysVar.GetGlobal`: the variable's process-wide value is the
            // live table's answer (a scratch table answers what it stores).
            if let Some(value) = def.get_global_from_hook(&self.vardef) {
                return value;
            }
        }
        let snapshot = Arc::clone(
            &*self
                .resolved
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        if let Some(value) = snapshot.values.get(index).and_then(|slot| slot.as_ref()) {
            return Ok(value.to_string());
        }
        if snapshot.values.len() == tidb_variable::sysvar::sys_var_count() {
            // The image is current (a mutation republishes it before releasing
            // its writer), so an empty slot means "at its registry default".
            return Ok(tidb_variable::sysvar::effective_default(def));
        }
        // A pre-image from `Default`: the cache has not been built yet.
        Ok(self.unimaged_value(def))
    }

    /// A node-wide value before the read image exists (a fresh `Default`
    /// table nobody has rebuilt): the GLOBAL tier reads the cache, which
    /// builds itself on first read as Go's `rebuildSysVarCacheIfNeeded`
    /// does; the INSTANCE tier reads its own map. The image is published
    /// only by writers, so a reader can never install a stale one.
    fn unimaged_value(&self, def: &'static SysVarDef) -> String {
        if def.has_global_scope() {
            return self.cached_global(def);
        }
        self.instances
            .lock()
            .expect("instance sysvar lock poisoned")
            .get(def.name)
            .cloned()
            .unwrap_or_else(|| tidb_variable::sysvar::effective_default(def))
    }

    /// The global-form read used by both SQL variables and expression
    /// accessors. INSTANCE and NONE scopes have one node value; only a
    /// SESSION-only variable has no global copy (Go error 1238).
    pub fn get_for_global_scope(&self, name: &str) -> Result<String, VarError> {
        let def = get_sys_var(name).ok_or_else(|| {
            tidb_terror::MysqlError::from_terror(
                &tidb_variable::variable_errors::ERR_UNKNOWN_SYSTEM_VAR
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            )
        })?;
        if !def.has_global_scope() && !def.has_instance_scope() && def.has_session_scope() {
            return Err(tidb_terror::MysqlError::from_terror(
                &tidb_variable::variable_errors::ERR_INCORRECT_SCOPE.gen_with_stack_by_args(&[
                    (name.to_ascii_lowercase()).into(),
                    "SESSION".into(),
                ]),
            ));
        }
        self.get(name).and_then(|value| global_get_hook(def, &self.vardef, value))
    }

    /// Rebuilds the read-mostly image from the cache's global view and the
    /// INSTANCE map. Every mutating entry point calls this after the cache
    /// rebuild (or the instance write) it follows; readers swap in the new
    /// `Arc` wholesale. The image is derived state, never written by itself.
    fn refresh_resolved(&self) {
        // Refreshes run one at a time: a refresh that started before a
        // concurrent rebuild swapped the cache publishes before that
        // rebuild's own refresh, which starts after the swap. The image lock
        // itself is not held while computing, because a SetGlobal hook a
        // first-read rebuild runs may read this table.
        let _refresh = self
            .refresh_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut slots: Vec<Option<Arc<str>>> =
            std::vec::Vec::with_capacity(tidb_variable::sysvar::sys_var_count());
        slots.resize_with(tidb_variable::sysvar::sys_var_count(), || None);
        for (index, def) in tidb_variable::sysvar::indexed_sys_vars() {
            if def.has_global_scope() {
                slots[index] = Some(Arc::from(self.cached_global(def).as_str()));
            }
        }
        for (name, value) in self
            .instances
            .lock()
            .expect("instance sysvar lock poisoned")
            .iter()
        {
            if let Some(index) = tidb_variable::sysvar::sys_var_index_lookup(name) {
                if !tidb_variable::sysvar::sys_var_at(index).has_global_scope() {
                    slots[index] = Some(Arc::from(value.as_str()));
                }
            }
        }
        // A node-local variable without a value of its own serves the
        // registry value `variable.SetSysVar` replaced at startup.
        for (name, value) in self
            .startup
            .lock()
            .expect("startup sysvar lock poisoned")
            .iter()
        {
            if let Some(index) = tidb_variable::sysvar::sys_var_index_lookup(name) {
                if slots[index].is_none() && !tidb_variable::sysvar::sys_var_at(index).has_global_scope() {
                    slots[index] = Some(Arc::from(value.as_str()));
                }
            }
        }
        let effective = |name: &str| {
            let index = tidb_variable::sysvar::sys_var_index_lookup(name)
                .expect("typed global policy names are registered");
            slots[index]
                .as_deref()
                .map(str::to_owned)
                .unwrap_or_else(|| {
                    tidb_variable::sysvar::effective_default(tidb_variable::sysvar::sys_var_at(index))
                })
        };
        let oom_action = tidb_vardef::OomAction::parse(&effective(
            tidb_vardef::tidb_vars::TIDB_MEM_OOM_ACTION,
        ));
        let tmp_storage = effective(tidb_vardef::tidb_vars::TIDB_ENABLE_TMP_STORAGE_ON_OOM);
        let tmp_storage_on_oom = !(tmp_storage.eq_ignore_ascii_case("off") || tmp_storage == "0");
        let check_mb4 = effective(tidb_vardef::tidb_vars::TIDB_CHECK_MB4_VALUE_IN_UTF8);
        let check_mb4_value_in_utf8 = check_mb4.eq_ignore_ascii_case("on") || check_mb4 == "1";
        let check_constraint = effective(tidb_vardef::tidb_vars::TIDB_ENABLE_CHECK_CONSTRAINT);
        let enable_check_constraint =
            check_constraint.eq_ignore_ascii_case("on") || check_constraint == "1";
        let rc_enabled = effective(tidb_vardef::tidb_vars::TIDB_ENABLE_RESOURCE_CONTROL);
        let resource_control_enabled =
            rc_enabled.eq_ignore_ascii_case("on") || rc_enabled == "1";
        let rc_strict = effective(tidb_vardef::tidb_vars::TIDB_RESOURCE_CONTROL_STRICT_MODE);
        let resource_control_strict_mode =
            rc_strict.eq_ignore_ascii_case("on") || rc_strict == "1";
        let restricted_ro = effective(tidb_vardef::tidb_vars::TIDB_RESTRICTED_READ_ONLY);
        let restricted_read_only =
            restricted_ro.eq_ignore_ascii_case("on") || restricted_ro == "1";
        let super_ro = effective(tidb_vardef::tidb_vars::TIDB_SUPER_READ_ONLY);
        let super_read_only = super_ro.eq_ignore_ascii_case("on") || super_ro == "1";
        let inst_pc = effective("tidb_enable_instance_plan_cache");
        let enable_instance_plan_cache =
            inst_pc.eq_ignore_ascii_case("on") || inst_pc == "1";
        let monitor = effective("tidb_enable_prepared_plan_cache_memory_monitor");
        let prepared_plan_cache_memory_monitor = monitor.eq_ignore_ascii_case("on") || monitor == "1";
        let prepared_plan_cache_memory_guard_ratio = tidb_variable::varsutil::parse_float(&effective("tidb_prepared_plan_cache_memory_guard_ratio"))
            .unwrap_or(tidb_vardef::defaults::DEF_TIDB_PREP_PLAN_CACHE_MEMORY_GUARD_RATIO);
        let noop_vars = effective(tidb_vardef::tidb_vars::TIDB_ENABLE_NOOP_VARIABLES);
        let enable_noop_variables =
            noop_vars.eq_ignore_ascii_case("on") || noop_vars == "1";
        let query_log_max_len = effective(tidb_vardef::tidb_vars::TIDB_QUERY_LOG_MAX_LEN)
            .parse::<i64>()
            .map_or(4096, |v| i32::try_from(v).unwrap_or(i32::MAX));
        let ord = std::sync::atomic::Ordering::Release;
        self.atomic_settings
            .oom_action_is_log
            .store(matches!(oom_action, tidb_vardef::OomAction::Log), ord);
        self.atomic_settings
            .tmp_storage_on_oom
            .store(tmp_storage_on_oom, ord);
        self.atomic_settings
            .check_mb4_value_in_utf8
            .store(check_mb4_value_in_utf8, ord);
        self.atomic_settings
            .enable_check_constraint
            .store(enable_check_constraint, ord);
        self.atomic_settings
            .resource_control_enabled
            .store(resource_control_enabled, ord);
        self.atomic_settings
            .resource_control_strict_mode
            .store(resource_control_strict_mode, ord);
        self.atomic_settings
            .restricted_read_only
            .store(restricted_read_only, ord);
        self.atomic_settings
            .super_read_only
            .store(super_read_only, ord);
        self.atomic_settings
            .enable_instance_plan_cache
            .store(enable_instance_plan_cache, ord);
        self.atomic_settings
            .prepared_plan_cache_memory_monitor
            .store(prepared_plan_cache_memory_monitor, ord);
        self.atomic_settings
            .prepared_plan_cache_memory_guard_ratio
            .store(prepared_plan_cache_memory_guard_ratio.to_bits(), ord);
        self.atomic_settings
            .enable_noop_variables
            .store(enable_noop_variables, ord);
        self.atomic_settings
            .query_log_max_len
            .store(query_log_max_len, ord);
        *self
            .resolved
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::new(ResolvedGlobals {
            values: slots.into(),
            oom_action,
            tmp_storage_on_oom,
            check_mb4_value_in_utf8,
            enable_check_constraint,
        });
    }

    /// The typed process-wide statement-memory policy Go exposes through
    /// `vardef.OOMAction` and `vardef.EnableTmpStorageOnOOM` atomics.
    ///
    /// It is parsed when a GLOBAL mutation publishes the resolved image, not
    /// when each statement starts.
    pub fn statement_memory_policy(&self) -> (tidb_vardef::OomAction, bool) {
        let ord = std::sync::atomic::Ordering::Acquire;
        let action = if self.atomic_settings.oom_action_is_log.load(ord) {
            tidb_vardef::OomAction::Log
        } else {
            tidb_vardef::OomAction::Cancel
        };
        (action, self.atomic_settings.tmp_storage_on_oom.load(ord))
    }

    /// Go's process-wide typed `vardef.CheckMb4ValueInUTF8` atomic, parsed
    /// when a GLOBAL mutation publishes the resolved image rather than by
    /// every statement context.
    pub fn check_mb4_value_in_utf8(&self) -> bool {
        self.atomic_settings
            .check_mb4_value_in_utf8
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Go's process-wide typed `vardef.EnableCheckConstraint` atomic, parsed
    /// once per GLOBAL publication.
    pub fn enable_check_constraint(&self) -> bool {
        self.atomic_settings
            .enable_check_constraint
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Reads the current GLOBAL resource-control enable value for statement
    /// admission.
    pub fn resource_control_enabled(&self) -> bool {
        self.atomic_settings
            .resource_control_enabled
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Reads the current GLOBAL resource-control strict-mode value.
    pub fn resource_control_strict_mode(&self) -> bool {
        self.atomic_settings
            .resource_control_strict_mode
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Reads one variable by its registry position, skipping the name probe
    /// callers already paid (`SessionVars::get_system` resolves the index
    /// once for both tiers). Same image-then-authoritative fallback as
    /// [`Self::get`].
    pub fn get_by_registry_index(&self, index: usize) -> Result<String, VarError> {
        let def = tidb_variable::sysvar::sys_var_at(index);
        if let Some(value) = self.run_get_global_hook_at(index, def.name) {
            return Ok(value);
        }
        if let Some(provider) = self.own_external_timestamp(def.name) {
            return provider.get().map(|ts| ts.to_string()).map_err(VarError::unknown);
        }
        if let Some(value) = self.instance_plan_cache_limit_getter(def) {
            return Ok(value);
        }
        if def.name == tidb_vardef::tidb_vars::TIDB_MERGE_PARTITION_STATS_CONCURRENCY {
            return Ok("1".to_owned());
        }
        if self.publishes_runtime_settings
            && def.name == tidb_vardef::tidb_vars::REQUIRE_SECURE_TRANSPORT
        {
            return self.get(def.name);
        }
        if self.publishes_runtime_settings {
            if let Some(value) = runtime_instance_value(self, def) {
                return Ok(value);
            }
            if let Some(value) = def.get_global_from_hook(&self.vardef) {
                return value;
            }
        }
        let snapshot = Arc::clone(
            &*self
                .resolved
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        if let Some(value) = snapshot.values.get(index).and_then(|slot| slot.as_ref()) {
            return Ok(value.to_string());
        }
        if snapshot.values.len() == tidb_variable::sysvar::sys_var_count() {
            return Ok(tidb_variable::sysvar::effective_default(def));
        }
        Ok(self.unimaged_value(def))
    }

    /// Validates and writes a global value, visible to every session that
    /// reads `@@global.name` or opens AFTER this call.
    ///
    /// Answers whether Go's validation clamped the value, which the caller
    /// turns into `ErrTruncatedWrongValue` (1292) on the statement.
    pub fn set(&self, name: &str, value: String) -> Result<bool, VarError> {
        // Go `validateScope` (`variable.go:265`): `SET GLOBAL` is admitted by
        // `sv.HasGlobalScope() || sv.HasInstanceScope()`, so `SET GLOBAL
        // tidb_general_log = 1` is legal and lands in the instance tier.
        self.set_with_time_zone(name, value, tidb_datatype::SessionTimeZone::utc_ref())
    }

    /// `SET GLOBAL` with the issuing session's time zone.
    ///
    /// Go's `ValidateFromType(TypeTime)` parses a short `HH:MM` value in the
    /// session's `Location()` before the variable's GLOBAL hook stores it.
    /// Most callers use [`Self::set`] (which has no session and therefore uses
    /// UTC); SQL execution calls this variant so TTL schedule-window values
    /// retain the issuer's numeric offset, matching `TestSetJobScheduleWindow`.
    pub fn set_with_time_zone(
        &self,
        name: &str,
        value: String,
        zone: &tidb_datatype::SessionTimeZone,
    ) -> Result<bool, VarError> {
        let value = match get_sys_var(name) {
            Some(def) if def.var_type == tidb_variable::sysvar::TypeFlag::Time => {
                tidb_variable::sysvar::check_time_system_var(&value, zone)
                    .map_err(|error| validation_var_error(name, &value, error))?
            }
            _ => value,
        };
        self.write(name, value, SCOPE_GLOBAL)
    }

    /// `SET INSTANCE name = value`, and the destination Go's legacy routing
    /// sends an unqualified `SET` on an instance-scoped variable to.
    ///
    /// Go `validateScope`: `scope == ScopeInstance && !sv.HasInstanceScope()`
    /// is `errLocalVariable` (1228), the same error a `SET GLOBAL` on a
    /// session-only variable gets.
    pub fn set_instance(&self, name: &str, value: String) -> Result<bool, VarError> {
        let def = get_sys_var(name).ok_or_else(|| {
            tidb_terror::MysqlError::from_terror(
                &tidb_variable::variable_errors::ERR_UNKNOWN_SYSTEM_VAR
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            )
        })?;
        if !def.is_read_only() && !def.has_instance_scope() {
            return Err(tidb_terror::MysqlError::from_terror(
                &tidb_variable::variable_errors::ERR_LOCAL_VARIABLE
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            ));
        }
        self.write(name, value, SCOPE_INSTANCE)
    }

    /// Go `variable.SetSysVar`: the STARTUP write `setGlobalVars`
    /// (`cmd/tidb-server/main.go:1105`) pushes config-derived values with —
    /// it replaces the registry `Value` directly, with no scope or read-only
    /// validation, which is how read-only NONE-scope variables like `port`,
    /// `socket` and `hostname` get their per-process values. The sysvar cache
    /// serves the replaced value for a variable with no
    /// `mysql.global_variables` row, and new sessions copy it from the
    /// cache's session view. Runtime `SET` statements never come through
    /// here.
    pub fn set_sys_var(&self, name: &str, value: String) {
        let Some(def) = get_sys_var(name) else {
            return;
        };
        self.startup
            .lock()
            .expect("startup sysvar lock poisoned")
            .insert(def.name.to_owned(), value.clone());
        if def.has_global_scope() {
            let _ = self.rebuild_sys_var_cache();
        } else {
            // A node-local variable's one value is this process's own: the
            // INSTANCE/NONE read path serves it from here.
            self.instances
                .lock()
                .expect("instance sysvar lock poisoned")
                .insert(def.name.to_owned(), value.clone());
            self.apply_set_global_hook(def.name, &value);
            self.refresh_resolved();
        }
    }

    /// Go `setGlobalVars`' `setInstanceVar`: a non-empty, non-`0` value from
    /// the `[instance]` config section replaces the registry value and marks
    /// the variable `IsInitedFromConfig`, so this instance keeps it over the
    /// `mysql.global_variables` row.
    pub fn set_instance_var(&self, name: &str, value: String) {
        if value.is_empty() || value == "0" {
            return;
        }
        let Some(def) = get_sys_var(name) else {
            return;
        };
        self.inited_from_config
            .lock()
            .expect("inited-from-config lock poisoned")
            .insert(def.name.to_owned());
        self.set_sys_var(name, value);
    }

    fn is_inited_from_config(&self, name: &str) -> bool {
        self.inited_from_config
            .lock()
            .expect("inited-from-config lock poisoned")
            .contains(name)
    }

    // Go GetGlobal exposes the typed byte count, not the original unit spelling.
    fn instance_plan_cache_limit_getter(&self, def: &'static SysVarDef) -> Option<String> {
        if def.name != tidb_vardef::tidb_vars::TIDB_INSTANCE_PLAN_CACHE_MAX_MEM_SIZE {
            return None;
        }
        let value = self.cached_global(def);
        tidb_variable::varsutil::parse_byte_size(&value)
            .map(|(bytes, _)| bytes)
            .or_else(|| value.parse::<u64>().ok())
            .map(|bytes| (bytes as i64).to_string())
    }

    /// Go's `SysVar.SetGlobal != nil` for a variable whose `SetGlobal` this
    /// port runs in [`Self::write`] rather than through a hook:
    /// `tidb_cloud_storage_uri`.
    fn has_set_global_hook(name: &str) -> bool {
        name == tidb_vardef::tidb_vars::TIDB_CLOUD_STORAGE_URI
    }

    /// Go `SysVar.SetGlobal` for the variables whose process-wide product
    /// this node publishes: called with the variable's value by every cache
    /// rebuild (Go `rebuildSysVarCache`, which is how a peer's `SET GLOBAL`
    /// takes effect here) and by explicit writes (Go `SetGlobalSysVar` /
    /// `SetInstanceSysVar` -> `SetGlobalFromHook`).
    ///
    /// The value is handed in, never read back from the cache: a rebuild
    /// runs the hooks before it publishes its new views. A scratch table
    /// (a cluster `SET GLOBAL` validated before its commit) publishes
    /// nothing; its committed image does, once it becomes the live table.
    fn apply_set_global_hook(&self, name: &str, value: &str) {
        if !self.publishes_runtime_settings
            || !self.domain_hooks.load(std::sync::atomic::Ordering::SeqCst)
        {
            return;
        }
        // A keyspace that owns its vardef values never writes the process's
        // state (design §6.3): a process variable's hook would apply the
        // keyspace's value (an explicit write, or a row its rebuild loaded)
        // to every keyspace.
        if self.vardef.is_per_keyspace() && tidb_variable::process_scope::is_process_variable(name) {
            return;
        }
        // Go `SetGlobalFromHook`: the variable's one `SetGlobal` -- its own
        // (its process state, e.g. `vardef`'s atomics and the LDAP impls) or
        // the one a package outside the registry gave it (Go
        // `RegisterSysVar`: the domain's `SwitchMDL`, the MV service, the
        // workload repository), which the node registers here. Its refusal
        // stopped an explicit write before the store; here it is Go's
        // logged-and-ignored rebuild error.
        match get_sys_var(name).and_then(|def| def.set_global) {
            Some(set_global) => {
                // The hook writes this table's keyspace's vardef values.
                let mut vars = tidb_variable::vars::SessionVars::new();
                vars.set_vardef(Arc::clone(&self.vardef));
                let _ = set_global(&mut vars, value);
            }
            None => {
                let _ = tidb_variable::GlobalVarAccessor::run_set_global_hook(self, name, value);
            }
        }
    }

    /// Whether a package outside the registry gave `name` its `SetGlobal`.
    fn has_registered_set_global_hook(&self, name: &str) -> bool {
        self.set_global_hooks
            .0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&name.to_ascii_lowercase())
    }

    /// Go `session.SetGlobalSysVar` / `SetInstanceSysVar`: validate the value
    /// and apply its explicit setter hook before notifying the cache.
    fn write(&self, name: &str, value: String, scope: u8) -> Result<bool, VarError> {
        let def = get_sys_var(name).ok_or_else(|| {
            tidb_terror::MysqlError::from_terror(
                &tidb_variable::variable_errors::ERR_UNKNOWN_SYSTEM_VAR
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            )
        })?;
        if def.is_read_only() {
            return Err(tidb_terror::MysqlError::from_terror(
                &tidb_variable::variable_errors::ERR_INCORRECT_SCOPE.gen_with_stack_by_args(&[
                    (name.to_ascii_lowercase()).into(),
                    "read only".into(),
                ]),
            ));
        }
        if !def.has_global_scope() && !def.has_instance_scope() {
            return Err(tidb_terror::MysqlError::from_terror(
                &tidb_variable::variable_errors::ERR_LOCAL_VARIABLE
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            ));
        }
        let lookup = |sibling: &str| self.get(sibling).ok();
        let validated = def
            .validate_in_scope_with_lookup(&value, scope, Some(&lookup))
            .map_err(|error| validation_var_error(name, &value, error))?;
        let key = name.to_ascii_lowercase();
        // Go's `tidb_auto_analyze_concurrency` Validation observes the two
        // current GLOBAL switches. Check the table being written (rather
        // than process atomics) so a cluster scratch image validates a
        // statement against its own pending rows and unrelated registries in
        // parallel tests cannot change the answer mid-write.
        if key == tidb_vardef::tidb_vars::TIDB_AUTO_ANALYZE_CONCURRENCY {
            let run_auto_analyze = self.global_bool_value(
                tidb_vardef::tidb_vars::TIDB_ENABLE_AUTO_ANALYZE,
                tidb_vardef::defaults::DEF_TIDB_ENABLE_AUTO_ANALYZE,
            );
            let enable_auto_analyze_priority_queue = self.global_bool_value(
                tidb_vardef::tidb_vars::TIDB_ENABLE_AUTO_ANALYZE_PRIORITY_QUEUE,
                tidb_vardef::defaults::DEF_TIDB_ENABLE_AUTO_ANALYZE_PRIORITY_QUEUE,
            );
            if !run_auto_analyze || !enable_auto_analyze_priority_queue {
                return Err(tidb_terror::MysqlError::unknown(format!(
                    "cannot set {}: requires both tidb_enable_auto_analyze and tidb_enable_auto_analyze_priority_queue to be true. Current values: tidb_enable_auto_analyze={}, tidb_enable_auto_analyze_priority_queue={}",
                    tidb_vardef::tidb_vars::TIDB_AUTO_ANALYZE_CONCURRENCY,
                    run_auto_analyze,
                    enable_auto_analyze_priority_queue
                )));
            }
        }
        if key == tidb_vardef::tidb_vars::TIDB_OPT_FIX_CONTROL {
            OptimizerFixControl::parse(&validated.value)
                .map_err(|error| tidb_terror::MysqlError::unknown(error.to_string()))?;
        }
        let stored_value = validated.value;
        if key == tidb_vardef::tidb_vars::TIDB_CLOUD_STORAGE_URI {
            // The URI is a process setting (design §6.3).
            if self.publishes_process_settings() {
                tidb_variable::cloud_storage::set_cloud_storage_uri(&tidb_gocontext::Context::background(), &stored_value).map_err(VarError::unknown)?;
            } else {
                tidb_variable::cloud_storage::validate_cloud_storage_uri(&tidb_gocontext::Context::background(), &stored_value).map_err(VarError::unknown)?;
            }
        }
        // Go's `tidb_super_read_only` Validation (`sysvar.go:999`): turning
        // the flag OFF through a user SET is refused while
        // `tidb_restricted_read_only` is ON.
        if key == "tidb_super_read_only"
            && stored_value == "OFF"
            && self.get("tidb_restricted_read_only").ok().as_deref() == Some("ON")
        {
            return Err(tidb_terror::MysqlError::unknown(
                "can't turn off tidb_super_read_only when tidb_restricted_read_only is on"
                    .to_owned(),
            ));
        }
        if self.publishes_runtime_settings && Self::is_memory_arbitration_setting(&key) {
            tidb_memory::validate_process_memory_setting(&key, &stored_value)
                .map_err(VarError::unknown)?;
        }
        // Go's `validate_password.*` Validation closures (`sysvar.go:717-790`)
        // keep the five settings coupled: a count raise lifts the sibling
        // `length` to `number + special + 2 * mixed_case`, and a `length` set
        // below that floor is adjusted up instead of stored.
        let stored_value = if key == "validate_password.length" {
            let floor = self.validate_password_length_floor(stored_value.parse::<i64>().ok());
            match floor {
                Some(floor) => floor.to_string(),
                None => stored_value,
            }
        } else {
            stored_value
        };
        {
            let mut values = self.store(def).lock().expect("global sysvar lock poisoned");
            if let Some(other) = alias_of(&key) {
                values.insert(other.to_owned(), stored_value.clone());
            }
            values.insert(key.clone(), stored_value.clone());
        }
        if scope == SCOPE_INSTANCE || !def.has_global_scope() {
            // Go `SetInstanceSysVar` (`SET INSTANCE`, or any write of an
            // INSTANCE-only variable): the hook is the whole write -- no
            // `mysql.global_variables` row and no sysvar-cache rebuild, which
            // would re-run a GLOBAL|INSTANCE variable's hook with the stored
            // GLOBAL value and undo the assignment.
            self.apply_set_global_hook(&key, &stored_value);
            self.refresh_resolved();
            self.record_instance_mutation(InstanceMutation::Set(key.clone(), stored_value));
            return Ok(validated.truncated);
        }
        // Go `SetGlobalSysVar` calls `SetGlobalFromHook` before
        // `replaceGlobalVariablesTableValue` notifies the cache. The
        // explicit assignment's hook must run even if the subsequent
        // restricted SELECT fails; a successful rebuild runs it again
        // with the fetched value. Scratch writes publish no runtime hooks.
        self.apply_set_global_hook(&key, &stored_value);
        // Go's `tidb_restricted_read_only` SetGlobal hook promotes
        // `tidb_super_read_only` whenever restricted mode is enabled
        // (`SetGlobalSysVarOnly`, a row of its own). The promotion is
        // one-way: clearing restricted mode leaves super-read-only enabled
        // until it is explicitly cleared by a later SET.
        if key == "tidb_restricted_read_only" && stored_value == "ON" {
            self.table
                .lock()
                .expect("global sysvar lock poisoned")
                .insert("tidb_super_read_only".to_owned(), "ON".to_owned());
        }
        // Go `replaceGlobalVariablesTableValue` -> `NotifyUpdateSysVarCache`:
        // the cache is rebuilt from the table the write just changed.
        let _ = self.rebuild_sys_var_cache();
        if matches!(
            key.as_str(),
            "validate_password.mixed_case_count"
                | "validate_password.number_count"
                | "validate_password.special_char_count"
        ) {
            // Setting a count raises the stored `length` to the new minimum
            // when the current length falls short (`updatePasswordValidationLength`,
            // `varsutil.go:446`): a plain store of its own row, no further
            // validation, read against the counts just written.
            if let Some(required) = self.validate_password_required_length() {
                let current: i64 = self
                    .get("validate_password.length")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(8);
                if current < required {
                    self.table
                        .lock()
                        .expect("global sysvar lock poisoned")
                        .insert("validate_password.length".to_owned(), required.to_string());
                    let _ = self.rebuild_sys_var_cache();
                }
            }
        }
        Ok(validated.truncated)
    }

    /// The length floor the `validate_password` coupling requires right now:
    /// `number_count + special_char_count + 2 * mixed_case_count`
    /// (`sysvar.go:717`'s Validation), read from the current global values
    /// with the registry defaults (8/1/1/1) standing in for unset entries.
    /// `None` when the stored `length` is not an integer and no floor applies.
    fn validate_password_length_floor(&self, length: Option<i64>) -> Option<i64> {
        let number = self.validate_password_global("validate_password.number_count", 1);
        let special = self.validate_password_global("validate_password.special_char_count", 1);
        let mixed = self.validate_password_global("validate_password.mixed_case_count", 1);
        let floor = Some(number + special + 2 * mixed);
        match length {
            None => None,
            Some(length) => floor.filter(|floor| length < *floor),
        }
    }

    /// The same floor for a count raise: applies whenever the stored length
    /// falls short of it.
    fn validate_password_required_length(&self) -> Option<i64> {
        self.validate_password_length_floor(self.get("validate_password.length").ok()?.parse().ok())
    }

    /// Reads one `validate_password` global, falling back to Go's default.
    fn validate_password_global(&self, name: &str, default: i64) -> i64 {
        self.get(name)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    }

    fn global_bool_value(&self, name: &str, default: bool) -> bool {
        self.get(name).map_or(default, |value| {
            value.eq_ignore_ascii_case("ON") || value == "1"
        })
    }

    /// Restores the registry default (`SET GLOBAL x = DEFAULT` against a
    /// table whose row the default replaces).
    pub fn reset(&self, name: &str) -> Result<(), VarError> {
        let def = get_sys_var(name).ok_or_else(|| {
            tidb_terror::MysqlError::from_terror(
                &tidb_variable::variable_errors::ERR_UNKNOWN_SYSTEM_VAR
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            )
        })?;
        if def.is_read_only() {
            return Err(tidb_terror::MysqlError::from_terror(
                &tidb_variable::variable_errors::ERR_INCORRECT_SCOPE.gen_with_stack_by_args(&[
                    (name.to_ascii_lowercase()).into(),
                    "read only".into(),
                ]),
            ));
        }
        if !def.has_global_scope() && !def.has_instance_scope() {
            return Err(tidb_terror::MysqlError::from_terror(
                &tidb_variable::variable_errors::ERR_LOCAL_VARIABLE
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            ));
        }
        if !def.has_global_scope() {
            return self.reset_instance(name);
        }
        let key = name.to_ascii_lowercase();
        self.table
            .lock()
            .expect("global sysvar lock poisoned")
            .remove(&key);
        // The rebuild serves the registry value again and runs its hook.
        let _ = self.rebuild_sys_var_cache();
        Ok(())
    }

    /// Restores an INSTANCE-scoped value to its registry default, after the
    /// same scope validation as [`Self::set_instance`].
    pub fn reset_instance(&self, name: &str) -> Result<(), VarError> {
        let def = get_sys_var(name).ok_or_else(|| {
            tidb_terror::MysqlError::from_terror(
                &tidb_variable::variable_errors::ERR_UNKNOWN_SYSTEM_VAR
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            )
        })?;
        if def.is_read_only() {
            return Err(tidb_terror::MysqlError::from_terror(
                &tidb_variable::variable_errors::ERR_INCORRECT_SCOPE.gen_with_stack_by_args(&[
                    (name.to_ascii_lowercase()).into(),
                    "read only".into(),
                ]),
            ));
        }
        if !def.has_instance_scope() {
            return Err(tidb_terror::MysqlError::from_terror(
                &tidb_variable::variable_errors::ERR_LOCAL_VARIABLE
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            ));
        }
        if def.has_global_scope() {
            // A `ScopeGlobal|ScopeInstance` variable's one value is its row.
            return self.reset(name);
        }
        let key = name.to_ascii_lowercase();
        self.instances
            .lock()
            .expect("instance sysvar lock poisoned")
            .remove(&key);
        self.apply_set_global_hook(def.name, &self.registry_value(def));
        self.refresh_resolved();
        self.record_instance_mutation(InstanceMutation::Reset(key));
        Ok(())
    }

    /// Go `fetchTableValues`' rows seed a startup or storeless table.
    /// Once a live executor is bound, `rebuildSysVarCache` fetches from
    /// that executor again; callers must commit changes to the SQL table
    /// before rebuilding. Each GLOBAL variable's SetGlobal hook runs with
    /// the value read by the rebuild.
    ///
    /// Unlike [`Self::set`], this does not validate: a stored row already
    /// passed that validation when some earlier `SET GLOBAL` (Go's or this
    /// node's own) wrote it. A name this registry does not recognize is
    /// skipped rather than refused, the same forward/backward-compatibility
    /// stance `tidb_privilege::cluster_privilege_load` takes on a column or
    /// privilege name the running version does not know (Go's rebuild walks
    /// only `GetSysVars()`, so such a row never reaches its cache either).
    pub fn load_from_cluster<I: IntoIterator<Item = (String, String)>>(&self, rows: I) {
        let rows: HashMap<String, String> = rows
            .into_iter()
            .filter_map(|(name, value)| {
                let key = name.to_ascii_lowercase();
                // Go `rebuildSysVarCache` reads a row into the global cache
                // for a variable with GLOBAL scope and into the session cache
                // unless it `SkipInit`s; any other row (an INSTANCE variable's,
                // which `SET GLOBAL` also writes) reaches neither.
                get_sys_var(&key)
                    .is_some_and(|def| def.has_global_scope() || !def.skip_init())
                    .then_some((key, value))
            })
            .collect();
        *self.table.lock().expect("global sysvar lock poisoned") = rows;
        let _ = self.rebuild_sys_var_cache();
    }

    /// The `mysql.global_variables` rows this table holds (see the `table`
    /// field): what a cluster scratch copy's statement leaves to persist,
    /// and what an in-process write diffs to find the rows it changed.
    pub fn overrides(&self) -> HashMap<String, String> {
        self.table
            .lock()
            .expect("global sysvar lock poisoned")
            .clone()
    }

    /// Go `Domain.GetSessionCache`: a copy of the cache's session view, the
    /// values a new session copies into its own variables
    /// (`loadCommonGlobalVariablesIfNeeded`).
    fn session_cache(&self) -> HashMap<String, String> {
        self.cache
            .get_session_cache(&SysVarCacheRebuild(self))
            .unwrap_or_default()
    }

    /// A fresh table seeded from a cluster's stored
    /// `mysql.global_variables` rows -- the scratch copy a convergence node
    /// validates one `SET GLOBAL` against before persisting it, the same
    /// shape [`tidb_variable::privilege::PrivilegeRegistry`]'s cluster scratch table
    /// takes for an account statement.
    #[must_use]
    pub fn from_cluster_rows<I: IntoIterator<Item = (String, String)>>(rows: I) -> Self {
        let table = Self {
            instance_mutations: Some(Arc::default()),
            publishes_runtime_settings: false,
            ..Self::default()
        };
        table.load_from_cluster(rows);
        table
    }

    /// Go `rebuildSysVarCache`: publish a committed image and rebuild,
    /// retaining this node's INSTANCE-only overrides. A live cache reads
    /// its SQL table again; a startup/storeless cache reads `fresh`'s rows.
    ///
    /// Mirrors [`tidb_variable::privilege::PrivilegeRegistry::replace_from`]: this
    /// `mysql.global_variables` never contains the process-local INSTANCE
    /// tier. A startup or periodic cluster rebuild must therefore replace the
    /// persisted GLOBAL image without clearing settings written through
    /// `SET INSTANCE` on this node.
    pub fn replace_from(&self, fresh: &Self) {
        let rows = std::mem::take(&mut *fresh.table.lock().expect("global sysvar lock poisoned"));
        *self.table.lock().expect("global sysvar lock poisoned") = rows;
        let _ = self.rebuild_sys_var_cache();
    }

    /// Publishes only the named GLOBAL variables from `fresh`.
    ///
    /// The cluster writer uses this as its post-commit fallback when the
    /// durable whole-image reread fails. Applying only the statement's own
    /// changed names cannot erase a disjoint concurrent `SET GLOBAL`, while
    /// `set`/`reset` retain validation aliases and runtime-setting hooks.
    pub fn publish_global_changes_from(&self, fresh: &Self, changed: &[String]) {
        let desired = fresh.overrides();
        for name in changed {
            if get_sys_var(name).is_none() {
                // A newer peer may have stored a sysvar this binary does not
                // know. The cluster loader deliberately skips such rows; a
                // post-commit fallback must do the same instead of turning a
                // confirmed durable change into a process panic.
                continue;
            }
            match desired.get(name).cloned() {
                Some(value) => {
                    self.set(name, value)
                        .expect("the committed scratch table contains validated sysvars");
                }
                None => {
                    self.reset(name)
                        .expect("the committed plan contains registered sysvars");
                }
            }
        }
    }

    /// Replays the INSTANCE-only part of one committed cluster statement into
    /// this node's live table. Mutations retain source order so repeated
    /// assignments to one name have the same last-assignment-wins behavior as
    /// the statement that produced the scratch table.
    pub fn publish_instance_changes_from_if(
        &self,
        fresh: &Self,
        mut should_publish: impl FnMut(&str) -> bool,
    ) -> Vec<String> {
        let Some(mutations) = &fresh.instance_mutations else {
            return Vec::new();
        };
        let mutations = std::mem::take(
            &mut *mutations
                .lock()
                .expect("instance sysvar mutation lock poisoned"),
        );
        let mut published = Vec::new();
        for mutation in mutations {
            let name = match &mutation {
                InstanceMutation::Set(name, _) | InstanceMutation::Reset(name) => name,
            };
            if !should_publish(name) {
                continue;
            }
            match mutation {
                InstanceMutation::Set(name, value) => {
                    self.set_instance(&name, value)
                        .expect("the committed scratch table contains validated instance sysvars");
                    published.push(name);
                }
                InstanceMutation::Reset(name) => {
                    self.reset_instance(&name)
                        .expect("the committed scratch table contains registered instance sysvars");
                    published.push(name);
                }
            }
        }
        published
    }

    fn record_instance_mutation(&self, mutation: InstanceMutation) {
        if let Some(mutations) = &self.instance_mutations {
            mutations
                .lock()
                .expect("instance sysvar mutation lock poisoned")
                .push(mutation);
        }
    }

    fn is_memory_arbitration_setting(name: &str) -> bool {
        matches!(
            name,
            tidb_vardef::tidb_vars::TIDB_SERVER_MEMORY_LIMIT
                | tidb_vardef::tidb_vars::TIDB_SERVER_MEMORY_LIMIT_SESS_MIN_SIZE
                | tidb_vardef::tidb_vars::TIDB_MEM_ARBITRATOR_MODE
                | tidb_vardef::tidb_vars::TIDB_MEM_ARBITRATOR_SOFT_LIMIT
        )
    }
}

/// What Go's `rebuildSysVarCache` reaches through its `*Domain` receiver and
/// the system session it borrows, for one [`GlobalSysvars`].
///
/// boundary: Go `Domain.sysSessionPool` + `ExecRestrictedSQL(SELECT
/// variable_name, variable_value FROM mysql.global_variables)`. Live domains
/// read through their pool during rebuild; storeless and scratch tables
/// read their own backing table.
struct SysVarCacheRebuild<'a>(&'a GlobalSysvars);

impl crate::sysvar_cache::SysVarCacheDeps for SysVarCacheRebuild<'_> {
    fn restricted_sql_executor(&self) -> Box<dyn tidb_sqlexec::RestrictedSqlExecutor + '_> {
        Box::new(GlobalVariablesExecutor {
            executor: self.0.restricted_executor.0.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone(),
            table: Arc::clone(&self.0.table),
        })
    }

    fn sys_vars(&self) -> Vec<crate::sysvar_cache::SysVarSpec> {
        tidb_variable::sysvar::sys_vars()
            .into_iter()
            .map(|def| crate::sysvar_cache::SysVarSpec {
                name: def.name.to_owned(),
                value: self.0.registry_value(def),
                is_inited_from_config: self.0.is_inited_from_config(def.name),
                skip_init: def.skip_init(),
                has_global_scope: def.has_global_scope(),
                skip_sysvar_cache: def.skip_sysvar_cache(),
                has_set_global: def.set_global.is_some()
                    || self.0.has_registered_set_global_hook(def.name)
                    || GlobalSysvars::has_set_global_hook(def.name),
            })
            .collect()
    }

    fn is_starter(&self) -> bool {
        tidb_config_deploymode::is_starter()
    }

    fn max_allowed_packet(&self) -> u64 {
        tidb_config::config_tree::config::get_max_allowed_packet()
    }

    fn validate_with_relaxed_validation(
        &self,
        sv: &crate::sysvar_cache::SysVarSpec,
        value: &str,
    ) -> String {
        // Go `ValidateWithRelaxedValidation`: the normalized value, or the
        // value as given when validation refuses it.
        get_sys_var(&sv.name)
            .and_then(|def| def.validate_in_scope(value, SCOPE_GLOBAL).ok())
            .map_or_else(|| value.to_owned(), |validated| validated.value)
    }

    fn set_global(
        &self,
        sv: &crate::sysvar_cache::SysVarSpec,
        value: &str,
    ) -> Result<(), String> {
        // The URI is a process setting (design §6.3): a keyspace that owns its
        // vardef values never applies it, not even its default.
        if sv.name == tidb_vardef::tidb_vars::TIDB_CLOUD_STORAGE_URI
            && self.0.publishes_process_settings()
            && self.0.domain_hooks.load(std::sync::atomic::Ordering::SeqCst)
        {
            tidb_variable::cloud_storage::set_cloud_storage_uri(&tidb_gocontext::Context::background(), value)?;
        }
        self.0.apply_set_global_hook(&sv.name, value);
        Ok(())
    }

    // boundary: Go `Domain.infoCache.ReSize(SchemaVersionCacheLimit)` -- this
    // node has no infoschema version cache to resize; the cluster node reads
    // `tidb_schema_version_cache_limit` where it retains schema versions.
    fn resize_info_cache(&self) {}
}

#[cfg(test)]
mod tests;

/// Go `Domain.sysSessionPool`, held separately from the persisted values.
#[derive(Clone, Default)]
struct RestrictedExecutor(Arc<RwLock<Option<Arc<dyn tidb_sqlexec::RestrictedSqlExecutor>>>>);
impl std::fmt::Debug for RestrictedExecutor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RestrictedExecutor")
    }
}

/// Go `fetchTableValues`' executor. Storeless/scratch tables own these rows;
/// live domains delegate to their system session pool on every invocation.
struct GlobalVariablesExecutor {
    executor: Option<Arc<dyn tidb_sqlexec::RestrictedSqlExecutor>>,
    table: Arc<Mutex<HashMap<String, String>>>,
}
impl tidb_sqlexec::RestrictedSqlExecutor for GlobalVariablesExecutor {
    /// Go `sqlexec.RestrictedSQLExecutor.ParseWithParams`.
    fn parse_with_params(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        sql: &str,
        args: &[tidb_sqlescape::SqlArg<'_>],
    ) -> tidb_sqlexec::Result<tidb_ast::Stmt> {
        if let Some(exec) = &self.executor {
            return exec.parse_with_params(context, sql, args);
        }
        Err("storeless global variables reader only executes fetchTableValues".into())
    }
    /// Go `sqlexec.RestrictedSQLExecutor.ExecRestrictedStmt`.
    fn exec_restricted_stmt(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        stmt: &tidb_ast::Stmt,
        options: &[tidb_sqlexec::OptionFuncAlias],
    ) -> tidb_sqlexec::Result<(
        Vec<Vec<tidb_datatype::Datum>>,
        Vec<tidb_resolve::ResultFieldRef>,
    )> {
        self.exec_restricted_sql(
            context,
            options,
            std::str::from_utf8(stmt.original_text())?,
            &[],
        )
    }
    /// Go `sqlexec.RestrictedSQLExecutor.ExecRestrictedSQL`.
    fn exec_restricted_sql(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        options: &[tidb_sqlexec::OptionFuncAlias],
        sql: &str,
        args: &[tidb_sqlescape::SqlArg<'_>],
    ) -> tidb_sqlexec::Result<(
        Vec<Vec<tidb_datatype::Datum>>,
        Vec<tidb_resolve::ResultFieldRef>,
    )> {
        if let Some(exec) = &self.executor {
            let result = exec.exec_restricted_sql(context, options, sql, args)?;
            // Keep the table mirror used to form SET GLOBAL's scratch image
            // in sync with this successful read, under the rebuild lock.
            let mut table = self.table.lock().expect("global sysvar lock poisoned");
            table.clear();
            for row in &result.0 {
                if let (Some(name), Some(value)) = (
                    row.first().and_then(tidb_datatype::Datum::as_raw_bytes),
                    row.get(1).and_then(tidb_datatype::Datum::as_raw_bytes),
                ) {
                    let name = String::from_utf8_lossy(name).to_ascii_lowercase();
                    // Go rebuildSysVarCache: INSTANCE-only rows reach
                    // neither cache. Preserve load_from_cluster's filter
                    // in the mirror used to form a transaction's scratch.
                    if get_sys_var(&name)
                        .is_some_and(|def| def.has_global_scope() || !def.skip_init())
                    {
                        table.insert(name, String::from_utf8_lossy(value).into_owned());
                    }
                }
            }
            return Ok(result);
        }
        if sql != crate::sysvar_cache::SYSVAR_TABLE_QUERY || !args.is_empty() || !options.is_empty()
        {
            return Err("storeless global variables reader only executes fetchTableValues".into());
        }
        Ok((
            self.table
                .lock()
                .expect("global sysvar lock poisoned")
                .iter()
                .map(|(name, value)| {
                    vec![
                        tidb_datatype::Datum::new_string_datum(name.clone()),
                        tidb_datatype::Datum::new_string_datum(value.clone()),
                    ]
                })
                .collect(),
            Vec::new(),
        ))
    }
}
