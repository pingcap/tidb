// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/domain/crossks/global_vars.go`: the global variables of a target
//! keyspace.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use tidb_datatype::Datum;
use tidb_domain::global_sysvars::GlobalSysvars;
use tidb_domain::sysvar_cache;
use tidb_gocontext::GoContext as _;
use tidb_gocontext::Context;
use tidb_goruntime::chan::{self, Receiver, Sender};
use tidb_goruntime::sync::{Mutex, RwLock};
use tidb_pd_client::{EtcdClient, WatchOptions, SYSVAR_UPDATE_KEY};
use tidb_sqlescape::SqlArg;
use tidb_syssession::{Pool, SessionContext, SysSessionError};
use tidb_variable::sysvar::{find_sys_var, find_sys_var_for_global_read, SCOPE_GLOBAL};
use tidb_variable::{GlobalSysvarAccessor, GlobalVarAccessor, VarError};

/// Go `globalVarCacheRefreshInterval`, the same as the sysvar cache of a
/// Domain.
const GLOBAL_VAR_CACHE_REFRESH_INTERVAL: Duration = Duration::from_secs(30);

type Values = Arc<HashMap<String, String>>;

/// Go `globalVarCache`: the global variable accessor of the sessions of a
/// runtime, which have no Domain to read global variables, and only read
/// them. Like the sysvar cache of a Domain, it loads the variables through a
/// session of the pool, but it never applies them to this instance. It loads
/// them on the first read, and from then on reloads them in the background
/// periodically and when a TiDB of the keyspace notifies a change, keeping
/// the old values if a reload fails. A runtime that never reads them never
/// queries or watches etcd.
///
/// It only covers the reads by name (Go: through the `GlobalVarsAccessor`). A
/// variable with a `GetGlobal` hook, and the typed and the registry-index
/// reads that stand for Go's `vardef` values, see the value of this
/// `instance`, since they assume that an instance serves only one keyspace.
pub struct GlobalVarCache<C: SessionContext + ?Sized + 'static> {
    ctx: Context,
    ks: String,
    /// The pool, whose sessions hold this cache.
    pool: OnceLock<Weak<dyn Pool<C>>>,
    etcd_cli: Option<Arc<EtcdClient>>,
    instance: GlobalSysvars,
    /// Go `firstLoaded`: closed when the cache is first loaded, which starts
    /// the refresh.
    first_loaded: Receiver<()>,
    loaded_once: Mutex<Option<Sender<()>>>,
    /// Go `loadMu`: serializes loads, so that an earlier load cannot
    /// overwrite a later one.
    load_mu: Mutex<()>,
    global: RwLock<Option<Values>>,
}

impl<C: SessionContext + ?Sized + 'static> std::fmt::Debug for GlobalVarCache<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GlobalVarCache").field("ks", &self.ks).finish_non_exhaustive()
    }
}

impl<C: SessionContext + ?Sized + 'static> GlobalVarCache<C> {
    /// Go `newGlobalVarCache`, before the pool whose sessions read it exists
    /// (see [`Self::set_pool`]).
    #[must_use]
    pub fn new(ctx: Context, ks: String, etcd_cli: Option<Arc<EtcdClient>>, instance: GlobalSysvars) -> Self {
        let (loaded, first_loaded) = chan::bounded(0);
        Self {
            ctx,
            ks,
            pool: OnceLock::new(),
            etcd_cli,
            instance,
            first_loaded,
            loaded_once: Mutex::new(Some(loaded)),
            load_mu: Mutex::new(()),
            global: RwLock::new(None),
        }
    }

    /// Go `globalVarCache.pool`.
    pub fn set_pool(&self, pool: Weak<dyn Pool<C>>) {
        let _ = self.pool.set(pool);
    }

    /// The variables of this instance.
    #[must_use]
    pub fn instance(&self) -> &GlobalSysvars {
        &self.instance
    }

    /// What Go's test export of the session manager answers: whether a first read
    /// started the refresh.
    #[must_use]
    pub fn refresh_started(&self) -> bool {
        self.loaded_once.lock().unwrap_or_else(std::sync::PoisonError::into_inner).is_none()
    }

    /// Go `globalVarCache.get`.
    fn value(&self, name: &str) -> Result<Option<String>, String> {
        let global = match self.cached() {
            Some(global) => global,
            None => {
                let global = self.load_if_empty()?;
                self.loaded_once.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
                global
            }
        };
        Ok(global.get(name).cloned())
    }

    fn cached(&self) -> Option<Values> {
        self.global.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
    }

    /// Go `loadIfEmpty`: loads the cache unless another reader loaded it
    /// while this one waited for the lock, so that readers of a cold cache
    /// load it only once.
    fn load_if_empty(&self) -> Result<Values, String> {
        let _load = self.load_mu.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        match self.cached() {
            Some(global) => Ok(global),
            None => self.load_locked(),
        }
    }

    /// Go `load`: reloads the cache. A failed load keeps the cache.
    ///
    /// The session that loads the cache reads global variables from the cache
    /// too, so the query must not read any global variable by name, or it
    /// waits for the lock that it holds. The sysvar cache of a Domain relies
    /// on the same.
    ///
    /// # Errors
    /// The variables cannot be read.
    pub fn load(&self) -> Result<Values, String> {
        let _load = self.load_mu.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        self.load_locked()
    }

    fn load_locked(&self) -> Result<Values, String> {
        let rows = self.query(sysvar_cache::SYSVAR_TABLE_QUERY, &[])?;
        let (_, mut global) = self.instance.sys_var_cache_values(sysvar_cache::table_contents(&rows));
        for (name, value) in &mut global {
            let Ok(def) = find_sys_var(name) else { continue };
            // A value written by an earlier version may not fit the variable.
            *value = def
                .normalize_by_type(value, SCOPE_GLOBAL, None)
                .unwrap_or_else(|_| self.instance.registry_value(def));
        }
        let global = Arc::new(global);
        *self.global.write().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Arc::clone(&global));
        Ok(global)
    }

    /// Go `globalVarCache.query`.
    fn query(&self, sql: &str, args: &[SqlArg<'_>]) -> Result<Vec<Vec<Datum>>, String> {
        let pool = self.pool.get().and_then(Weak::upgrade).ok_or("the session pool is closed")?;
        let ctx = tidb_kv::with_internal_source_type(&self.ctx, tidb_kv::INTERNAL_TXN_SYS_VAR);
        let session = pool.get().map_err(|error| error.to_string())?;
        let rows = session.with_session_context(|sctx| {
            sctx.restricted_sql_executor()
                .exec_restricted_sql(&ctx, &[Arc::new(tidb_sqlexec::exec_option_use_cur_session)], sql, args)
                .map(|(rows, _)| rows)
                .map_err(|error| SysSessionError::new(error.to_string()))
        });
        pool.put(&session);
        rows.map_err(|error| error.to_string())
    }

    /// Go `refreshLoop`: reloads the cache until the runtime ends, starting
    /// when the cache is first loaded. It follows
    /// `Domain.LoadSysVarCacheLoop`.
    pub fn refresh_loop(&self) {
        tidb_goruntime::select! {
            recv(self.ctx.done()) -> _ => return,
            recv(self.first_loaded) -> _ => {}
        }
        let logger = tidb_logutil::bg_logger().with_fields(&[tidb_log::Field::string("targetKS", &self.ks)]);
        let watch = || match &self.etcd_cli {
            Some(etcd_cli) => etcd_cli.watch(&self.ctx, SYSVAR_UPDATE_KEY, WatchOptions::default()),
            None => chan::never().into(),
        };
        let mut watch_ch = watch();
        let mut count: u32 = 0;
        loop {
            let watching = tidb_goruntime::select! {
                recv(self.ctx.done()) -> _ => return,
                recv(watch_ch) -> response => response.is_ok(),
                recv(chan::after(GLOBAL_VAR_CACHE_REFRESH_INTERVAL)) -> _ => true,
            };
            if !watching {
                logger.warn("global variable cache watch channel closed", &[]);
                watch_ch = watch();
                count += 1;
                if count > 10 {
                    tidb_goruntime::select! {
                        recv(self.ctx.done()) -> _ => return,
                        recv(chan::after(Duration::from_secs(u64::from(count)))) -> _ => {}
                    }
                }
                continue;
            }
            count = 0;
            if let Err(error) = self.load() {
                logger.warn("reload global variable cache failed", &[tidb_logutil::zap_error(error)]);
            }
        }
    }

    /// Go `GetTiDBTableValue`.
    fn get_tidb_table_value(&self, name: &str) -> Result<String, String> {
        let rows = self.query(
            "SELECT VARIABLE_VALUE FROM %n.%n WHERE VARIABLE_NAME=%?",
            &[SqlArg::from("mysql"), SqlArg::from("tidb"), SqlArg::string(name.as_bytes())],
        )?;
        sysvar_cache::tidb_table_value(name, &rows).map_err(|error| error.to_string())
    }

    fn err_read_only(&self, name: &str) -> VarError {
        VarError::unknown(format!("cannot set {name} from a session of the runtime of keyspace {}", self.ks))
    }
}

impl<C: SessionContext + ?Sized + 'static> GlobalSysvarAccessor for GlobalVarCache<C> {
    fn get_global_sysvar(&self, name: &str) -> Option<String> {
        self.get(name).ok()
    }
}

impl<C: SessionContext + ?Sized + 'static> GlobalVarAccessor for GlobalVarCache<C> {
    /// Go `GetGlobalSysVar`: an error when the cache fails to load.
    fn get(&self, name: &str) -> Result<String, VarError> {
        let def = find_sys_var(name)?;
        let value = self.value(def.name).map_err(VarError::unknown)?;
        // A variable registered after the last load is not cached yet.
        Ok(value.unwrap_or_else(|| self.instance.registry_value(def)))
    }

    /// Go `SysVar.GetGlobalFromHook`: a `GetGlobal` hook reads this instance,
    /// except that of a GC variable, which reads the target's `mysql.tidb`
    /// through this accessor.
    fn get_for_global_scope(&self, name: &str) -> Result<String, VarError> {
        let def = find_sys_var_for_global_read(name)?;
        if let Some(value) = tidb_variable::sysvar::get_gc_global(def.name, |row| self.get_tidb_table_value(row)) {
            return Ok(value);
        }
        if self.instance.has_get_global(def) {
            return self.instance.get_for_global_scope(name);
        }
        self.get(name)
    }

    fn get_by_registry_index(&self, index: usize) -> Result<String, VarError> {
        self.instance.get_by_registry_index(index)
    }

    /// Go `SetGlobalSysVar`.
    fn set_with_time_zone(
        &self,
        name: &str,
        _value: String,
        _zone: &tidb_datatype::SessionTimeZone,
    ) -> Result<(), VarError> {
        Err(self.err_read_only(name))
    }

    fn set_instance_sys_var(&self, name: &str, _value: String) -> Result<(), VarError> {
        Err(self.err_read_only(name))
    }

    fn reset(&self, name: &str) -> Result<(), VarError> {
        Err(self.err_read_only(name))
    }

    fn reset_instance(&self, name: &str) -> Result<(), VarError> {
        Err(self.err_read_only(name))
    }

    /// The factory of these sessions marks the common global variables loaded,
    /// so none is copied; a session that reads them would start from this
    /// instance's.
    fn session_cache(&self) -> HashMap<String, String> {
        GlobalVarAccessor::session_cache(&self.instance)
    }

    fn overrides(&self) -> HashMap<String, String> {
        self.instance.overrides()
    }

    fn statement_memory_policy(&self) -> (tidb_vardef::OomAction, bool) {
        self.instance.statement_memory_policy()
    }

    fn check_mb4_value_in_utf8(&self) -> bool {
        self.instance.check_mb4_value_in_utf8()
    }

    fn enable_check_constraint(&self) -> bool {
        self.instance.enable_check_constraint()
    }

    fn resource_control_enabled(&self) -> bool {
        self.instance.resource_control_enabled()
    }

    fn resource_control_strict_mode(&self) -> bool {
        self.instance.resource_control_strict_mode()
    }

    fn restricted_read_only(&self) -> bool {
        self.instance.restricted_read_only()
    }

    fn super_read_only(&self) -> bool {
        self.instance.super_read_only()
    }

    fn enable_instance_plan_cache(&self) -> bool {
        self.instance.enable_instance_plan_cache()
    }

    fn prepared_plan_cache_memory_monitor(&self) -> bool {
        self.instance.prepared_plan_cache_memory_monitor()
    }

    fn prepared_plan_cache_memory_guard_ratio(&self) -> f64 {
        self.instance.prepared_plan_cache_memory_guard_ratio()
    }

    fn enable_slow_log(&self) -> bool {
        self.instance.enable_slow_log()
    }

    fn slow_log_threshold(&self) -> i64 {
        self.instance.slow_log_threshold()
    }

    fn query_log_max_len(&self) -> i32 {
        self.instance.query_log_max_len()
    }

    fn enable_noop_variables(&self) -> bool {
        self.instance.enable_noop_variables()
    }
}
