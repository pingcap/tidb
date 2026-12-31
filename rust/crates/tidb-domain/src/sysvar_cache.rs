// Copyright 2025 PingCAP, Inc.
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

//! Go `pkg/domain/sysvar_cache.go`: the system variables of
//! `mysql.global_variables`, held as the values a new session copies and as
//! the values `@@global` reads. Go's `*Domain` methods are methods of
//! [`GlobalSysvars`], which holds what they read of the domain.
//!
//! Two behaviors of Go to keep in mind: the cache serves the table's value
//! while `SetGlobal` receives the validated one, and a `SetGlobal` that fails
//! is logged while its variable is cached all the same.

use std::collections::HashMap;

use tidb_goruntime::sync::{Mutex, RwLock};
use tidb_vardef::sysvar::MAX_ALLOWED_PACKET;
use tidb_variable::sysvar::{SysVarDef, SCOPE_GLOBAL};

use crate::global_sysvars::GlobalSysvars;

/// The one query `fetchTableValues` runs.
pub const SYSVAR_TABLE_QUERY: &str =
    "SELECT variable_name, variable_value FROM mysql.global_variables";

/// Errors this module can produce.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SysVarCacheError {
    /// Go `variable.ErrUnknownSystemVar.GenWithStackByArgs(name)` (1193).
    UnknownSystemVar(String),
    /// Any error surfaced by the restricted SQL executor. Go propagates the
    /// executor's own `error` untouched; the text is carried through here.
    Exec(String),
}

impl SysVarCacheError {
    /// The Go error this raises, `None` for the executor's own error.
    #[must_use]
    pub fn to_terror(&self) -> Option<tidb_terror::TerrorError> {
        match self {
            Self::UnknownSystemVar(name) => Some(
                tidb_variable::variable_errors::ERR_UNKNOWN_SYSTEM_VAR
                    .gen_with_stack_by_args(&[name.as_str().into()]),
            ),
            Self::Exec(_) => None,
        }
    }

    /// The MySQL error code, where there is one.
    #[must_use]
    pub fn code(&self) -> Option<u16> {
        self.to_terror().map(|error| error.to_sql_error().code)
    }
}

impl std::fmt::Display for SysVarCacheError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match (self.to_terror(), self) {
            (Some(error), _) => f.write_str(error.message()),
            (None, Self::Exec(msg)) => f.write_str(msg),
            (None, Self::UnknownSystemVar(_)) => unreachable!("an unknown variable is Go's error"),
        }
    }
}

impl std::error::Error for SysVarCacheError {}

/// Go `row.GetString(index)`.
fn text(row: &[tidb_datatype::Datum], index: usize) -> String {
    row.get(index)
        .and_then(tidb_datatype::Datum::as_raw_bytes)
        .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
        .unwrap_or_default()
}

/// The rows of [`SYSVAR_TABLE_QUERY`] by variable name.
#[must_use]
pub fn table_contents(rows: &[Vec<tidb_datatype::Datum>]) -> HashMap<String, String> {
    rows.iter().map(|row| (text(row, 0), text(row, 1))).collect()
}

/// The answer of Go `GlobalVarAccessor.GetTiDBTableValue` for the row `name`
/// of `mysql.tidb`, from the values its query selected.
///
/// # Errors
/// There is no such row.
pub fn tidb_table_value(name: &str, rows: &[Vec<tidb_datatype::Datum>]) -> Result<String, SysVarCacheError> {
    match rows.first() {
        Some(row) => Ok(text(row, 0)),
        None => Err(SysVarCacheError::Exec(format!("{name} not found in mysql.tidb"))),
    }
}

/// Go `overrideSysVarWithConfig`: the config's `max_allowed_packet` replaces
/// the table's, if the table has it.
fn override_sys_var_with_config(table_content: &mut HashMap<String, String>, max_allowed_packet: u64) {
    if let Some(value) = table_content.get_mut(MAX_ALLOWED_PACKET) {
        *value = max_allowed_packet.to_string();
    }
}

/// Go `sysVarCache`: system variables split into session and global views.
#[derive(Debug, Default)]
pub(crate) struct SysVarCache {
    /// Go's `syncutil.RWMutex` guarding `global` and `session`.
    maps: RwLock<CacheMaps>,
    /// Go `rebuildLock`: only one rebuild at a time, so an earlier
    /// `fetchTableValues` that finishes last cannot clobber a later one.
    rebuild_lock: Mutex<()>,
}

#[derive(Debug, Default)]
struct CacheMaps {
    /// Go `global`.
    global: HashMap<String, String>,
    /// Go `session`.
    session: HashMap<String, String>,
}

impl SysVarCache {
    fn read(&self) -> tidb_goruntime::sync::RwLockReadGuard<'_, CacheMaps> {
        self.maps.read().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl GlobalSysvars {
    /// Go `rebuildSysVarCacheIfNeeded`.
    fn rebuild_sys_var_cache_if_needed(&self) -> Result<(), SysVarCacheError> {
        let cache_needs_rebuild = {
            let maps = self.cache.read();
            maps.session.is_empty() || maps.global.is_empty()
        };
        if !cache_needs_rebuild {
            return Ok(());
        }
        tidb_logutil::bg_logger().warn("sysvar cache is empty, triggering rebuild", &[]);
        self.rebuild_sys_var_cache_maps().inspect_err(|error| {
            tidb_logutil::bg_logger().error("rebuilding sysvar cache failed", &[tidb_log::Field::string("error", error.to_string())]);
        })
    }

    /// Go `Domain.GetSessionCache`: a copy of the session view, which a new
    /// session copies into its own variables.
    ///
    /// # Errors
    /// The cache is empty and its rebuild fails.
    pub fn get_session_cache(&self) -> Result<HashMap<String, String>, SysVarCacheError> {
        self.rebuild_sys_var_cache_if_needed()?;
        Ok(self.cache.read().session.clone())
    }

    /// Go `Domain.GetGlobalVar`: one global value out of the cache.
    ///
    /// # Errors
    /// The cache is empty and its rebuild fails, or no variable of global
    /// scope has the name.
    pub fn get_global_var(&self, name: &str) -> Result<String, SysVarCacheError> {
        self.rebuild_sys_var_cache_if_needed()?;
        if let Some(value) = self.cache.read().global.get(name) {
            return Ok(value.clone());
        }
        tidb_logutil::bg_logger().warn("could not find key in global cache", &[tidb_log::Field::string("name", name)]);
        Err(SysVarCacheError::UnknownSystemVar(name.to_owned()))
    }

    /// Go `fetchTableValues`: the rows of `mysql.global_variables`, which
    /// [`Self::overrides`] answers from then on. A table without a store holds
    /// the rows itself.
    fn fetch_table_values(&self) -> Result<HashMap<String, String>, SysVarCacheError> {
        let Some(exec) = self.restricted_sql_executor() else {
            return Ok(self.overrides());
        };
        let ctx = tikv_client::util::with_internal_source_type(
            &tikv_client::trace::TraceContext::new(),
            tidb_kv::INTERNAL_TXN_SYS_VAR,
        );
        let (rows, _) = exec
            .exec_restricted_sql(&ctx, &[], SYSVAR_TABLE_QUERY, &[])
            .map_err(|error| SysVarCacheError::Exec(error.to_string()))?;
        let contents = table_contents(&rows);
        self.set_overrides(contents.clone());
        Ok(contents)
    }

    /// Go `variable.SysVarCacheValues`: the values that a sysvar cache keeps for
    /// new sessions and for the global scope, given the rows of
    /// `mysql.global_variables`. A sysvar initialized from config keeps the value
    /// of this instance. On Starter, it also replaces `max_allowed_packet` in
    /// `table_contents` with the config value.
    #[must_use]
    pub fn sys_var_cache_values(
        &self,
        mut table_contents: HashMap<String, String>,
    ) -> (HashMap<String, String>, HashMap<String, String>) {
        if tidb_config_deploymode::is_starter() {
            override_sys_var_with_config(&mut table_contents, tidb_config::config_tree::config::get_max_allowed_packet());
        }
        let (mut session, mut global) = (HashMap::new(), HashMap::new());
        for sv in tidb_variable::sysvar::sys_vars() {
            let value = match table_contents.get(sv.name) {
                Some(value) if !self.is_inited_from_config(sv.name) => value.clone(),
                _ => self.registry_value(sv),
            };
            // The session cache stores non-skippable variables, which
            // essentially means session scope. For historical purposes there
            // are some globals, but these should eventually be removed.
            if !sv.skip_init() {
                session.insert(sv.name.to_owned(), value.clone());
            }
            if sv.has_global_scope() {
                global.insert(sv.name.to_owned(), value);
            }
        }
        (session, global)
    }

    /// Go `rebuildSysVarCache`, to the maps. The caller refreshes the image
    /// derived from them.
    pub(crate) fn rebuild_sys_var_cache_maps(&self) -> Result<(), SysVarCacheError> {
        // Only one rebuild can be in progress at a time, this prevents a lost
        // update race where an earlier fetchTableValues() finishes last.
        let _rebuild = self.cache.rebuild_lock.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let (session, global) = self.sys_var_cache_values(self.fetch_table_values()?);
        for sv in tidb_variable::sysvar::sys_vars() {
            // SET GLOBAL only calls the SetGlobal func on the calling
            // instances. This ensures it is run on all tidb servers. This does
            // not apply to INSTANCE scoped vars.
            let Some(value) = global.get(sv.name).filter(|_| self.has_set_global(sv) && !sv.skip_sysvar_cache()) else {
                continue;
            };
            if let Err(error) = self.load_global(sv, &validate_with_relaxed_validation(sv, value)) {
                tidb_logutil::bg_logger()
                    .error(&format!("load global variable {} error", sv.name), &[tidb_log::Field::string("error", error)]);
            }
        }
        tidb_logutil::bg_logger().debug("rebuilding sysvar cache", &[]);
        *self.cache.maps.write().unwrap_or_else(std::sync::PoisonError::into_inner) = CacheMaps { global, session };
        tidb_vardef::SYS_VAR_CACHE_LOADED.store(true, std::sync::atomic::Ordering::SeqCst);
        // Go resizes `infoCache` here: the node reads
        // `tidb_schema_version_cache_limit` where it retains schema versions.
        Ok(())
    }
}

/// Go `SysVar.ValidateWithRelaxedValidation` for the global scope: the
/// normalized value, or the value as given when validation refuses it.
fn validate_with_relaxed_validation(sv: &SysVarDef, value: &str) -> String {
    sv.validate_in_scope(value, SCOPE_GLOBAL).unwrap_or_else(|_| value.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tidb_vardef::tidb_vars::TIDB_SCHEMA_VERSION_CACHE_LIMIT as LIMIT;

    fn rows(rows: &[(&str, &str)]) -> Vec<(String, String)> {
        rows.iter().map(|(name, value)| ((*name).to_owned(), (*value).to_owned())).collect()
    }

    #[test]
    fn override_only_fires_when_the_row_exists() {
        let mut contents = HashMap::new();
        override_sys_var_with_config(&mut contents, 4096);
        assert!(contents.is_empty());
        contents.insert(MAX_ALLOWED_PACKET.to_owned(), "1024".to_owned());
        override_sys_var_with_config(&mut contents, 4096);
        assert_eq!(contents[MAX_ALLOWED_PACKET], "4096");
    }

    #[test]
    fn a_config_value_beats_the_table_which_beats_the_default() {
        let globals = GlobalSysvars::new();
        globals.set_instance_var("net_write_timeout", "77".to_owned());
        globals.load_from_cluster(rows(&[("net_write_timeout", "5"), ("wait_timeout", "123")]));
        assert_eq!(globals.get_global_var("net_write_timeout").unwrap(), "77");
        assert_eq!(globals.get_global_var("wait_timeout").unwrap(), "123");
        assert_eq!(globals.get_global_var("interactive_timeout").unwrap(), "28800");
    }

    #[test]
    fn each_view_has_the_variables_of_its_scope() {
        let globals = GlobalSysvars::new();
        let session = globals.get_session_cache().unwrap();
        for sv in tidb_variable::sysvar::sys_vars() {
            assert_eq!(session.contains_key(sv.name), !sv.skip_init(), "{}", sv.name);
            assert_eq!(globals.cache.read().global.contains_key(sv.name), sv.has_global_scope(), "{}", sv.name);
        }
    }

    /// Go assigns the cache before `ValidateWithRelaxedValidation` runs, and
    /// only logs a `SetGlobal` that fails.
    #[test]
    fn the_cache_keeps_the_stored_value_and_the_hook_gets_the_validated_one() {
        let globals = GlobalSysvars::new();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&calls);
        globals.register_set_global_hook(LIMIT, Arc::new(move |value| {
            seen.lock().unwrap().push(value.to_owned());
            Err("refused".into())
        }));
        globals.load_from_cluster(rows(&[(LIMIT, "999999")]));
        assert_eq!(globals.get_global_var(LIMIT).unwrap(), "999999");
        assert_eq!(calls.lock().unwrap().last().unwrap(), "255");
    }

    #[test]
    fn a_failed_fetch_leaves_the_previous_cache_intact() {
        let globals = GlobalSysvars::new();
        globals.load_from_cluster(rows(&[("wait_timeout", "123")]));
        let exec = Arc::new(tidb_sqlexec_mock::MockRestrictedSqlExecutor::new());
        globals.set_restricted_sql_executor(exec.clone());
        exec.expect().exec_restricted_sql(|_, options, sql, arguments| {
            assert!(options.is_empty() && arguments.is_empty());
            assert_eq!(sql, SYSVAR_TABLE_QUERY);
            Err("down".into())
        });
        assert_eq!(globals.rebuild_sys_var_cache(), Err(SysVarCacheError::Exec("down".to_owned())));
        // The populated cache is read without another fetch.
        assert_eq!(globals.get_global_var("wait_timeout").unwrap(), "123");
        exec.expect().exec_restricted_sql(|_, _, _, _| {
            let row = |value| vec![tidb_datatype::Datum::new_string_datum("wait_timeout"), tidb_datatype::Datum::new_string_datum(value)];
            Ok((vec![row("1"), row("456")], Vec::new()))
        });
        globals.rebuild_sys_var_cache().unwrap();
        assert_eq!(globals.get_global_var("wait_timeout").unwrap(), "456");
        assert_eq!(globals.overrides(), rows(&[("wait_timeout", "456")]).into_iter().collect());
        exec.verify();
    }

    #[test]
    fn unknown_var_reports_1193() {
        let error = GlobalSysvars::new().get_global_var("nope").unwrap_err();
        assert_eq!(error, SysVarCacheError::UnknownSystemVar("nope".to_owned()));
        assert_eq!(error.code(), Some(1193));
    }
}
