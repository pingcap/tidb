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

//! Go `variable.GlobalVarAccessor` (`pkg/sessionctx/variable/variable.go`)
//! and its test double `MockGlobalAccessor` (`mock_globalaccessor.go`).
//!
//! `SessionVars.GlobalVarsAccessor` is how a session reads and writes the
//! GLOBAL and INSTANCE tiers. `variable` only names the interface: the
//! session installs itself (`session.go` `createSession`), which answers
//! from the domain's sysvar cache (`tidb_domain::global_sysvars`), and a mock
//! context installs the mock.

use std::collections::HashMap;
use tidb_goruntime::sync::Mutex;

use crate::sysvar::{get_sys_var, sys_var_index_lookup};
use crate::VarError;

/// Go `variable.GlobalVarAccessor`, with the typed reads this tier serves
/// from the same object where Go loads `vardef` atomics.
pub trait GlobalVarAccessor: crate::GlobalSysvarAccessor + std::fmt::Debug {
    /// The keyspace's own values of the vardef global statics, when its
    /// runtime owns them (multi-keyspace design §6.3); `None` is the process
    /// statics.
    fn vardef(&self) -> Option<std::sync::Arc<tidb_vardef::VardefSnapshot>> {
        None
    }

    /// Go `GetGlobalSysVar`.
    ///
    /// # Errors
    /// An unknown variable.
    fn get(&self, name: &str) -> Result<String, VarError>;

    /// Go `GetGlobalSysVar` as `@@global.x` reads it: 1238 for a variable
    /// with no GLOBAL (or INSTANCE) scope.
    ///
    /// # Errors
    /// An unknown variable, or one with no global copy.
    fn get_for_global_scope(&self, name: &str) -> Result<String, VarError>;

    /// The node-tier value of the registry's `index`th variable.
    ///
    /// # Errors
    /// What reading it reports.
    fn get_by_registry_index(&self, index: usize) -> Result<String, VarError>;

    /// Go `SetGlobalSysVar`, validated under `zone`; `true` when the stored
    /// value changed.
    ///
    /// # Errors
    /// Go's scope and validation errors.
    fn set_with_time_zone(
        &self,
        name: &str,
        value: String,
        zone: &tidb_datatype::SessionTimeZone,
    ) -> Result<bool, VarError>;

    /// Go `SetInstanceSysVar`.
    ///
    /// # Errors
    /// Go's scope and validation errors.
    fn set_instance(&self, name: &str, value: String) -> Result<bool, VarError>;

    /// `SET GLOBAL name = DEFAULT`.
    ///
    /// # Errors
    /// Go's scope errors.
    fn reset(&self, name: &str) -> Result<(), VarError>;

    /// `SET INSTANCE name = DEFAULT`.
    ///
    /// # Errors
    /// Go's scope errors.
    fn reset_instance(&self, name: &str) -> Result<(), VarError>;

    /// Go `Domain.GetSessionCache`: the values a new session starts from.
    fn session_cache(&self) -> HashMap<String, String>;

    /// The stored `mysql.global_variables` rows.
    fn overrides(&self) -> HashMap<String, String>;

    /// Go's typed `vardef.OOMAction` and `vardef.EnableTmpStorageOnOOM`.
    fn statement_memory_policy(&self) -> (tidb_vardef::OomAction, bool);

    /// Go's `CheckMb4ValueInUTF8` instance setting.
    fn check_mb4_value_in_utf8(&self) -> bool;

    /// Go's typed `vardef.EnableCheckConstraint`.
    fn enable_check_constraint(&self) -> bool;

    /// Go's typed `vardef.EnableResourceControl`.
    fn resource_control_enabled(&self) -> bool;

    /// Go's typed `vardef.EnableResourceControlStrictMode`.
    fn resource_control_strict_mode(&self) -> bool;

    /// Go's typed `vardef.RestrictedReadOnly` (`tidb_restricted_read_only`).
    fn restricted_read_only(&self) -> bool {
        self.get(tidb_vardef::tidb_vars::TIDB_RESTRICTED_READ_ONLY)
            .is_ok_and(|value| value.eq_ignore_ascii_case("on") || value == "1")
    }

    /// Go's typed `vardef.VarTiDBSuperReadOnly` (`tidb_super_read_only`).
    fn super_read_only(&self) -> bool {
        self.get(tidb_vardef::tidb_vars::TIDB_SUPER_READ_ONLY)
            .is_ok_and(|value| value.eq_ignore_ascii_case("on") || value == "1")
    }

    /// Go's typed `tidb_enable_instance_plan_cache` global switch.
    fn enable_instance_plan_cache(&self) -> bool {
        self.get("tidb_enable_instance_plan_cache")
            .is_ok_and(|value| value == "ON" || value == "1")
    }

    /// Go's typed `tidb_enable_prepared_plan_cache_memory_monitor` global.
    fn prepared_plan_cache_memory_monitor(&self) -> bool {
        self.get("tidb_enable_prepared_plan_cache_memory_monitor")
            .map_or(true, |value| value.eq_ignore_ascii_case("ON") || value == "1")
    }

    /// Go's `vardef.PreparedPlanCacheMemoryGuardRatio`.
    fn prepared_plan_cache_memory_guard_ratio(&self) -> f64 {
        self.get("tidb_prepared_plan_cache_memory_guard_ratio")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(tidb_vardef::defaults::DEF_TIDB_PREP_PLAN_CACHE_MEMORY_GUARD_RATIO)
    }

    /// Go's typed `tidb_enable_slow_log` instance switch.
    fn enable_slow_log(&self) -> bool {
        self.get(tidb_vardef::tidb_vars::TIDB_ENABLE_SLOW_LOG)
            .is_ok_and(|value| value.eq_ignore_ascii_case("on") || value == "1")
    }

    /// Go's typed `tidb_slow_log_threshold` instance setting (milliseconds).
    fn slow_log_threshold(&self) -> i64 {
        self.get(tidb_vardef::tidb_vars::TIDB_SLOW_LOG_THRESHOLD)
            .ok()
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(300)
    }

    /// Go's typed `vardef.QueryLogMaxLen` (`tidb_query_log_max_len`).
    fn query_log_max_len(&self) -> i32 {
        self.get(tidb_vardef::tidb_vars::TIDB_QUERY_LOG_MAX_LEN)
            .ok()
            .and_then(|value| value.parse::<i64>().ok())
            .map_or(4096, |value| i32::try_from(value).unwrap_or(i32::MAX))
    }

    /// Go's typed `vardef.EnableNoopVariables` (`tidb_enable_noop_variables`).
    fn enable_noop_variables(&self) -> bool {
        self.get(tidb_vardef::tidb_vars::TIDB_ENABLE_NOOP_VARIABLES)
            .map_or(tidb_vardef::defaults::DEF_TIDB_ENABLE_NOOP_VARIABLES, |value| {
                value.eq_ignore_ascii_case("ON") || value == "1"
            })
    }

    /// Go `SysVar.SetGlobal` for a variable another package registered
    /// (`variable.RegisterSysVar` from `workloadrepo`'s `init`): run once
    /// the GLOBAL value is stored, with the stored, type-normalized value.
    ///
    /// # Errors
    ///
    /// The hook's refusal.
    fn run_set_global_hook(&self, _name: &str, _value: &str) -> Result<(), VarError> {
        Ok(())
    }
}

/// Go `MockGlobalAccessor` from `NewMockGlobalAccessor4Tests`: every
/// variable at its registry default, `SET GLOBAL` validated and stored in
/// the mock's own map. It runs no `SetGlobal` hook and keeps no INSTANCE
/// tier (Go's mock applies the hook and stores nothing for INSTANCE).
#[derive(Debug, Default)]
pub struct MockGlobalAccessor {
    vals: Mutex<HashMap<String, String>>,
}

impl MockGlobalAccessor {
    /// Go `NewMockGlobalAccessor4Tests`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            vals: Mutex::new(
                crate::sysvar::sys_vars()
                    .into_iter()
                    .map(|def| (def.name.to_owned(), crate::sysvar::effective_default(def)))
                    .collect(),
            ),
        }
    }

    fn value(&self, name: &str) -> Result<String, VarError> {
        if name.eq_ignore_ascii_case(tidb_vardef::tidb_vars::TIDB_CLOUD_STORAGE_URI) {
            return Ok(crate::cloud_storage::get_cloud_storage_uri());
        }
        let def = get_sys_var(name).ok_or_else(|| {
            tidb_terror::MysqlError::from_terror(
                &crate::variable_errors::ERR_UNKNOWN_SYSTEM_VAR
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            )
        })?;
        Ok(self
            .vals
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(def.name)
            .cloned()
            .unwrap_or_else(|| crate::sysvar::effective_default(def)))
    }

    fn store(&self, name: &str, value: String) -> Result<bool, VarError> {
        let def = get_sys_var(name).ok_or_else(|| {
            tidb_terror::MysqlError::from_terror(
                &crate::variable_errors::ERR_UNKNOWN_SYSTEM_VAR
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            )
        })?;
        if def.name == tidb_vardef::tidb_vars::TIDB_CLOUD_STORAGE_URI {
            crate::cloud_storage::set_cloud_storage_uri(
                &tidb_gocontext::Context::background(),
                &value,
            )
            .map_err(VarError::unknown)?;
        }
        let mut vals = self
            .vals
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let changed = vals.get(def.name) != Some(&value);
        vals.insert(def.name.to_owned(), value);
        Ok(changed)
    }
}

impl crate::GlobalSysvarAccessor for MockGlobalAccessor {
    fn get_global_sysvar(&self, name: &str) -> Option<String> {
        self.value(name).ok()
    }
}

impl GlobalVarAccessor for MockGlobalAccessor {
    fn get(&self, name: &str) -> Result<String, VarError> {
        self.value(name)
    }

    fn get_for_global_scope(&self, name: &str) -> Result<String, VarError> {
        let def = get_sys_var(name).ok_or_else(|| {
            tidb_terror::MysqlError::from_terror(
                &crate::variable_errors::ERR_UNKNOWN_SYSTEM_VAR
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            )
        })?;
        if !def.has_global_scope() && !def.has_instance_scope() && def.has_session_scope() {
            return Err(tidb_terror::MysqlError::from_terror(
                &crate::variable_errors::ERR_INCORRECT_SCOPE.gen_with_stack_by_args(&[
                    (name.to_ascii_lowercase()).into(),
                    "SESSION".into(),
                ]),
            ));
        }
        self.value(name)
    }

    fn get_by_registry_index(&self, index: usize) -> Result<String, VarError> {
        self.value(crate::sysvar::sys_var_at(index).name)
    }

    fn set_with_time_zone(
        &self,
        name: &str,
        value: String,
        _zone: &tidb_datatype::SessionTimeZone,
    ) -> Result<bool, VarError> {
        let def = get_sys_var(name).ok_or_else(|| {
            tidb_terror::MysqlError::from_terror(
                &crate::variable_errors::ERR_UNKNOWN_SYSTEM_VAR
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            )
        })?;
        let value = def
            .validate_in_scope(&value, crate::sysvar::SCOPE_GLOBAL)
            .map(|validated| validated.value)
            .map_err(|error| crate::vars::validation_var_error(name, &value, error))?;
        self.store(name, value)
    }

    fn set_instance(&self, name: &str, _value: String) -> Result<bool, VarError> {
        get_sys_var(name).ok_or_else(|| {
            tidb_terror::MysqlError::from_terror(
                &crate::variable_errors::ERR_UNKNOWN_SYSTEM_VAR
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            )
        })?;
        Ok(false)
    }

    fn reset(&self, name: &str) -> Result<(), VarError> {
        let def = get_sys_var(name).ok_or_else(|| {
            tidb_terror::MysqlError::from_terror(
                &crate::variable_errors::ERR_UNKNOWN_SYSTEM_VAR
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            )
        })?;
        self.store(name, crate::sysvar::effective_default(def))
            .map(|_| ())
    }

    fn reset_instance(&self, name: &str) -> Result<(), VarError> {
        get_sys_var(name).ok_or_else(|| {
            tidb_terror::MysqlError::from_terror(
                &crate::variable_errors::ERR_UNKNOWN_SYSTEM_VAR
                    .gen_with_stack_by_args(&[(name.to_ascii_lowercase()).into()]),
            )
        })?;
        Ok(())
    }

    fn session_cache(&self) -> HashMap<String, String> {
        self.vals
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|(name, _)| {
                sys_var_index_lookup(name)
                    .is_some_and(|index| crate::sysvar::sys_var_at(index).has_session_scope())
            })
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect()
    }

    fn overrides(&self) -> HashMap<String, String> {
        HashMap::new()
    }

    fn statement_memory_policy(&self) -> (tidb_vardef::OomAction, bool) {
        (tidb_vardef::OomAction::Cancel, true)
    }

    fn check_mb4_value_in_utf8(&self) -> bool {
        true
    }

    fn enable_check_constraint(&self) -> bool {
        false
    }

    fn resource_control_enabled(&self) -> bool {
        tidb_vardef::defaults::DEF_TIDB_ENABLE_RESOURCE_CONTROL
    }

    fn resource_control_strict_mode(&self) -> bool {
        tidb_vardef::defaults::DEF_TIDB_RESOURCE_CONTROL_STRICT_MODE
    }
}
