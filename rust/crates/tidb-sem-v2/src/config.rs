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

//! Go `config.go`: the SEM configuration, its JSON form, and its validation.

use serde::{Deserialize, Serialize};

use super::sql_rule::sql_rule_by_name;
use super::tidb_release_version;
use tidb_variable::sysvar::get_sys_var;

/// Go `Config`: the configuration for SEM.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct Config {
    /// Go `version`, the version of this config. Not used for now because
    /// there is only one version of the SEM config.
    #[serde(default, deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    pub version: String,

    /// Go `tidb_version`: the minimum TiDB version this config requires.
    #[serde(rename = "tidb_version", default, deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    pub tidb_version: String,

    /// Go `restricted_databases`.
    #[serde(default, deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    pub restricted_databases: Vec<String>,

    /// Go `restricted_tables`.
    #[serde(default, deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    pub restricted_tables: Vec<TableRestriction>,

    /// Go `restricted_variables`.
    #[serde(default, deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    pub restricted_variables: Vec<VariableRestriction>,

    /// Go `restricted_status_variables` (field `RestrictedStatusVar`).
    #[serde(
        rename = "restricted_status_variables",
        default,
        deserialize_with = "tidb_goruntime::go_json::null_as_default"
    )]
    pub restricted_status_var: Vec<String>,

    /// Go `restricted_privileges`.
    #[serde(default, deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    pub restricted_privileges: Vec<String>,

    /// Go `restricted_sql`: restricted SQL statements and rules.
    #[serde(default, deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    pub restricted_sql: SQLRestriction,

    /// Go `restricted_hints`: optimizer hints stripped from queries and
    /// bindings with a warning. A hint that overrides a system variable (see
    /// the package's hint guard table) is only stripped while that variable is
    /// hidden or read-only.
    #[serde(
        default,
        deserialize_with = "tidb_goruntime::go_json::null_as_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub restricted_hints: Vec<String>,
}

/// Go `TableRestriction`: the configuration for a restricted table.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct TableRestriction {
    /// Go `schema`.
    #[serde(default, deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    pub schema: String,
    /// Go `name`.
    #[serde(default, deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    pub name: String,
    /// Go `hidden`.
    #[serde(default)]
    pub hidden: bool,
    /// Go `columns`: the special configuration for columns in the table.
    #[serde(default, deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    pub columns: Vec<ColumnRestriction>,
}

/// Go `ColumnRestriction`: the configuration for a restricted column.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct ColumnRestriction {
    /// Go `name`.
    #[serde(default, deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    pub name: String,
    /// Go `hidden`.
    #[serde(default)]
    pub hidden: bool,
    /// Go `value`.
    #[serde(default, deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    pub value: String,
}

/// Go `VariableRestriction`: the configuration for a restricted variable.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct VariableRestriction {
    /// Go `name`.
    #[serde(default, deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    pub name: String,
    /// Go `hidden`.
    #[serde(default)]
    pub hidden: bool,
    /// Go `readonly`.
    #[serde(default)]
    pub readonly: bool,
    /// Go `value`.
    #[serde(default, deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    pub value: String,
}

/// Go `SQLRestriction`: restricted SQL statements and rules.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct SQLRestriction {
    /// Go `sql`: the list of restricted SQL statements.
    #[serde(default, deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    pub sql: Vec<String>,
    /// Go `rule`: the list of restricted SQL rules.
    #[serde(default, deserialize_with = "tidb_goruntime::go_json::null_as_default")]
    pub rule: Vec<String>,
}

/// Go `parseSEMConfigFromFile`: reads a SEM configuration from a file.
///
/// # Errors
///
/// Reports the file-open and JSON-decode failures Go wraps.
pub fn parse_sem_config_from_file(file_path: &str) -> Result<Config, String> {
    // Go cleans the path before opening; `std::fs::read` performs no shell or
    // glob expansion, so the clean is a no-op for this reader.
    let content = std::fs::read(file_path)
        .map_err(|error| format!("failed to open file {file_path}: {error}"))?;
    let mut decoder = serde_json::Deserializer::from_slice(&content);
    Config::deserialize(&mut decoder)
        .map_err(|error| format!("failed to decode JSON from file {file_path}: {error}"))
}

/// Go `validateSEMConfig`.
///
/// # Errors
///
/// Reports an unparsable or too-new required version, an unknown restricted
/// variable, a value set on a tunable variable, and an unknown SQL rule.
pub fn validate_sem_config(cfg: &Config) -> Result<(), String> {
    // validate the TiDBVersion
    let release = tidb_release_version();
    let current_version = tidb_go_semver::new_version(release.strip_prefix('v').unwrap_or(&release))
        .map_err(|error| format!("failed to parse current TiDB version: {error}"))?;
    let required = cfg
        .tidb_version
        .strip_prefix('v')
        .unwrap_or(&cfg.tidb_version);
    let min_required_version = tidb_go_semver::new_version(required).map_err(|error| {
        format!(
            "failed to parse minimum required TiDB version {}: {error}",
            cfg.tidb_version
        )
    })?;
    if current_version.less_than(&min_required_version) {
        return Err(format!(
            "current TiDB version {current_version} is less than the required version {min_required_version}"
        ));
    }

    // validate the variable configuration
    for var_def in &cfg.restricted_variables {
        let Some(sys_var) = get_sys_var(&var_def.name) else {
            return Err(format!(
                "restricted variable {} is not a valid system variable",
                var_def.name
            ));
        };
        if !var_def.value.is_empty() && sys_var.scope != tidb_variable::sysvar::SCOPE_NONE {
            return Err(format!(
                "restricted variable {} has a value set, but it is not a readonly variable",
                var_def.name
            ));
        }
    }

    // validate the SQL rules exist
    for rule_name in &cfg.restricted_sql.rule {
        if sql_rule_by_name(rule_name).is_none() {
            return Err(format!("unknown SQL rule: {rule_name}"));
        }
    }

    Ok(())
}
