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

//! Go `Plan.initOptions`: the `WITH` options of an `IMPORT INTO`.

use std::collections::BTreeMap;

use tidb_ast::{Expr, LoadDataOption, UnaryOp};

use crate::import::{ImportSessionInfo, Plan, PostOpLevel};
use crate::DriverError;

/// Go `supportedOptions`: whether the option takes a value.
const SUPPORTED_OPTIONS: &[(&str, bool)] = &[
    ("character_set", true),
    ("fields_terminated_by", true),
    ("fields_enclosed_by", true),
    ("fields_escaped_by", true),
    ("fields_defined_null_by", true),
    ("lines_terminated_by", true),
    ("skip_rows", true),
    ("group_key", true),
    ("split_file", false),
    ("disk_quota", true),
    ("thread", true),
    ("max_write_speed", true),
    ("checksum_table", true),
    ("record_errors", true),
    ("on_duplicate_key", true),
    ("detached", false),
    ("disable_tikv_import_mode", false),
    ("__max_engine_size", true),
    ("__force_merge_step", false),
    ("__manual_recovery", false),
    ("cloud_storage_uri", true),
    ("disable_precheck", false),
];

/// Go `csvOnlyOptions`.
const CSV_ONLY_OPTIONS: &[&str] = &[
    "character_set",
    "fields_terminated_by",
    "fields_enclosed_by",
    "fields_escaped_by",
    "fields_defined_null_by",
    "lines_terminated_by",
    "skip_rows",
    "split_file",
];

/// Go `allowedOptionsOfImportFromQuery`.
const QUERY_ALLOWED_OPTIONS: &[&str] = &["disk_quota", "thread", "disable_precheck"];

/// Go `disallowedOptionsOfNextGen`: a next-gen cluster under SEM only
/// imports by global sort, through its own cloud storage URI.
const DISALLOWED_OPTIONS_OF_NEXT_GEN: &[&str] =
    &["disk_quota", "max_write_speed", "cloud_storage_uri", "thread", "checksum_table", "record_errors"];

/// Go `disallowedOptionsForSEM`.
const DISALLOWED_OPTIONS_FOR_SEM: &[&str] = &["__max_engine_size", "__force_merge_step", "__manual_recovery"];

/// What the constant an option's literal folds to is, in the terms Go's
/// `optAsString` / `optAsInt64` test.
enum OptionValue {
    Null,
    /// `TypeVarString`.
    Text(String),
    /// `TypeLonglong` without the boolean flag.
    Int(i64),
    /// An integer-typed `TRUE` / `FALSE` (`IsBooleanFlag`).
    Bool,
    /// Any other constant type (decimal, double).
    Other,
}

fn code(proto: &'static tidb_terror::TerrorError, message: String) -> DriverError {
    DriverError::from((proto).gen_with_stack(message))
}

fn invalid(name: &str) -> DriverError {
    code(
        &tidb_exeerrors::ERR_INVALID_OPTION_VAL,
        format!("Invalid option value for {name}"),
    )
}

fn unsupported_option(name: &str, reason: &str) -> DriverError {
    code(
        &tidb_exeerrors::ERR_LOAD_DATA_UNSUPPORTED_OPTION,
        format!("Unsupported option {name} for {reason}"),
    )
}

fn option_text(bytes: &[u8]) -> OptionValue {
    // The plan is stored as JSON, which has no bytes outside UTF-8.
    OptionValue::Text(String::from_utf8_lossy(bytes).into_owned())
}

fn classify(value: &Expr) -> OptionValue {
    match value {
        Expr::Null => OptionValue::Null,
        Expr::Bool(_) => OptionValue::Bool,
        Expr::String(text) => OptionValue::Text(text.clone()),
        Expr::CharsetString { value, .. } => OptionValue::Text(value.clone()),
        // A hex or bit literal is the string of its bytes, `TypeVarString` too.
        Expr::Hex(digits) => tidb_datatype::parse_hex_str(&format!("0x{digits}"))
            .map_or(OptionValue::Other, |literal| option_text(literal.as_bytes())),
        Expr::Bit(value) => option_text(value.as_bytes()),
        Expr::CharsetBinary { value, .. } => classify(value),
        Expr::Int(text) => text.parse::<i64>().map_or(OptionValue::Other, OptionValue::Int),
        Expr::Unary(UnaryOp::Plus, inner) => match classify(inner) {
            OptionValue::Int(value) => OptionValue::Int(value),
            _ => OptionValue::Other,
        },
        Expr::Unary(UnaryOp::Minus, inner) => match classify(inner) {
            OptionValue::Int(value) => value.checked_neg().map_or(OptionValue::Other, OptionValue::Int),
            _ => OptionValue::Other,
        },
        _ => OptionValue::Other,
    }
}

/// Go `optAsString`.
pub(crate) fn as_string(option: &LoadDataOption) -> Result<String, DriverError> {
    match option.value.as_ref().map(classify) {
        Some(OptionValue::Text(text)) => Ok(text),
        _ => Err(invalid(&option.name)),
    }
}

/// Go `optAsInt64`.
pub(crate) fn as_int(option: &LoadDataOption) -> Result<i64, DriverError> {
    match option.value.as_ref().map(classify) {
        Some(OptionValue::Int(value)) => Ok(value),
        _ => Err(invalid(&option.name)),
    }
}

/// Go `units.RAMInBytes`.
use tidb_config_configtypes::ram_in_bytes;

/// Go `initOptions` for `cloud_storage_uri`: its endpoint is one
/// `allowed_endpoints` admits, and its backend is of the S3, GCS or Azure
/// family.
fn check_cloud_storage_uri(name: &str, uri: &str, allowed_endpoints: &str) -> Result<(), DriverError> {
    let mut url = tidb_objstore::parse_raw_url(uri).map_err(|_| invalid(name))?;
    if !tidb_objstore::endpoint::is_allowed_endpoint(&url, allowed_endpoints).map_err(|_| invalid(name))? {
        return Err(DriverError::from(tidb_exeerrors::ERR_LOAD_DATA_INVALID_URI.fast_gen_by_args(&[
            name.into(),
            "storage endpoint is not allowed by tidb_cloud_storage_allowed_endpoints".into(),
        ])));
    }
    match tidb_objstore::parse_backend_from_url(&mut url, None) {
        Ok(backend) if super::import::is_supported_cloud_storage_backend(&backend) => Ok(()),
        _ => Err(invalid(name)),
    }
}

/// Go `config.ParseCharset`.
fn is_supported_data_charset(charset: &str) -> bool {
    matches!(
        charset.to_ascii_lowercase().as_str(),
        "" | "binary" | "utf8" | "utf8mb4" | "gb18030" | "gbk" | "latin1" | "ascii"
    )
}

/// Go `naming.CheckWithMaxLen`: letters, digits, `-` and `_`.
fn is_valid_name(name: &str, max_len: usize) -> bool {
    name.len() <= max_len
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

/// Go `config.OpLevel.FromStringValue`.
fn parse_op_level(text: &str) -> Option<PostOpLevel> {
    match text.to_ascii_lowercase().as_str() {
        "off" | "false" => Some(PostOpLevel::Off),
        "required" | "true" => Some(PostOpLevel::Required),
        "optional" => Some(PostOpLevel::Optional),
        _ => None,
    }
}

/// `option`'s string when `accept` admits it.
fn string_that(option: &LoadDataOption, accept: impl Fn(&str) -> bool) -> Result<String, DriverError> {
    as_string(option).ok().filter(|value| accept(value)).ok_or_else(|| invalid(&option.name))
}

/// `option`'s integer when it is at least `least`.
fn int_from(option: &LoadDataOption, least: i64) -> Result<i64, DriverError> {
    as_int(option).ok().filter(|value| *value >= least).ok_or_else(|| invalid(&option.name))
}

/// `option`'s byte size (Go `config.ByteSize.UnmarshalText`) when it is at
/// least `least`.
fn byte_size_from(option: &LoadDataOption, least: i64) -> Result<i64, DriverError> {
    ram_in_bytes(&as_string(option)?).ok().filter(|bytes| *bytes >= least).ok_or_else(|| invalid(&option.name))
}

impl Plan {
    /// Go `Plan.initOptions`. `cloud_storage_uri` is the URI DXF's
    /// `handle.GetCloudStorageURI` answers.
    pub(crate) fn init_options(
        &mut self,
        options: &[LoadDataOption],
        target_node_cpu_cnt: usize,
        cloud_storage_uri: &str,
        session: &ImportSessionInfo,
    ) -> Result<(), DriverError> {
        self.init_default_options(target_node_cpu_cnt, cloud_storage_uri);

        let mut specified_options: BTreeMap<&str, &LoadDataOption> = BTreeMap::new();
        for option in options {
            let Some((_, has_value)) = SUPPORTED_OPTIONS.iter().find(|(name, _)| *name == option.name) else {
                return Err(code(&tidb_exeerrors::ERR_UNKNOWN_OPTION, format!("Unknown option {}", option.name)));
            };
            if *has_value != option.value.is_some() {
                return Err(invalid(&option.name));
            }
            if specified_options.insert(&option.name, option).is_some() {
                return Err(code(
                    &tidb_exeerrors::ERR_DUPLICATE_OPTION,
                    format!("Option {} specified more than once", option.name),
                ));
            }
        }
        self.specified_option_names = specified_options.keys().map(|name| (*name).to_owned()).collect();
        let find = |name: &str| specified_options.get(name).copied();
        let refuse = |names: &[&str], reason: &str| match names.iter().find(|name| find(name).is_some()) {
            Some(name) => Err(unsupported_option(name, reason)),
            None => Ok(()),
        };

        if tidb_planner::import_into::sem_is_enabled() {
            if tidb_config_kerneltype::is_next_gen() {
                // Checked here, not in the planner, so the cloud storage URI
                // cannot change in between.
                if self.is_local_sort() {
                    return Err(DriverError::from(
                        tidb_plannererrors::ERR_NOT_SUPPORTED_WITH_SEM
                            .gen_with_stack_by_args(&["IMPORT INTO with local sort".into()]),
                    ));
                }
                refuse(DISALLOWED_OPTIONS_OF_NEXT_GEN, "nextgen kernel")?;
            }
            refuse(DISALLOWED_OPTIONS_FOR_SEM, "SEM enabled")?;
        }

        // "auto" is a format the statement left out: the CSV options are
        // checked again once the data files tell it.
        if self.format != "csv" && self.format != "auto" {
            refuse(CSV_ONLY_OPTIONS, "non-CSV format")?;
        }
        if self.data_source_type == "query" {
            for option in options {
                if !QUERY_ALLOWED_OPTIONS.contains(&option.name.as_str()) {
                    return Err(unsupported_option(&option.name, "import from query"));
                }
            }
        }

        if let Some(option) = find("character_set") {
            self.charset =
                Some(string_that(option, |value| !value.is_empty() && is_supported_data_charset(value))?);
        }
        if let Some(option) = find("fields_terminated_by") {
            self.fields_terminated_by = string_that(option, |value| !value.is_empty())?;
        }
        if let Some(option) = find("fields_enclosed_by") {
            self.fields_enclosed_by = string_that(option, |value| value.len() <= 1)?;
        }
        if let Some(option) = find("fields_escaped_by") {
            self.fields_escaped_by = string_that(option, |value| value.len() <= 1)?;
        }
        if let Some(option) = find("fields_defined_null_by") {
            self.field_null_def = vec![as_string(option)?];
        }
        if let Some(option) = find("lines_terminated_by") {
            // The terminator cannot be set to the empty string explicitly.
            self.lines_terminated_by = string_that(option, |value| !value.is_empty())?;
        }
        if let Some(option) = find("skip_rows") {
            self.ignore_lines = int_from(option, 0)? as u64;
        }
        self.split_file |= find("split_file").is_some();
        if let Some(option) = find("disk_quota") {
            self.disk_quota = byte_size_from(option, 1)?;
        }
        if let Some(option) = find("thread") {
            self.thread_cnt = int_from(option, 1)? as usize;
        }
        if let Some(option) = find("max_write_speed") {
            self.max_write_speed = byte_size_from(option, 0)?;
        }
        if let Some(option) = find("checksum_table") {
            self.checksum = parse_op_level(&as_string(option)?).ok_or_else(|| invalid(&option.name))?;
        }
        if let Some(option) = find("on_duplicate_key") {
            let mode = as_string(option)?.to_ascii_lowercase();
            if mode != "capture" && mode != "error" {
                return Err(invalid(&option.name));
            }
            self.on_dup_key = mode;
        }
        if let Some(option) = find("group_key") {
            self.group_key = string_that(option, |value| !value.is_empty() && is_valid_name(value, 256))?;
        }
        if let Some(option) = find("record_errors") {
            self.max_recorded_errors = int_from(option, -1)?;
        }
        self.detached |= find("detached").is_some();
        self.disable_tikv_import_mode |= find("disable_tikv_import_mode").is_some();
        if let Some(option) = find("cloud_storage_uri") {
            let uri = as_string(option)?;
            // The empty string forces local sort when the global variable is
            // set.
            if !uri.is_empty() {
                check_cloud_storage_uri(&option.name, &uri, &session.cloud_storage_allowed_endpoints)?;
            }
            self.cloud_storage_uri = uri;
        }
        if let Some(option) = find("__max_engine_size") {
            self.max_engine_size = byte_size_from(option, 0)?;
        }
        self.disable_precheck |= find("disable_precheck").is_some();
        self.force_merge_step |= find("__force_merge_step").is_some();
        self.manual_recovery |= find("__manual_recovery").is_some();

        if find("on_duplicate_key").is_some() && self.is_local_sort() {
            return Err(unsupported_option("on_duplicate_key", "local sort"));
        }

        if !tidb_config_kerneltype::is_next_gen() {
            if let Some(value) = &session.max_dist_task_nodes {
                let count = super::import::tidb_opt_int(value, 0);
                self.max_node_cnt = if count == -1 {
                    session.max_node_count_by_stores
                } else {
                    usize::try_from(count).unwrap_or(0)
                };
            }
        }

        // A split file is read in chunks of 256 MiB: `skip_rows` of 0 or 1
        // concerns the first chunk of each file alone.
        if self.split_file && self.ignore_lines > 1 {
            return Err(invalid("skip_rows, should be <= 1 when split-file is enabled"));
        }
        if self.split_file && self.lines_terminated_by.is_empty() {
            return Err(invalid("lines_terminated_by, should not be empty when use split_file"));
        }

        self.adjust_options(target_node_cpu_cnt);
        Ok(())
    }
}
