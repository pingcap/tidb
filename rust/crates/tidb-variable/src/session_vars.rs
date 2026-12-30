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

//! Go `pkg/sessionctx/variable`'s value types beside `SessionVars`
//! (`session.go`): [`PipelinedDmlConfig`], [`PartitionPruneMode`] with its
//! out-of-date-mode upgrade, and the runtime-filter type and mode. The
//! variables themselves live in `crate::vars`.

/// Go `vardef.ConcurrencyUnset`: the sentinel meaning "fall back to
/// `ExecutorConcurrency`".
pub const CONCURRENCY_UNSET: i64 = -1;

/// Go `PipelinedDMLConfig`.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct PipelinedDmlConfig {
    /// Go `PipelinedFlushConcurrency`.
    pub pipelined_flush_concurrency: i64,
    /// Go `PipelinedResolveLockConcurrency`.
    pub pipelined_resolve_lock_concurrency: i64,
    /// Go `PipelinedWriteThrottleRatio`, `T_sleep / (T_sleep + T_flush)`.
    pub pipelined_write_throttle_ratio: f64,
}

/// Go `PartitionPruneMode`: a string-typed mode with three out-of-date
/// spellings kept for upgrades.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartitionPruneMode {
    /// Go `Static`: prune at plan phase only.
    Static,
    /// Go `Dynamic`: prune at execute phase only.
    Dynamic,
    /// Go `StaticOnly`, out-of-date.
    StaticOnly,
    /// Go `DynamicOnly`, out-of-date.
    DynamicOnly,
    /// Go `StaticButPrepareDynamic` (`static-collect-dynamic`), out-of-date.
    StaticButPrepareDynamic,
    /// Any other spelling, which Go keeps as the raw string; it is invalid
    /// and survives `Update` unchanged.
    Other,
}

impl PartitionPruneMode {
    /// The Go string constant behind each mode. [`Self::Other`] has no fixed
    /// spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Static => "static",
            Self::Dynamic => "dynamic",
            Self::StaticOnly => "static-only",
            Self::DynamicOnly => "dynamic-only",
            Self::StaticButPrepareDynamic => "static-collect-dynamic",
            Self::Other => "",
        }
    }

    /// The mode a stored string denotes.
    #[must_use]
    pub fn from_str_value(value: &str) -> Self {
        match value {
            "static" => Self::Static,
            "dynamic" => Self::Dynamic,
            "static-only" => Self::StaticOnly,
            "dynamic-only" => Self::DynamicOnly,
            "static-collect-dynamic" => Self::StaticButPrepareDynamic,
            _ => Self::Other,
        }
    }

    /// Go `Valid`. Note the source's own asymmetry: `static-collect-dynamic`
    /// is upgradable by `Update` but is NOT valid.
    #[must_use]
    pub const fn valid(self) -> bool {
        matches!(
            self,
            Self::Static | Self::Dynamic | Self::StaticOnly | Self::DynamicOnly
        )
    }

    /// Go `Update`: maps the out-of-date modes onto their replacements.
    #[must_use]
    pub const fn update(self) -> Self {
        match self {
            Self::StaticOnly | Self::StaticButPrepareDynamic => Self::Static,
            Self::DynamicOnly => Self::Dynamic,
            other => other,
        }
    }
}

/// Go `RuntimeFilterType`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum RuntimeFilterType {
    /// Go `In`: `t.k1 in (?)`.
    In,
    /// Go `MinMax`: `t.k1 < ? and t.k1 > ?`.
    MinMax,
}

impl RuntimeFilterType {
    /// Go `String`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::In => "IN",
            Self::MinMax => "MIN_MAX",
        }
    }

    /// Go `RuntimeFilterTypeStringToType`: exact uppercase names only.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "IN" => Some(Self::In),
            "MIN_MAX" => Some(Self::MinMax),
            _ => None,
        }
    }
}

/// Go `ToRuntimeFilterType`: a comma-separated session value becomes a
/// deduplicated type list, case-folded per element; any illegal element
/// rejects the whole value.
#[must_use]
pub fn to_runtime_filter_type(session_var_value: &str) -> Option<Vec<RuntimeFilterType>> {
    let mut types = Vec::new();
    for type_name in session_var_value.split(',') {
        let rf_type = RuntimeFilterType::from_name(&go_to_upper(type_name))?;
        if !types.contains(&rf_type) {
            types.push(rf_type);
        }
    }
    Some(types)
}

/// Go `RuntimeFilterMode`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuntimeFilterMode {
    /// Go `RFOff`.
    Off,
    /// Go `RFLocal`.
    Local,
    /// Go `RFGlobal`.
    Global,
}

impl RuntimeFilterMode {
    /// Go `String`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "OFF",
            Self::Local => "LOCAL",
            Self::Global => "GLOBAL",
        }
    }

    /// Go `RuntimeFilterModeStringToMode`: only `OFF` and `LOCAL` parse;
    /// `GLOBAL` exists as a mode but is not yet accepted from a string.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "OFF" => Some(Self::Off),
            "LOCAL" => Some(Self::Local),
            _ => None,
        }
    }
}

use tidb_hack::go_to_upper;

#[cfg(test)]
mod tests {
    use super::*;

    // Go `PartitionPruneMode.Valid`/`Update`, including the asymmetry where
    // static-collect-dynamic upgrades but is not valid.
    #[test]
    fn partition_prune_modes_validate_and_upgrade() {
        for (spelling, valid, updated) in [
            ("static", true, PartitionPruneMode::Static),
            ("dynamic", true, PartitionPruneMode::Dynamic),
            ("static-only", true, PartitionPruneMode::Static),
            ("dynamic-only", true, PartitionPruneMode::Dynamic),
            ("static-collect-dynamic", false, PartitionPruneMode::Static),
            ("bogus", false, PartitionPruneMode::Other),
        ] {
            let mode = PartitionPruneMode::from_str_value(spelling);
            assert_eq!(mode.valid(), valid, "{spelling}");
            assert_eq!(mode.update(), updated, "{spelling}");
        }
        assert_eq!(PartitionPruneMode::Static.as_str(), "static");
        assert_eq!(
            PartitionPruneMode::StaticButPrepareDynamic.as_str(),
            "static-collect-dynamic"
        );
    }

    // Go `ToRuntimeFilterType`: case-folded, deduplicated, all-or-nothing.
    #[test]
    fn runtime_filter_values_parse_as_lists() {
        assert_eq!(
            to_runtime_filter_type("IN"),
            Some(vec![RuntimeFilterType::In])
        );
        assert_eq!(
            to_runtime_filter_type("in,min_max"),
            Some(vec![RuntimeFilterType::In, RuntimeFilterType::MinMax])
        );
        // Duplicates collapse.
        assert_eq!(
            to_runtime_filter_type("IN,IN"),
            Some(vec![RuntimeFilterType::In])
        );
        // One illegal element rejects the whole value.
        assert_eq!(to_runtime_filter_type("IN,BLOOM"), None);
        assert_eq!(to_runtime_filter_type(""), None);

        assert_eq!(RuntimeFilterType::In.as_str(), "IN");
        assert_eq!(RuntimeFilterType::MinMax.as_str(), "MIN_MAX");
    }

    // Go `RuntimeFilterModeStringToMode`: GLOBAL exists but does not parse.
    #[test]
    fn runtime_filter_modes_parse_off_and_local_only() {
        assert_eq!(
            RuntimeFilterMode::from_name("OFF"),
            Some(RuntimeFilterMode::Off)
        );
        assert_eq!(
            RuntimeFilterMode::from_name("LOCAL"),
            Some(RuntimeFilterMode::Local)
        );
        assert_eq!(RuntimeFilterMode::from_name("GLOBAL"), None);
        assert_eq!(RuntimeFilterMode::Global.as_str(), "GLOBAL");
    }
}


/// The session variables Go reads when it builds a reorganizing job's
/// `ReorgMeta` (`NewDDLReorgMeta`, `initJobReorgMetaFromVariables`).
#[derive(Clone, Debug, PartialEq)]
pub struct DdlReorgVars {
    /// `tidb_ddl_reorg_worker_cnt`.
    pub worker_count: i64,
    /// `tidb_ddl_reorg_batch_size`.
    pub batch_size: i64,
    /// `tidb_ddl_reorg_max_write_speed`, in bytes per second.
    pub max_write_speed: i64,
    /// `tidb_max_dist_task_nodes` (-1 means automatic).
    pub max_dist_task_nodes: i64,
    /// `tidb_enable_dist_task`.
    pub enable_dist_task: bool,
    /// `tidb_ddl_enable_fast_reorg`.
    pub enable_fast_reorg: bool,
    /// `tidb_service_scope` (Go `dxfhandle.GetTargetScope`).
    pub target_scope: String,
    /// The statement's resource group.
    pub resource_group_name: String,
    /// `tidb_stats_update_during_ddl`, as the job's session variable.
    pub enable_ddl_analyze: String,
    /// `tidb_analyze_version`, as the job's session variable.
    pub analyze_version: String,
    /// `tidb_distsql_scan_concurrency`, with which the job's ANALYZE scans.
    pub dist_sql_scan_concurrency: i64,
    /// `tidb_scatter_region` (Go `getScatterScopeFromSessionctx`), as the
    /// job's session variable.
    pub scatter_region: String,
    /// Go `GetSplitRegionTimeout` (`tidb_wait_split_region_timeout`).
    pub split_region_timeout: std::time::Duration,
    /// Go `ddlutil.GetTimeZone`: the session zone's name and offset.
    pub time_zone_name: String,
    /// See [`Self::time_zone_name`].
    pub time_zone_offset: i64,
    /// `div_precision_increment`, which a materialized view's definition
    /// keeps (Go master `DefinitionDivPrecisionIncrement`).
    pub div_precision_increment: i64,
    /// The session's `sql_mode` and `time_zone` values, which CREATE
    /// MATERIALIZED VIEW applies to the session that reads its SELECT's
    /// output types (Go master's `setupDefinitionSession`).
    pub sql_mode_var: String,
    /// See [`Self::sql_mode_var`].
    pub time_zone_var: String,
    /// `character_set_server` and `collation_server`, which CREATE DATABASE
    /// uses for what its options leave out.
    pub server_charset: String,
    /// See [`Self::server_charset`].
    pub server_collation: String,
    /// Go master `CaptureMViewExecutionSessionVars`, which CREATE
    /// MATERIALIZED VIEW snapshots into its job.
    pub mview_execution: crate::mview_execution::MViewExecutionSessionVars,
    /// Go `sctx.Value(sessionctx.Initing) != nil`: the session runs the
    /// bootstrap or an upgrade.
    pub initing: bool,
}

impl Default for DdlReorgVars {
    fn default() -> Self {
        Self {
            worker_count: tidb_vardef::defaults::DEF_TIDB_DDL_REORG_WORKER_COUNT,
            batch_size: tidb_vardef::defaults::DEF_TIDB_DDL_REORG_BATCH_SIZE,
            max_write_speed: 0,
            max_dist_task_nodes: tidb_vardef::defaults::DEF_TIDB_MAX_DIST_TASK_NODES,
            enable_dist_task: true,
            enable_fast_reorg: tidb_vardef::defaults::DEF_TIDB_ENABLE_FAST_REORG,
            target_scope: String::new(),
            resource_group_name: String::new(),
            enable_ddl_analyze: "OFF".to_owned(),
            analyze_version: "2".to_owned(),
            dist_sql_scan_concurrency: tidb_vardef::defaults::DEF_DIST_SQL_SCAN_CONCURRENCY,
            scatter_region: tidb_vardef::defaults::DEF_TIDB_SCATTER_REGION.to_owned(),
            split_region_timeout: std::time::Duration::from_secs(
                tidb_vardef::defaults::DEF_WAIT_SPLIT_REGION_TIMEOUT.unsigned_abs(),
            ),
            time_zone_name: "UTC".to_owned(),
            time_zone_offset: 0,
            div_precision_increment: tidb_vardef::defaults::DEF_DIV_PRECISION_INCREMENT,
            sql_mode_var: String::new(),
            time_zone_var: "SYSTEM".to_owned(),
            server_charset: tidb_mysql::DefaultCharset.to_owned(),
            server_collation: tidb_mysql::DefaultCollationName.to_owned(),
            mview_execution: crate::mview_execution::MViewExecutionSessionVars::default(),
            initing: false,
        }
    }
}

/// Go `ToTiPBTiFlashPreAggMode`: the PB form of a
/// `tiflash_hashagg_preaggregation_mode` value, and whether it is one.
#[must_use]
pub fn to_tipb_tiflash_pre_agg_mode(mode: &str) -> (tidb_proto::tipb::TiFlashPreAggMode, bool) {
    use tidb_proto::tipb::TiFlashPreAggMode;
    match mode {
        tidb_vardef::tidb_vars::FORCE_PRE_AGG_STR => (TiFlashPreAggMode::ForcePreAgg, true),
        tidb_vardef::tidb_vars::FORCE_STREAMING_STR => (TiFlashPreAggMode::ForceStreaming, true),
        tidb_vardef::tidb_vars::AUTO_STR => (TiFlashPreAggMode::Auto, true),
        _ => (TiFlashPreAggMode::ForcePreAgg, false),
    }
}
