// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
//! Go master's statistics variables beyond this branch's Go (`sysvar.go`'s
//! `TiDBAnalyzeSampledNDVThreshold`, which bootstrap version 319 seeds, and
//! `TiDBPlanReplayerFileRetentionTime`).

use super::super::{SysVarDef, TypeFlag};

pub(super) static ENTRIES: [SysVarDef; 2] = [
    SysVarDef {
        name: "tidb_analyze_sampled_ndv_threshold",
        global_config_name: "",
        scope: 1,
        value: "0",
        var_type: TypeFlag::Unsigned,
        read_only: false,
        allow_auto_value: false,
        min_value: 0,
        max_value: i64::MAX as u64,
        possible_values: &[],
        auto_convert_negative_bool: false,
        validation: None,
        set_session: None,
        set_global: Some(super::super::process_hooks::set_tidb_analyze_sampled_ndv_threshold),
        get_session: None,
        get_global: Some(super::super::process_hooks::get_tidb_analyze_sampled_ndv_threshold),
        get_state_value: None,
    },
    SysVarDef {
        name: "tidb_plan_replayer_file_retention_time",
        global_config_name: "",
        scope: 1,
        value: "168h0m0s",
        var_type: TypeFlag::Duration,
        read_only: false,
        allow_auto_value: false,
        min_value: 0,
        max_value: 31536000000000000,
        possible_values: &[],
        auto_convert_negative_bool: false,
        validation: None,
        set_session: None,
        set_global: Some(super::super::process_hooks::set_tidb_plan_replayer_file_retention_time),
        get_session: None,
        get_global: Some(super::super::process_hooks::get_tidb_plan_replayer_file_retention_time),
        get_state_value: None,
    },
];
