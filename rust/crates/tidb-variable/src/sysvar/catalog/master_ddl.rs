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

//! Go master's storage variables: the endpoints IMPORT INTO and LOAD DATA may
//! use (c7dce8a94f), and the storage class interval recalculation period and
//! transition history size (74567244061), the affinity table group switch
//! and global ID limit (e25fbf9afd), and the switch that runs auto-analyze as
//! distributed tasks (178446fa89).

use super::super::{SysVarDef, TypeFlag};

pub(super) static ENTRIES: [SysVarDef; 6] = [
    SysVarDef {
        name: "tidb_affinity_table_group_max_global_id",
        global_config_name: "",
        scope: 1,
        value: "2147483648",
        var_type: TypeFlag::Unsigned,
        read_only: false,
        allow_auto_value: false,
        min_value: 0,
        max_value: 1 << 47,
        possible_values: &[],
        auto_convert_negative_bool: false,
        validation: None,
        set_session: None,
        set_global: Some(super::super::process_hooks::set_tidb_affinity_table_group_max_global_id),
        get_session: None,
        get_global: Some(super::super::process_hooks::get_tidb_affinity_table_group_max_global_id),
        get_state_value: None,
    },
    SysVarDef {
        name: "tidb_cloud_storage_allowed_endpoints",
        global_config_name: "",
        scope: 1,
        value: "",
        var_type: TypeFlag::Str,
        read_only: false,
        allow_auto_value: false,
        min_value: 0,
        max_value: 0,
        possible_values: &[],
        auto_convert_negative_bool: false,
        validation: Some(super::super::validation::tidb_cloud_storage_allowed_endpoints),
        set_session: None,
        set_global: None,
        get_session: None,
        get_global: None,
        get_state_value: None,
    },
    SysVarDef {
        name: "tidb_enable_affinity_table_group",
        global_config_name: "",
        scope: 1,
        value: "OFF",
        var_type: TypeFlag::Bool,
        read_only: false,
        allow_auto_value: false,
        min_value: 0,
        max_value: 0,
        possible_values: &[],
        auto_convert_negative_bool: false,
        validation: None,
        set_session: None,
        set_global: Some(super::super::process_hooks::set_tidb_enable_affinity_table_group),
        get_session: None,
        get_global: Some(super::super::process_hooks::get_tidb_enable_affinity_table_group),
        get_state_value: None,
    },
    SysVarDef {
        name: "tidb_enable_dist_task_auto_analyze",
        global_config_name: "",
        scope: 1,
        value: "ON",
        var_type: TypeFlag::Bool,
        read_only: false,
        allow_auto_value: false,
        min_value: 0,
        max_value: 0,
        possible_values: &[],
        auto_convert_negative_bool: false,
        validation: None,
        set_session: None,
        set_global: Some(super::super::process_hooks::set_tidb_enable_dist_task_auto_analyze),
        get_session: None,
        get_global: Some(super::super::process_hooks::get_tidb_enable_dist_task_auto_analyze),
        get_state_value: None,
    },
    SysVarDef {
        name: "tidb_storage_class_interval_recalc_period",
        global_config_name: "",
        scope: 1,
        value: "24h0m0s",
        var_type: TypeFlag::Duration,
        read_only: false,
        allow_auto_value: false,
        min_value: 0,
        max_value: 31536000000000000,
        possible_values: &[],
        auto_convert_negative_bool: false,
        validation: Some(super::super::validation::tidb_storage_class_interval_recalc_period),
        set_session: None,
        set_global: Some(super::super::process_hooks::set_tidb_storage_class_interval_recalc_period),
        get_session: None,
        get_global: None,
        get_state_value: None,
    },
    SysVarDef {
        name: "tidb_storage_class_transition_history_size",
        global_config_name: "",
        scope: 1,
        value: "1000",
        var_type: TypeFlag::Int,
        read_only: false,
        allow_auto_value: false,
        min_value: 100,
        max_value: 100000,
        possible_values: &[],
        auto_convert_negative_bool: false,
        validation: None,
        set_session: None,
        set_global: None,
        get_session: None,
        get_global: None,
        get_state_value: None,
    },
];
