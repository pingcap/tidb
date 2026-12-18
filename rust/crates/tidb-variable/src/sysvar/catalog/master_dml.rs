// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
//! Go master's transactional DML variables beyond this branch's Go:
//! `sysvar.go`'s `TiDBDMLMaxExecutionTime` (b82bed1eca2),
//! `TiDBEnableSharedLockUpgrade` (94eb995357f), and `TiDBEnableTxnFile` /
//! `TiDBTxnFileMinMutationSize` (1f946991340), whose `KVVars` the
//! transaction reads at activation (Go `txn.SetVars`).

use super::super::{SysVarDef, TypeFlag};

pub(super) static ENTRIES: [SysVarDef; 4] = [
    SysVarDef {
        name: "tidb_dml_max_execution_time",
        global_config_name: "",
        scope: 3,
        value: "0",
        var_type: TypeFlag::Unsigned,
        read_only: false,
        allow_auto_value: false,
        min_value: 0,
        max_value: 2147483647,
        possible_values: &[],
        auto_convert_negative_bool: false,
        validation: None,
        set_session: Some(crate::vars::SessionVars::set_session_tidb_dml_max_execution_time),
        set_global: None,
        get_session: None,
        get_global: None,
        get_state_value: None,
    },
    SysVarDef {
        name: "tidb_enable_shared_lock_upgrade",
        global_config_name: "",
        scope: 3,
        value: "OFF",
        var_type: TypeFlag::Bool,
        read_only: false,
        allow_auto_value: false,
        min_value: 0,
        max_value: 0,
        possible_values: &[],
        auto_convert_negative_bool: false,
        validation: Some(super::super::validation::tidb_enable_shared_lock_upgrade),
        set_session: Some(crate::vars::SessionVars::set_session_tidb_enable_shared_lock_upgrade),
        set_global: None,
        get_session: None,
        get_global: None,
        get_state_value: None,
    },
    SysVarDef {
        name: "tidb_enable_txn_file",
        global_config_name: "",
        scope: 3,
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
        set_global: None,
        get_session: None,
        get_global: None,
        get_state_value: None,
    },
    SysVarDef {
        name: "tidb_txn_file_min_mutation_size",
        global_config_name: "",
        scope: 3,
        value: "0",
        var_type: TypeFlag::Unsigned,
        read_only: false,
        allow_auto_value: false,
        min_value: 0,
        max_value: 9223372036854775807,
        possible_values: &[],
        auto_convert_negative_bool: false,
        validation: Some(super::super::validation::tidb_txn_file_min_mutation_size),
        set_session: None,
        set_global: None,
        get_session: None,
        get_global: None,
        get_state_value: None,
    },
];
