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

//! Source-backed tests for SET_VAR hint-updatable variables.

// Runs on jemalloc, as the server binary does.
use tidb_jemalloc as _;

use tidb_variable::hint_updatable_vars::{
    is_hint_updatable_verified, HINT_UPDATABLE_VARIABLES,
    SYSVAR_DECLARED_HINT_UPDATABLE_VARIABLES,
};

#[test]
fn hint_updatable_registry_preserves_source_membership() {
    // Source: pkg/sessionctx/variable/setvar_affect.go:17-149 and
    // pkg/sessionctx/variable/sysvar_test.go:138-164
    // (TestTiDBMaxKeysRead checks the registry-backed marker).
    // 128 from this branch's Go, plus Go master's
    // `tidb_enable_full_outer_join` (ported with FULL OUTER JOIN),
    // `tidb_opt_range_max_count` (#70768), `tidb_dml_max_execution_time`
    // (b82bed1eca2), `tidb_opt_enable_skip_scan` (f840673761d),
    // `tidb_enable_tikv_short_circuit_expression` (bb80c86a127) and
    // `tidb_enable_on_duplicate_expression_reuse` (f1303ccc41) and
    // `tidb_query_cop_store_limit`, less
    // `tidb_paging_size_bytes`, which Go master made GLOBAL-only
    // (72f98c5258b).
    assert_eq!(HINT_UPDATABLE_VARIABLES.len(), 134);
    for name in HINT_UPDATABLE_VARIABLES {
        assert!(is_hint_updatable_verified(name), "{name}");
    }
    assert!(is_hint_updatable_verified("tidb_max_keys_read"));
    assert!(is_hint_updatable_verified("sql_mode"));
    assert!(is_hint_updatable_verified("group_concat_max_len"));
    // Every `IsHintUpdatableVerified: true` declared on a SysVar literal in
    // pkg/sessionctx/variable/sysvar.go and noop.go.
    assert_eq!(SYSVAR_DECLARED_HINT_UPDATABLE_VARIABLES.len(), 41);
    for name in [
        "tidb_index_lookup_pushdown_policy",
        "time_zone",
        "tidb_dml_type",
        "windowing_use_high_precision",
    ] {
        assert!(is_hint_updatable_verified(name), "{name}");
    }
    assert!(!is_hint_updatable_verified("tidb_read_staleness"));
}

#[test]
fn hint_updatable_registry_keeps_exact_case_and_boundary() {
    // Source: pkg/sessionctx/variable/setvar_affect.go:17-149.
    assert!(!is_hint_updatable_verified("TIDB_MAX_KEYS_READ"));
    assert!(!is_hint_updatable_verified("tidb_max_keys_read_suffix"));
    assert!(!is_hint_updatable_verified("unknown_system_variable"));
}
