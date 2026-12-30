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

//! System variables whose value Go computes at READ time (`sysvar.go`'s
//! `GetSession` hooks) or refuses at WRITE time (its `Validation` hooks),
//! rather than storing in the variable table.

use crate::tests_support::row_text;
use crate::Session;

fn one(session: &mut Session, sql: &str) -> String {
    row_text(session.run(sql))
        .into_iter()
        .next()
        .and_then(|row| row.into_iter().next())
        .unwrap_or_default()
}

/// Go `pkg/sessionctx/variable/sysvar_test.go::TestCollationServer`: the
/// validation canonicalizes case, unknown names return 1273, and the session
/// hook mirrors the collation's charset into `character_set_server`.
#[test]
fn collation_server_normalizes_rejects_and_updates_charset() {
    let mut session = Session::new();

    session.run("SET collation_server = 'LATIN1_bin'").unwrap();
    assert_eq!(one(&mut session, "SELECT @@collation_server"), "latin1_bin");
    assert_eq!(one(&mut session, "SELECT @@character_set_server"), "latin1");

    let error = session
        .run("SET collation_server = 'BOGUSCOLLation'")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1273);
    assert_eq!(error.message, "Unknown collation: 'BOGUSCOLLation'");
    assert_eq!(one(&mut session, "SELECT @@collation_server"), "latin1_bin");
    assert_eq!(one(&mut session, "SELECT @@character_set_server"), "latin1");

    session.run("SET collation_server = 'utf8mb4_bin'").unwrap();
    assert_eq!(
        one(&mut session, "SELECT @@collation_server"),
        "utf8mb4_bin"
    );
    assert_eq!(
        one(&mut session, "SELECT @@character_set_server"),
        "utf8mb4"
    );
}

/// Go `pkg/sessionctx/variable/sysvar_test.go::TestDefaultCollationForUTF8MB4`:
/// accepted names normalize and warn with 1681, while a non-utf8mb4
/// collation is rejected with the registered 3721 error.
#[test]
fn default_collation_for_utf8mb4_normalizes_warns_and_rejects_other_charsets() {
    let mut session = Session::new();

    session
        .run("SET default_collation_for_utf8mb4 = 'utf8mb4_BIN'")
        .unwrap();
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert_eq!(
        one(&mut session, "SELECT @@default_collation_for_utf8mb4"),
        "utf8mb4_bin"
    );
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0][1], "1681");
    assert_eq!(
        warnings[0][2],
        "Updating 'default_collation_for_utf8mb4' is deprecated. It will be made read-only in a future release."
    );

    session
        .run("SET default_collation_for_utf8mb4 = 'utf8mb4_GENeral_CI'")
        .unwrap();
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert_eq!(
        one(&mut session, "SELECT @@default_collation_for_utf8mb4"),
        "utf8mb4_general_ci"
    );
    assert_eq!(warnings.len(), 1);

    let error = session
        .run("SET default_collation_for_utf8mb4 = 'LATIN1_bin'")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 3721);
    assert_eq!(
        error.message,
        "Invalid default collation latin1_bin: utf8mb4_0900_ai_ci or utf8mb4_general_ci or utf8mb4_bin expected"
    );
    assert_eq!(
        one(&mut session, "SELECT @@default_collation_for_utf8mb4"),
        "utf8mb4_general_ci"
    );
    assert!(row_text(session.run("SHOW WARNINGS")).is_empty());
}

/// Go `TestSessionGetterFuncs`: session-only status variables read their live
/// fields rather than the registry defaults, including the zero-value JSON
/// shape of `LastQueryInfo`.
#[test]
fn session_getter_functions_read_live_defaults() {
    let mut session = Session::new();

    assert_eq!(one(&mut session, "SELECT @@tidb_current_ts"), "0");
    assert_eq!(one(&mut session, "SELECT @@tidb_last_txn_info"), "");
    assert_eq!(
        one(&mut session, "SELECT @@tidb_last_query_info"),
        "{\"txn_scope\":\"global\",\"start_ts\":0,\"for_update_ts\":0,\"ru_consumption\":0,\"ru_v2_consumption\":0}"
    );
    assert_eq!(one(&mut session, "SELECT @@last_plan_from_cache"), "0");
    assert_eq!(one(&mut session, "SELECT @@last_plan_from_binding"), "0");
}

/// Go `pkg/sessionctx/variable/sysvar_test.go::TestInstanceScopedVars`:
/// instance-only values are read from the process/config tier, not from a
/// session copy or a stale catalog default.
#[test]
fn instance_scoped_getters_read_live_config_defaults() {
    let session = Session::new();
    let expected = [
        ("tidb_general_log", "OFF"),
        ("tidb_pprof_sql_cpu", "0"),
        ("tidb_expensive_query_time_threshold", "60"),
        ("tidb_expensive_txn_time_threshold", "600"),
        ("tidb_memory_usage_alarm_ratio", "0.7"),
        ("tidb_memory_usage_alarm_keep_record_num", "5"),
        ("tidb_force_priority", "NO_PRIORITY"),
        ("ddl_slow_threshold", "300"),
        ("plugin_dir", "/data/deploy/plugin"),
        ("plugin_load", ""),
        ("tidb_slow_log_threshold", "300"),
        ("tidb_record_plan_in_slow_log", "ON"),
        ("tidb_enable_slow_log", "ON"),
        ("tidb_check_mb4_value_in_utf8", "ON"),
        ("tidb_enable_collect_execution_info", "ON"),
        ("tidb_log_file_max_days", "0"),
        ("tidb_rc_read_check_ts", "OFF"),
    ];
    for (name, value) in expected {
        assert_eq!(session.vars.get_system(name).unwrap(), value, "{name}");
    }

    let config = session.vars.get_system("tidb_config").unwrap();
    assert!(config.starts_with('{'));
    assert!(config.contains("instance"));
}

/// Go `tidb_log_file_max_days`'s `SetGlobal`: the value reaches the running
/// logger (`ReplaceLogger`) and leaves `@@tidb_config` alone, as the Go
/// server (e237fcccf7) answers.
#[test]
fn log_file_max_days_replaces_the_logger() {
    let file = std::env::temp_dir().join(format!("tidb-log-max-days-{}.log", std::process::id()));
    let name = file.to_str().unwrap().to_owned();
    let _config = crate::testkit::update_global_config(|c| c.log.file.filename = name);
    let mut session = Session::new();
    session.run("set global tidb_log_file_max_days = 3").unwrap();
    assert_eq!(one(&mut session, "select @@global.tidb_log_file_max_days"), "3");
    assert_eq!(one(&mut session, "select json_extract(@@tidb_config, '$.log.file.\"max-days\"')"), "0");
    let written = std::fs::read_to_string(&file).unwrap_or_default();
    let _ = std::fs::remove_file(&file);
    assert!(written.contains("replaced global logger with config"), "{written}");
    assert!(written.contains("max-days\\\":3"), "{written}");
}

/// Go `TestLcTimeNamesReadOnly`, `TestLcMessages`, and
/// `TestDefaultCharsetAndCollation`: locale and charset compatibility
/// variables expose their captured defaults, `lc_messages` remains mutable,
/// and the read-only `lc_time_names` write is rejected with 1238.
#[test]
fn locale_and_charset_compatibility_variables_match_go() {
    let mut session = Session::new();

    assert_eq!(
        one(&mut session, "SELECT @@character_set_connection"),
        "utf8mb4"
    );
    assert_eq!(
        one(&mut session, "SELECT @@collation_connection"),
        "utf8mb4_bin"
    );
    assert_eq!(one(&mut session, "SELECT @@lc_messages"), "en_US");
    assert_eq!(one(&mut session, "SELECT @@lc_time_names"), "en_US");

    session.run("SET lc_messages = 'zh_CN'").unwrap();
    assert_eq!(one(&mut session, "SELECT @@lc_messages"), "zh_CN");

    let error = session
        .run("SET GLOBAL lc_time_names = 'newvalue'")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1238);
    assert_eq!(one(&mut session, "SELECT @@lc_time_names"), "en_US");
}

/// Go's deprecated compatibility variables keep their source-specific
/// validation side effects: the TiFlash pipeline switch warns but stores the
/// requested boolean, MPP store-fail TTL is forced to `0s`, and column
/// tracking is forced to `ON`.
#[test]
fn deprecated_compatibility_variables_match_go() {
    let mut session = Session::new();

    session
        .run("SET GLOBAL tidb_enable_tiflash_pipeline_model = OFF")
        .unwrap();
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0][1], "1681");
    assert_eq!(
        warnings[0][2],
        "tidb_enable_tiflash_pipeline_model is deprecated and will be removed in a future release."
    );
    assert_eq!(
        one(
            &mut session,
            "SELECT @@global.tidb_enable_tiflash_pipeline_model"
        ),
        "0"
    );

    session.run("SET tidb_mpp_store_fail_ttl = '10s'").unwrap();
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0][0], "Warning");
    assert_eq!(warnings[0][1], "1105");
    assert_eq!(
        warnings[0][2],
        "tidb_mpp_store_fail_ttl is always 0s. This variable has been deprecated and will be removed in the future releases"
    );
    assert_eq!(one(&mut session, "SELECT @@tidb_mpp_store_fail_ttl"), "0s");

    session
        .run("SET GLOBAL tidb_enable_column_tracking = OFF")
        .unwrap();
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0][1], "1681");
    assert_eq!(
        warnings[0][2],
        "The 'tidb_enable_column_tracking' variable is deprecated and will be removed in future versions of TiDB. It is always set to 'ON' now."
    );
    assert_eq!(
        one(&mut session, "SELECT @@global.tidb_enable_column_tracking"),
        "1"
    );
}

/// Go's `tidb_enable_parallel_hashagg_spill` SetSession hook warns when the
/// session switch is turned OFF, but its GLOBAL assignment has no SetSession
/// side effect and ON assignments are quiet.
#[test]
fn parallel_hashagg_spill_warns_only_on_session_off_like_go() {
    let mut session = Session::new();

    session
        .run("SET SESSION tidb_enable_parallel_hashagg_spill = OFF")
        .unwrap();
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0][0], "Warning");
    assert_eq!(warnings[0][1], "1681");
    assert_eq!(
        warnings[0][2],
        "tidb_enable_parallel_hashagg_spill will be removed in the future and hash aggregate spill will be enabled by default."
    );
    assert_eq!(
        one(
            &mut session,
            "SELECT @@session.tidb_enable_parallel_hashagg_spill"
        ),
        "0"
    );

    session
        .run("SET SESSION tidb_enable_parallel_hashagg_spill = ON")
        .unwrap();
    assert!(row_text(session.run("SHOW WARNINGS")).is_empty());

    session
        .run("SET GLOBAL tidb_enable_parallel_hashagg_spill = OFF")
        .unwrap();
    assert!(row_text(session.run("SHOW WARNINGS")).is_empty());
    assert_eq!(
        one(
            &mut session,
            "SELECT @@global.tidb_enable_parallel_hashagg_spill"
        ),
        "0"
    );
}

/// Go's `tidb_scatter_region` Validation accepts only the empty, `table`, and
/// `global` modes, stores the mode lowercased, and leaves the previous value
/// untouched after a refusal.
#[test]
fn scatter_region_validation_matches_go() {
    let mut session = Session::new();

    session.run("SET tidb_scatter_region = 'TaBlE'").unwrap();
    assert_eq!(one(&mut session, "SELECT @@tidb_scatter_region"), "table");

    session
        .run("SET GLOBAL tidb_scatter_region = 'GLOBAL'")
        .unwrap();
    assert_eq!(
        one(&mut session, "SELECT @@global.tidb_scatter_region"),
        "global"
    );

    let error = session
        .run("SET tidb_scatter_region = 'invalid'")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1105);
    assert_eq!(
        error.message,
        "invalid value for 'invalid', it should be either '', 'table' or 'global'"
    );
    assert_eq!(one(&mut session, "SELECT @@tidb_scatter_region"), "table");

    session.run("SET tidb_scatter_region = ''").unwrap();
    assert_eq!(one(&mut session, "SELECT @@tidb_scatter_region"), "");
}

/// Go's deprecated exchange, cost-interface, and TiFlash-read switches are
/// compatibility shims: OFF emits the source warning and every assignment
/// stores ON.
#[test]
fn deprecated_always_on_switches_match_go() {
    let mut session = Session::new();

    session
        .run("SET tidb_enable_exchange_partition = OFF")
        .unwrap();
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0][1], "1105");
    assert_eq!(
        warnings[0][2],
        "tidb_enable_exchange_partition is always turned on. This variable has been deprecated and will be removed in the future releases"
    );
    assert_eq!(
        one(&mut session, "SELECT @@tidb_enable_exchange_partition"),
        "1"
    );

    session
        .run("SET tidb_enable_new_cost_interface = OFF")
        .unwrap();
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0][1], "1287");
    assert_eq!(
        warnings[0][2],
        "'OFF' is deprecated and will be removed in a future release. Please use ON instead"
    );
    assert_eq!(
        one(&mut session, "SELECT @@tidb_enable_new_cost_interface"),
        "1"
    );

    session
        .run("SET GLOBAL tidb_enable_tiflash_read_for_write_stmt = OFF")
        .unwrap();
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0][1], "1105");
    assert_eq!(
        warnings[0][2],
        "tidb_enable_tiflash_read_for_write_stmt is always turned on. This variable has been deprecated and will be removed in the future releases"
    );
    assert_eq!(
        one(
            &mut session,
            "SELECT @@global.tidb_enable_tiflash_read_for_write_stmt"
        ),
        "1"
    );
}

/// Go's `tidb_analyze_column_options` GLOBAL closure uppercases the two
/// accepted modes and refuses every other spelling.
#[test]
fn analyze_column_options_validation_matches_go() {
    let mut session = Session::new();

    session
        .run("SET GLOBAL tidb_analyze_column_options = 'predicate'")
        .unwrap();
    assert_eq!(
        one(&mut session, "SELECT @@global.tidb_analyze_column_options"),
        "PREDICATE"
    );

    let error = session
        .run("SET GLOBAL tidb_analyze_column_options = 'INDEX'")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1105);
    assert_eq!(
        error.message,
        "invalid value for tidb_analyze_column_options, it should be either 'ALL' or 'PREDICATE'"
    );
    assert_eq!(
        one(&mut session, "SELECT @@global.tidb_analyze_column_options"),
        "PREDICATE"
    );

    session
        .run("SET GLOBAL tidb_analyze_column_options = 'all'")
        .unwrap();
    assert_eq!(
        one(&mut session, "SELECT @@global.tidb_analyze_column_options"),
        "ALL"
    );
}

/// Go's TiFlash hash-aggregation preaggregation mode accepts exactly the
/// lower-case force_preagg/auto/force_streaming spellings.
#[test]
fn tiflash_hashagg_preaggregation_mode_validation_matches_go() {
    let mut session = Session::new();

    session
        .run("SET tiflash_hashagg_preaggregation_mode = 'auto'")
        .unwrap();
    assert_eq!(
        one(&mut session, "SELECT @@tiflash_hashagg_preaggregation_mode"),
        "auto"
    );

    session
        .run("SET tiflash_hashagg_preaggregation_mode = 'force_streaming'")
        .unwrap();
    let error = session
        .run("SET tiflash_hashagg_preaggregation_mode = 'AUTO'")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1105);
    assert_eq!(
        error.message,
        "incorrect value: `AUTO`. tiflash_hashagg_preaggregation_mode options: force_preagg, auto, force_streaming"
    );
    assert_eq!(
        one(&mut session, "SELECT @@tiflash_hashagg_preaggregation_mode"),
        "force_streaming"
    );
}

/// Go's GOGC tuner min/max closures reject a bound that crosses the sibling
/// bound and retain the previous GLOBAL values.
#[test]
fn gogc_tuner_bounds_validate_against_each_other() {
    let mut session = Session::new();

    session
        .run("SET GLOBAL tidb_gogc_tuner_min_value = 300")
        .unwrap();
    session
        .run("SET GLOBAL tidb_gogc_tuner_max_value = 600")
        .unwrap();

    let error = session
        .run("SET GLOBAL tidb_gogc_tuner_max_value = 300")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1105);
    assert_eq!(
        error.message,
        "tidb_gogc_tuner_max_value should be more than tidb_gogc_tuner_min_value"
    );
    assert_eq!(
        one(&mut session, "SELECT @@global.tidb_gogc_tuner_max_value"),
        "600"
    );

    let error = session
        .run("SET GLOBAL tidb_gogc_tuner_min_value = 600")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1105);
    assert_eq!(
        error.message,
        "tidb_gogc_tuner_min_value should be less than tidb_gogc_tuner_max_value"
    );
    assert_eq!(
        one(&mut session, "SELECT @@global.tidb_gogc_tuner_min_value"),
        "300"
    );
}

/// Go's deprecated auto-analyze partition batch-size validation appends the
/// standard 1681 warning while retaining the normalized integer value.
#[test]
fn auto_analyze_partition_batch_size_warns_like_go() {
    let mut session = Session::new();

    session
        .run("SET GLOBAL tidb_auto_analyze_partition_batch_size = 16")
        .unwrap();
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0][0], "Warning");
    assert_eq!(warnings[0][1], "1681");
    assert_eq!(
        warnings[0][2],
        "Updating 'tidb_auto_analyze_partition_batch_size' is deprecated. It will be made read-only in a future release."
    );
    assert_eq!(
        one(
            &mut session,
            "SELECT @@global.tidb_auto_analyze_partition_batch_size"
        ),
        "16"
    );
}

/// Go's deprecated index-serial-scan concurrency validation appends the
/// standard 1287 warning in both session and global scope while retaining the
/// normalized integer value.
#[test]
fn index_serial_scan_concurrency_warns_like_go() {
    let mut session = Session::new();

    session
        .run("SET tidb_index_serial_scan_concurrency = 8")
        .unwrap();
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0][0], "Warning");
    assert_eq!(warnings[0][1], "1287");
    assert_eq!(
        warnings[0][2],
        "The 'tidb_index_serial_scan_concurrency' variable is deprecated. Sequential scans follow 'tidb_executor_concurrency', and index statistics collection uses 'tidb_analyze_distsql_scan_concurrency'."
    );
    assert_eq!(
        one(
            &mut session,
            "SELECT @@session.tidb_index_serial_scan_concurrency"
        ),
        "8"
    );

    session
        .run("SET GLOBAL tidb_index_serial_scan_concurrency = 12")
        .unwrap();
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0][0], "Warning");
    assert_eq!(warnings[0][1], "1287");
    assert_eq!(
        warnings[0][2],
        "The 'tidb_index_serial_scan_concurrency' variable is deprecated. Sequential scans follow 'tidb_executor_concurrency', and index statistics collection uses 'tidb_analyze_distsql_scan_concurrency'."
    );
    assert_eq!(
        one(
            &mut session,
            "SELECT @@global.tidb_index_serial_scan_concurrency"
        ),
        "12"
    );
}

/// Go's deprecated prepared and non-prepared plan-cache size Validation
/// closures append the standard 1287 warning and name the shared session
/// cache-size replacement in both assignment scopes.
#[test]
fn deprecated_plan_cache_sizes_warn_like_go() {
    let mut session = Session::new();

    session
        .run("SET tidb_prepared_plan_cache_size = 120")
        .unwrap();
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        [[
            "Warning",
            "1287",
            "'tidb_prepared_plan_cache_size' is deprecated and will be removed in a future release. Please use tidb_session_plan_cache_size instead"
        ]]
    );
    assert_eq!(
        one(
            &mut session,
            "SELECT @@session.tidb_prepared_plan_cache_size"
        ),
        "120"
    );

    session
        .run("SET GLOBAL tidb_non_prepared_plan_cache_size = 140")
        .unwrap();
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        [[
            "Warning",
            "1287",
            "'tidb_non_prepared_plan_cache_size' is deprecated and will be removed in a future release. Please use tidb_session_plan_cache_size instead"
        ]]
    );
    assert_eq!(
        one(
            &mut session,
            "SELECT @@global.tidb_non_prepared_plan_cache_size"
        ),
        "140"
    );
}

/// Go's deprecated clustered/global-index compatibility switches preserve the
/// requested value but append their respective warning for both scopes.
#[test]
fn deprecated_index_switches_warn_like_go() {
    let mut session = Session::new();

    session
        .run("SET tidb_enable_clustered_index = 'INT_ONLY'")
        .unwrap();
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0][0], "Warning");
    assert_eq!(warnings[0][1], "1287");
    assert_eq!(
        warnings[0][2],
        "'INT_ONLY' is deprecated and will be removed in a future release. Please use 'ON' or 'OFF' instead"
    );
    assert_eq!(
        one(&mut session, "SELECT @@session.tidb_enable_clustered_index"),
        "INT_ONLY"
    );

    session
        .run("SET GLOBAL tidb_enable_global_index = OFF")
        .unwrap();
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0][0], "Warning");
    assert_eq!(warnings[0][1], "1105");
    assert_eq!(
        warnings[0][2],
        "tidb_enable_global_index is always turned on. This variable has been deprecated and will be removed in the future releases"
    );
    assert_eq!(
        one(&mut session, "SELECT @@global.tidb_enable_global_index"),
        "0"
    );
}

/// Go's partition-prune mode setter upgrades out-of-date enum spellings and
/// emits mode-transition warnings from its SESSION/GLOBAL hooks.
#[test]
fn partition_prune_mode_updates_and_warns_like_go() {
    let mut session = Session::new();

    session
        .run("SET SESSION tidb_partition_prune_mode = 'static-only'")
        .unwrap();
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0][0], "Warning");
    assert_eq!(warnings[0][1], "1681");
    assert_eq!(
        warnings[0][2],
        "static prune mode is deprecated and will be removed in the future release."
    );
    assert_eq!(
        one(&mut session, "SELECT @@session.tidb_partition_prune_mode"),
        "static"
    );

    session
        .run("SET SESSION tidb_partition_prune_mode = 'dynamic'")
        .unwrap();
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert_eq!(warnings.len(), 2);
    assert_eq!(warnings[0][0], "Warning");
    assert_eq!(warnings[0][1], "1105");
    assert_eq!(
        warnings[0][2],
        "Please analyze all partition tables again for consistency between partition and global stats"
    );
    assert_eq!(warnings[1][1], "1105");
    assert_eq!(
        warnings[1][2],
        "Please avoid setting partition prune mode to dynamic at session level and set partition prune mode to dynamic at global level"
    );

    session
        .run("SET GLOBAL tidb_partition_prune_mode = 'dynamic'")
        .unwrap();
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0][1], "1105");
    assert_eq!(
        warnings[0][2],
        "Please analyze all partition tables again for consistency between partition and global stats"
    );

    session
        .run("SET GLOBAL tidb_partition_prune_mode = 'static'")
        .unwrap();
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0][1], "1681");
    assert_eq!(
        warnings[0][2],
        "static prune mode is deprecated and will be removed in the future release."
    );
    assert_eq!(
        one(&mut session, "SELECT @@global.tidb_partition_prune_mode"),
        "static"
    );
}

/// Go's `mpp_exchange_compression_mode` `SetSession` hook warns when a
/// concrete mode is selected with `mpp_version = 0`, while `UNSPECIFIED` and
/// GLOBAL assignments remain quiet because the hook is session-only.
#[test]
fn mpp_exchange_compression_warns_only_for_v0_session_like_go() {
    let mut session = Session::new();

    session.run("SET SESSION mpp_version = 0").unwrap();
    session
        .run("SET SESSION mpp_exchange_compression_mode = 'FAST'")
        .unwrap();
    let warnings = row_text(session.run("SHOW WARNINGS"));
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0][0], "Warning");
    assert_eq!(warnings[0][1], "1105");
    assert_eq!(
        warnings[0][2],
        "mpp exchange compression won't work under current mpp version 0"
    );
    assert_eq!(
        one(
            &mut session,
            "SELECT @@session.mpp_exchange_compression_mode"
        ),
        "FAST"
    );

    session
        .run("SET SESSION mpp_exchange_compression_mode = 'UNSPECIFIED'")
        .unwrap();
    assert!(row_text(session.run("SHOW WARNINGS")).is_empty());

    session
        .run("SET GLOBAL mpp_exchange_compression_mode = 'FAST'")
        .unwrap();
    assert!(row_text(session.run("SHOW WARNINGS")).is_empty());
    assert_eq!(
        one(
            &mut session,
            "SELECT @@global.mpp_exchange_compression_mode"
        ),
        "FAST"
    );
}

/// Go's `tidb_foreign_key_check_in_shared_lock` Validation allows ON on the
/// classic kernel and gates it behind the experimental config on NextGen.
#[test]
fn foreign_key_check_in_shared_lock_obeys_kernel_gate_like_go() {
    let mut session = Session::new();

    if tidb_config_kerneltype::is_next_gen()
        && !tidb_config::config_tree::config::get_global_config()
            .experimental
            .allow_enable_foreign_key_check_in_shared_lock
    {
        let error = session
            .run("SET SESSION tidb_foreign_key_check_in_shared_lock = ON")
            .unwrap_err()
            .to_mysql_error();
        assert_eq!(error.code, 1231);
        assert_eq!(
            one(
                &mut session,
                "SELECT @@session.tidb_foreign_key_check_in_shared_lock"
            ),
            "0"
        );
    } else {
        session
            .run("SET SESSION tidb_foreign_key_check_in_shared_lock = ON")
            .unwrap();
        assert_eq!(
            one(
                &mut session,
                "SELECT @@session.tidb_foreign_key_check_in_shared_lock"
            ),
            "1"
        );
    }
}

/// Go master (`fb0565aa38b`, historical statistics removed): continuous
/// plan-replayer capture no longer needs `tidb_enable_historical_stats`, and
/// turning that switch on only warns.
#[test]
fn continuous_plan_replayer_capture_no_longer_requires_historical_stats() {
    let mut session = Session::new();
    session
        .run("SET SESSION tidb_enable_plan_replayer_continuous_capture = ON")
        .unwrap();
    assert_eq!(
        one(
            &mut session,
            "SELECT @@session.tidb_enable_plan_replayer_continuous_capture"
        ),
        "1"
    );
    session
        .run("SET GLOBAL tidb_enable_plan_replayer_continuous_capture = ON")
        .unwrap();
    assert_eq!(
        one(
            &mut session,
            "SELECT @@global.tidb_enable_plan_replayer_continuous_capture"
        ),
        "1"
    );
    session
        .run("SET GLOBAL tidb_enable_historical_stats = ON")
        .unwrap();
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        vec![vec![
            "Warning".to_owned(),
            "1105".to_owned(),
            "the historical statistics feature has been removed, so this will have no effect".to_owned(),
        ]]
    );
}

/// `sql_auto_is_null` carries the same `Validation` as the five read-only
/// no-op variables: turning it ON needs `tidb_enable_noop_functions`, and the
/// refusal branch returns `Off` rather than the requested value.
///
/// The `SET_VAR` hint is where that returned value shows: Go applies a hint
/// through `SetSystemVarWithRelaxedValidation`, which keeps the value the
/// hook returned and discards its error, so the statement succeeds while the
/// variable reads `0`. Source rows: `tests/integrationtest/t/session/vars.test`.
#[test]
fn a_noop_gated_variable_refuses_to_off_and_a_hint_takes_that_value() {
    let mut session = Session::new();
    assert_eq!(
        one(&mut session, "SELECT @@tidb_enable_noop_functions"),
        "OFF"
    );

    // The plain SET is the branch that keeps the error.
    let error = session
        .run("SET sql_auto_is_null = 1")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1235);
    assert_eq!(one(&mut session, "SELECT @@sql_auto_is_null"), "0");

    // The hint is the branch that keeps only the value.
    assert_eq!(
        one(
            &mut session,
            "SELECT /*+ SET_VAR(sql_auto_is_null=1) */ @@sql_auto_is_null"
        ),
        "0"
    );

    // With the gate open, both branches take the requested value -- so this
    // is the gate speaking, not a blanket refusal of the variable.
    session.run("SET @@tidb_enable_noop_functions = 1").unwrap();
    assert_eq!(
        one(
            &mut session,
            "SELECT /*+ SET_VAR(sql_auto_is_null=1) */ @@sql_auto_is_null"
        ),
        "1"
    );
    session.run("SET sql_auto_is_null = 1").unwrap();
    assert_eq!(one(&mut session, "SELECT @@sql_auto_is_null"), "1");
}

/// `@@warning_count` is Go's `SysWarningCount`: the count of the PREVIOUS
/// statement's warnings, snapshotted by `ResetContextOfStmt` at every
/// statement start.
///
/// The warning BUFFER is inherited only by the three statements that report
/// it, so reading the buffer answers `0` for every other statement --
/// including one asked immediately after a statement that warned. The counts
/// are a separate channel for exactly that reason.
#[test]
fn warning_count_reports_the_previous_statements_warnings() {
    let mut session = Session::new();
    assert_eq!(one(&mut session, "SELECT @@warning_count"), "0");

    // A duplicated `SET_VAR` hint is warning 3126.
    session
        .run(
            "SELECT /*+ SET_VAR(group_concat_max_len = 1024) \
             SET_VAR(group_concat_max_len = 2048) */ 1",
        )
        .unwrap();
    assert_eq!(one(&mut session, "SELECT @@warning_count"), "1");
    // The reading statement itself warned about nothing, so the next read is
    // back to zero -- the recorded sequence in `session/vars`.
    assert_eq!(one(&mut session, "SELECT @@session.warning_count"), "0");
    assert_eq!(one(&mut session, "SELECT @@local.warning_count"), "0");
    // `SHOW WARNINGS` still reports the buffer it inherits, which is the
    // other channel and is unchanged.
    assert_eq!(one(&mut session, "SELECT @@error_count"), "0");
}

/// Go's `group_concat_max_len` declares `IsHintUpdatableVerified` directly on
/// its SysVar. A duplicated SET_VAR therefore emits only the 3126 conflict,
/// not an extra 3637 "might not be affected" warning for each occurrence.
#[test]
fn duplicate_group_concat_set_var_warns_only_about_the_conflict() {
    let mut session = Session::new();
    session
        .run(
            "SELECT /*+ SET_VAR(group_concat_max_len = 1024) \
             SET_VAR(group_concat_max_len = 2048) */ 1",
        )
        .unwrap();

    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        vec![vec![
            "Warning".to_owned(),
            "3126".to_owned(),
            "Hint SET_VAR(group_concat_max_len=2048) is ignored as conflicting/duplicated."
                .to_owned(),
        ]]
    );
}

#[test]
fn check_mb4_value_in_utf8_is_typed_once_per_global_publication() {
    let mut vars = mock_session_vars();
    assert!(
        vars.check_mb4_value_in_utf8(),
        "Go DefTiDBCheckMb4ValueInUTF8 is true"
    );
    vars.set_global("tidb_check_mb4_value_in_utf8", "OFF".to_owned())
        .unwrap();
    assert!(!vars.check_mb4_value_in_utf8());
    vars.set_global("tidb_check_mb4_value_in_utf8", "1".to_owned())
        .unwrap();
    assert!(vars.check_mb4_value_in_utf8());
}

/// Go's typed plan-cache memory globals (`vardef.PreparedPlanCacheMemoryGuardRatio`,
/// the memory-monitor switch) follow each GLOBAL publication.
#[test]
fn plan_cache_memory_globals_are_typed_once_per_global_publication() {
    let mut vars = mock_session_vars();
    assert!(vars.prepared_plan_cache_memory_monitor());
    assert_eq!(
        vars.prepared_plan_cache_memory_guard_ratio(),
        tidb_vardef::defaults::DEF_TIDB_PREP_PLAN_CACHE_MEMORY_GUARD_RATIO
    );
    vars.set_global("tidb_enable_prepared_plan_cache_memory_monitor", "OFF".to_owned()).unwrap();
    vars.set_global("tidb_prepared_plan_cache_memory_guard_ratio", "0.5".to_owned()).unwrap();
    assert!(!vars.prepared_plan_cache_memory_monitor());
    assert_eq!(vars.prepared_plan_cache_memory_guard_ratio(), 0.5);
}

/// `tidb_session_plan_cache_size` is parsed once per variable generation and
/// a `SET` takes effect at the next statement.
#[test]
fn session_plan_cache_capacity_follows_set() {
    let mut session = Session::new();
    assert_eq!(session.session_plan_cache_capacity(), 100);
    session.run("SET SESSION tidb_session_plan_cache_size = 7").unwrap();
    assert_eq!(session.session_plan_cache_capacity(), 7);
    session.run("SET SESSION tidb_session_plan_cache_size = 9").unwrap();
    assert_eq!(session.session_plan_cache_capacity(), 9);
}

/// `SessionVars` over a fresh domain's GLOBAL tier (Go's
/// `GlobalVarsAccessor`, with its scope checks and SetGlobal hooks), as a
/// session installs it.
fn mock_session_vars() -> tidb_variable::vars::SessionVars {
    let mut vars = tidb_variable::vars::SessionVars::new();
    vars.seed_from_globals(std::sync::Arc::new(
        tidb_domain::global_sysvars::GlobalSysvars::new(),
    ))
    .expect("the domain's GLOBAL tier seeds a session");
    vars
}

/// Go `StmtCtx.SetVarHintRestore`: a `SET_VAR` overlay ends with its
/// statement, also for a variable whose read is a `GetSession` hook over a
/// typed field (`integrationtest` `sessionctx/setvar`, `session/vars`).
#[test]
fn set_var_hint_restores_variables_read_through_get_session() {
    let mut session = Session::new();
    let read = |session: &mut Session, sql: &str| row_text(session.run(sql))[0][0].clone();
    for (hinted, variable, overlay, restored) in [
        ("group_concat_max_len=4", "group_concat_max_len", "4", "1024"),
        ("tidb_partition_prune_mode=\"static\"", "tidb_partition_prune_mode", "static", "dynamic"),
        ("tidb_enable_inl_join_inner_multi_pattern=OFF", "tidb_enable_inl_join_inner_multi_pattern", "0", "1"),
    ] {
        assert_eq!(read(&mut session, &format!("SELECT /*+ SET_VAR({hinted}) */ @@{variable}")), overlay);
        assert_eq!(read(&mut session, &format!("SELECT @@{variable}")), restored, "{variable}");
    }
}

/// A transaction's start, kept as its timestamp, reads back as Go's
/// `json.Marshal(transaction.TxnInfo{TxnScope, StartTS})`.
#[test]
fn last_txn_info_started_reads_as_the_marshaled_txn_info() {
    let mut session = crate::tests_support::authenticated_session(&tidb_privilege::PrivilegeRegistry::default(), "root", "%");
    session.set_last_txn_info_before_txn_end(457_123);
    assert_eq!(
        session.last_txn_info_value(),
        tikv_client::transaction::TxnInfo { txn_scope: "global".to_owned(), start_ts: 457_123, ..Default::default() }.marshal()
    );
}
