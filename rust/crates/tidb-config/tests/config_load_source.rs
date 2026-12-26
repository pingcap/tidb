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

//! Source tests for the end-to-end load/default path from Go
//! `pkg/config/config_test.go::TestConfig`.

use std::collections::HashMap;

use tidb_config::config_tree::{is_all_removed_config_items, new_config, AtomicBool, LoadError};

fn example_config_text() -> &'static str {
    if tidb_config_kerneltype::is_next_gen() {
        include_str!("../testdata/config.toml.nextgen.example")
    } else {
        include_str!("../testdata/config.toml.example")
    }
}

#[test]
fn config_load_rejects_unknown_and_removed_items() {
    // Go `TestConfig`: the first file load rejects unknown keys.
    let mut conf = new_config();
    let err = conf
        .load_str("config.toml", "unrecognized-option-test = true\n")
        .unwrap_err();
    match err {
        LoadError::ValidationFailed {
            undecoded_items, ..
        } => {
            assert_eq!(undecoded_items, vec!["unrecognized-option-test".to_owned()]);
        }
        other => panic!("expected ValidationFailed, got {other:?}"),
    }

    // Go `TestConfig`: removed items are reported as a validation failure
    // and every undecoded item belongs to the removed-item set.
    let text = r#"
[log.file]
log-rotate = true
[performance]
mem-profile-interval = "1m"
[stmt-summary]
enable = false
enable-internal-query = true
max-stmt-count = 1000
max-sql-length = 1024
refresh-interval = 100
history-size = 100
"#;
    let err = conf.load_str("config.toml", text).unwrap_err();
    match err {
        LoadError::ValidationFailed {
            undecoded_items, ..
        } => assert!(is_all_removed_config_items(&undecoded_items)),
        other => panic!("expected ValidationFailed, got {other:?}"),
    }
}

#[test]
fn config_load_applies_source_overrides() {
    // Go `TestConfig`: the bulk config file load overwrites defaults.
    let text = r#"
token-limit = 0
enable-table-lock = true
alter-primary-key = true
delay-clean-table-lock = 5
split-region-max-num = 10000
server-version = "test_version"
repair-mode = true
max-index-length = 3080
index-limit = 70
table-column-count-limit = 4000
graceful-close-connections-timeout = 120
skip-register-to-dashboard = true
deprecate-integer-display-length = true
enable-enum-length-limit = false
stores-refresh-interval = 30
enable-forwarding = true
enable-global-kill = true
tidb-max-reuse-chunk = 10
tidb-max-reuse-column = 20
tidb-enable-exit-check = false
[performance]
txn-total-size-limit = 2000
tcp-no-delay = false
enable-load-fmsketch = true
plan-replayer-dump-worker-concurrency = 1
skip-init-stats = false
lite-init-stats = true
force-init-stats = false
[tikv-client]
commit-timeout = "41s"
max-batch-size = 128
region-cache-ttl = 6000
store-limit = 0
ttl-refreshed-txn-size = 8192
resolve-lock-lite-threshold = 16
copr-req-timeout = 120000000000
grpc-keepalive-timeout = 0.2
[tikv-client.async-commit]
keys-limit = 123
total-key-size-limit = 1024
[experimental]
allow-expression-index = true
allow-enable-foreign-key-check-in-shared-lock = true
[isolation-read]
engines = ["tiflash"]
[labels]
foo = "bar"
group = "abc"
zone = "dc-1"
[security]
spilled-file-encryption-method = "plaintext"
[pessimistic-txn]
deadlock-history-capacity = 123
deadlock-history-collect-retryable = true
pessimistic-auto-commit = true
[top-sql]
receiver-address = "127.0.0.1:10100"
[status]
grpc-keepalive-time = 20
grpc-keepalive-timeout = 10
grpc-concurrent-streams = 2048
grpc-initial-window-size = 10240
grpc-max-send-msg-size = 40960
[instance]
max_connections = 200
"#;

    let mut conf = new_config();
    conf.load_str("config.toml", text).unwrap();
    conf.valid().unwrap();

    assert_eq!(conf.token_limit, 1000);
    assert!(conf.enable_table_lock);
    assert!(conf.alter_primary_key);
    assert_eq!(conf.delay_clean_table_lock, 5);
    assert_eq!(conf.split_region_max_num, 10_000);
    assert_eq!(conf.server_version, "test_version");
    assert!(conf.repair_mode);
    assert_eq!(conf.max_index_length, 3080);
    assert_eq!(conf.index_limit, 70);
    assert_eq!(conf.table_column_count_limit, 4000);
    assert_eq!(conf.graceful_close_connections_timeout, 120);
    assert!(conf.skip_register_to_dashboard);
    assert!(conf.deprecate_integer_display_width);
    assert!(!conf.enable_enum_length_limit);
    assert_eq!(conf.stores_refresh_interval, 30);
    assert!(conf.enable_forwarding);
    assert!(conf.enable_global_kill);
    assert_eq!(conf.tidb_max_reuse_chunk, 10);
    assert_eq!(conf.tidb_max_reuse_column, 20);
    assert!(!conf.tidb_enable_exit_check);

    assert_eq!(conf.performance.txn_total_size_limit, 2000);
    assert!(!conf.performance.tcp_no_delay);
    assert!(conf.performance.enable_load_fmsketch);
    assert_eq!(conf.performance.plan_replayer_dump_worker_concurrency, 1);
    assert!(!conf.performance.skip_init_stats);
    assert!(conf.performance.lite_init_stats);
    assert!(!conf.performance.force_init_stats);

    assert_eq!(conf.tikv_client.commit_timeout, "41s");
    assert_eq!(conf.tikv_client.max_batch_size, 128);
    assert_eq!(conf.tikv_client.region_cache_ttl, 6000);
    assert_eq!(conf.tikv_client.store_limit, 0);
    assert_eq!(conf.tikv_client.ttl_refreshed_txn_size, 8192);
    assert_eq!(conf.tikv_client.resolve_lock_lite_threshold, 16);
    assert_eq!(conf.tikv_client.copr_req_timeout, 120 * 1_000_000_000);
    assert_eq!(
        conf.tikv_client.get_grpc_keep_alive_timeout(),
        200_000_000
    );
    assert_eq!(conf.tikv_client.async_commit.keys_limit, 123);
    assert_eq!(conf.tikv_client.async_commit.total_key_size_limit, 1024);

    assert!(conf.experimental.allows_expression_index);
    assert!(conf.experimental.allow_enable_foreign_key_check_in_shared_lock);
    assert_eq!(conf.isolation_read.engines, vec!["tiflash".to_owned()]);
    assert_eq!(
        conf.labels,
        HashMap::from([
            ("foo".to_owned(), "bar".to_owned()),
            ("group".to_owned(), "abc".to_owned()),
            ("zone".to_owned(), "dc-1".to_owned()),
        ])
    );
    assert_eq!(conf.security.spilled_file_encryption_method, "plaintext");
    assert_eq!(conf.pessimistic_txn.deadlock_history_capacity, 123);
    assert!(conf.pessimistic_txn.deadlock_history_collect_retryable);
    assert!(conf.pessimistic_txn.pessimistic_auto_commit.load());
    assert_eq!(conf.top_sql.receiver_address, "127.0.0.1:10100");
    assert_eq!(conf.status.grpc_keep_alive_time, 20);
    assert_eq!(conf.status.grpc_keep_alive_timeout, 10);
    assert_eq!(conf.status.grpc_concurrent_streams, 2048);
    assert_eq!(conf.status.grpc_initial_window_size, 10_240);
    assert_eq!(conf.status.grpc_max_send_msg_size, 40_960);
    assert_eq!(conf.instance.max_connections, 200);
}

#[test]
fn config_example_matches_global_config_except_auto_tls() {
    let mut conf = new_config();
    conf.load_str("config.toml", example_config_text()).unwrap();

    conf.security.auto_tls = false;
    let mut expected = new_config();
    expected.security.auto_tls = false;
    if tidb_config_kerneltype::is_next_gen() {
        expected.keyspace_name = "SYSTEM".to_owned();
        expected.pessimistic_txn.pessimistic_auto_commit = AtomicBool::new(true);
    }
    assert_eq!(conf, expected);
}

// Go `TestConfig` "RU formula defaults and config file".
#[test]
fn ru_formula_defaults_and_config_file() {
    let formula = |total: &str, tidb: &str, tikv: &str, tiflash: &str| tidb_config::config_tree::sections::RuFormula {
        total_ru: total.to_owned(),
        tidb_ru: tidb.to_owned(),
        tikv_ru: tikv.to_owned(),
        tiflash_ru: tiflash.to_owned(),
    };
    let mut conf = new_config();
    assert_eq!(conf.ru_v2.ru_formula, formula("0", "0", "0", "0"));
    conf.load_str(
        "config.toml",
        r#"[ru-v2.ru_formula]
total_ru = "cpuwork * 1.5 + scanbyte * 0.15"
tidb_ru = "cpuwork * 2"
tikv_ru = "scanbyte * 3"
tiflash_ru = "cpuwork * 10"
"#,
    )
    .unwrap();
    assert_eq!(
        conf.ru_v2.ru_formula,
        formula("cpuwork * 1.5 + scanbyte * 0.15", "cpuwork * 2", "scanbyte * 3", "cpuwork * 10")
    );
    conf.valid().unwrap();
    let data = serde_json::to_string(&conf).unwrap();
    assert!(!data.contains("ru_formula") && !data.contains("cpuwork * 1.5"), "{data}");

    let mut partial = new_config();
    partial.load_str("config.toml", "[ru-v2.ru_formula]\ntidb_ru = \"cpuwork\"\n").unwrap();
    assert_eq!(partial.ru_v2.ru_formula, formula("0", "cpuwork", "0", "0"));

    // Go `Config.Valid`.
    partial.ru_v2.ru_formula.tikv_ru = "cpuwork / 2".to_owned();
    assert_eq!(
        partial.valid().unwrap_err(),
        "invalid ru-v2.ru_formula: invalid tikvRU expression: unsupported binary operator"
    );
}

// Go `TestConfig` "cross AZ weight is not configurable".
#[test]
fn cross_az_weight_is_not_configurable() {
    let mut conf = new_config();
    // Go's toml decode ignores the `toml:"-"` field (reported undecoded).
    let _ = conf.load_str("config.toml", "[ru-v2.stmt-weights]\nCrossAZNetByte = 2\ncross-az-net-byte = 2\n");
    assert_eq!(conf.ru_v2.stmt_weights.cross_az_net_byte, 0.0);
    let decoded: tidb_config::config_tree::RuV2Config =
        serde_json::from_str(r#"{"stmt-weights":{"CrossAZNetByte":2,"cross-az-net-byte":2}}"#).unwrap();
    assert_eq!(decoded.stmt_weights.cross_az_net_byte, 0.0);
    conf.ru_v2.stmt_weights.cross_az_net_byte = 2.0;
    let data = serde_json::to_string(&conf.ru_v2.stmt_weights).unwrap();
    assert!(!data.contains("CrossAZ") && !data.contains("cross-az"), "{data}");
    let encoded = tidb_config::config_tree::to_toml(&conf.ru_v2.stmt_weights).unwrap();
    assert!(!encoded.contains("CrossAZ") && !encoded.contains("cross-az"), "{encoded}");
}

// Go `TestConfig` "RU v2 statement weights".
#[test]
fn ru_v2_statement_weights() {
    assert_eq!(new_config().ru_v2.stmt_weights, tidb_resourcegroup_ruv2::default_weights());
    let want = tidb_resourcegroup_ruv2::StmtWeights {
        cross_az_net_byte: 0.0,
        cpu_work: 2.0,
        scan_byte: 3.0,
        net_byte: 5.0,
        frontend_compile_byte: 7.0,
        hash_state_row: 11.0,
        join_output_row: 13.0,
        write_statement: 17.0,
        operator_num: 19.0,
        write_key: 23.0,
        write_byte: 29.0,
    };
    let mut conf = new_config();
    conf.load_str(
        "config.toml",
        r#"
[ru-v2.stmt-weights]
cpu-work = 2
scan-byte = 3
net-byte = 5
frontend-compile-byte = 7
hash-state-row = 11
join-output-row = 13
write-statement = 17
operator-num = 19
write-key = 23
write-byte = 29
"#,
    )
    .unwrap();
    assert_eq!(conf.ru_v2.stmt_weights, want);

    let decoded: tidb_config::config_tree::RuV2Config = serde_json::from_str(
        r#"{"stmt-weights":{"cpu-work":2,"scan-byte":3,"net-byte":5,"frontend-compile-byte":7,
            "hash-state-row":11,"join-output-row":13,"write-statement":17,"operator-num":19,
            "write-key":23,"write-byte":29}}"#,
    )
    .unwrap();
    assert_eq!(decoded.stmt_weights, want);

    conf.ru_v2.stmt_weights.cpu_work = -1.0;
    assert_eq!(conf.valid().unwrap_err(), "ru-v2.stmt-weights.cpu-work must be finite and non-negative, got -1");
}

// Go `TestConfig` "RU report mode".
#[test]
fn ru_report_mode() {
    use tidb_config::config_tree::sections::{RU_REPORT_MODE_FULL, RU_REPORT_MODE_RESULT};
    assert_eq!(new_config().ru_v2.report_mode, RU_REPORT_MODE_RESULT);
    for mode in [RU_REPORT_MODE_RESULT, RU_REPORT_MODE_FULL] {
        let mut conf = new_config();
        conf.load_str("ru.toml", &format!("[ru-v2]\nreport-mode = \"{mode}\"\n")).unwrap();
        conf.valid().unwrap();
        assert_eq!(conf.ru_v2.report_mode, mode);
    }
    for mode in ["", "FULL", "invalid"] {
        let mut conf = new_config();
        conf.ru_v2.report_mode = mode.to_owned();
        assert!(conf.valid().unwrap_err().contains("invalid ru-v2.report-mode"));
    }
}

// Go `TestConfig` "DDL RU weights".
#[test]
fn ddl_ru_weights() {
    let mut conf = new_config();
    assert_eq!(conf.ru_v2.ddl_weights.txn_kv_bytes, 1.0);
    assert_eq!(conf.ru_v2.ddl_weights.ingest_kv_bytes, 1.0);
    conf.load_str("ru.toml", "[ru-v2.ddl-weights]\ntxn-kv-bytes = 2\ningest-kv-bytes = 3\n").unwrap();
    conf.valid().unwrap();
    assert_eq!(conf.ru_v2.ddl_weights.txn_kv_bytes, 2.0);
    assert_eq!(conf.ru_v2.ddl_weights.ingest_kv_bytes, 3.0);
    let encoded = serde_json::to_string(&conf.ru_v2.ddl_weights).unwrap();
    assert_eq!(encoded, r#"{"txn-kv-bytes":2.0,"ingest-kv-bytes":3.0}"#);

    for invalid in [-1.0, f64::NAN, f64::INFINITY] {
        let mut conf = new_config();
        conf.ru_v2.ddl_weights.txn_kv_bytes = invalid;
        assert!(conf.valid().unwrap_err().contains("ru-v2.ddl-weights.txn-kv-bytes"));
        let mut conf = new_config();
        conf.ru_v2.ddl_weights.ingest_kv_bytes = invalid;
        assert!(conf.valid().unwrap_err().contains("ru-v2.ddl-weights.ingest-kv-bytes"));
    }
}

// Go `TestConfig`: graceful-close-connections-timeout (b1731737246).
#[test]
fn graceful_close_connections_timeout() {
    assert_eq!(new_config().graceful_close_connections_timeout, 15);
    let mut conf = new_config();
    conf.graceful_close_connections_timeout = 0;
    conf.valid().unwrap();
    conf.graceful_close_connections_timeout = -1;
    assert!(conf.valid().unwrap_err().contains("graceful-close-connections-timeout"));
}

/// `testdata/go-config.{json,toml}`: what Go's `json.Marshal` and
/// `toml.NewEncoder` write for `config.NewConfig()`, without the path of the
/// machine it ran on.
#[test]
fn the_configuration_encodes_as_in_go() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let config = new_config();
    let mut json = serde_json::to_value(&config).unwrap();
    json.as_object_mut().unwrap().remove("tmp-storage-path").unwrap();
    let go: serde_json::Value = serde_json::from_str(include_str!("../testdata/go-config.json")).unwrap();
    // Go writes the float 1 as `1`; the numbers are compared by value.
    fn by_value(value: &mut serde_json::Value) {
        match value {
            serde_json::Value::Number(number) => *value = serde_json::json!(number.as_f64()),
            serde_json::Value::Object(fields) => fields.values_mut().for_each(by_value),
            serde_json::Value::Array(items) => items.iter_mut().for_each(by_value),
            _ => {}
        }
    }
    let mut go = go;
    by_value(&mut json);
    by_value(&mut go);
    assert_eq!(json, go);

    let mut toml: toml::Table = tidb_config::config_tree::to_toml(&config).unwrap().parse().unwrap();
    toml.remove("tmp-storage-path").unwrap();
    let go: toml::Table = include_str!("../testdata/go-config.toml").parse().unwrap();
    assert_eq!(toml, go);
    // What was written can be loaded again, but for the deploy mode's number.
    toml.remove("deploy-mode").unwrap();
    let read: tidb_config::config_tree::Config = toml.try_into().unwrap();
    assert_eq!(read.tikv_client, config.tikv_client);
}

/// Go's TOML reader takes a `time.Duration` as text or as nanoseconds, and an
/// unsigned setting is 64 bits wide.
#[test]
fn durations_and_wide_numbers_load_as_in_go() {
    let load = |text: &str| {
        let mut config = new_config();
        config.load_str("config.toml", text).map(|()| config)
    };
    let config = load(
        "[tikv-client]\ncopr-req-timeout = \"1m30s\"\nmax-batch-wait-time = \"2ms\"\nmax-batch-size = 5000000000\n\
         [tikv-client.async-commit]\nsafe-window = \"3s\"\nallowed-clock-drift = 3\n\
         [pd-client]\npd-server-timeout = 5000000000\n\
         [opentracing.reporter]\nbuffer-flush-interval = \"1s\"\n[cse]\ncolumnar-collect-timeout = \"7s\"\n",
    )
    .unwrap();
    let client = &config.tikv_client;
    assert_eq!((client.copr_req_timeout, client.max_batch_wait_time), (90_000_000_000, 2_000_000));
    assert_eq!((client.async_commit.safe_window, client.async_commit.allowed_clock_drift), (3_000_000_000, 3));
    assert_eq!((client.max_batch_size, config.pd_client.pd_server_timeout), (5_000_000_000, 5_000_000_000));
    assert_eq!(config.open_tracing.reporter.buffer_flush_interval, 1_000_000_000);
    assert_eq!(config.cse.columnar_collect_timeout, 7_000_000_000);

    let error = load("[tikv-client]\ncopr-req-timeout = \"abc\"\n").unwrap_err().to_string();
    assert!(error.contains("invalid duration: \"abc\""), "{error}");
}
