// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

#![allow(missing_docs)]

use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use tidb_server::{run_configured_node, NodeConfigError, RunConfiguredNodeError};
use tidb_spill_storage::{SpillEncryptionMethod, SpillStorageOpenError};

fn required() -> Vec<&'static str> {
    vec![
        "tidb-server",
        "--store",
        "tikv",
        "--path",
        "127.0.0.1:2379,127.0.0.1:2380",
    ]
}

struct ConfigFile(PathBuf);

impl ConfigFile {
    fn write(name: &str, contents: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "tidb_rust_node_config_{name}_{}_{}.toml",
            std::process::id(),
            std::thread::current().name().unwrap_or("thread")
        ));
        std::fs::write(&path, contents).expect("write config fixture");
        Self(path)
    }
}

impl Drop for ConfigFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[test]
fn configured_spill_policy_is_loaded_from_the_tidb_config_file() {
    let file = ConfigFile::write(
        "spill_policy",
        r#"
host = "127.0.0.1"
path = "127.0.0.1:2379"
store = "tikv"
tmp-storage-path = "/private/tmp/tidb-configured-spill"
tmp-storage-quota = 1048576

[security]
spilled-file-encryption-method = "AeS128-CtR"

[pessimistic-txn]
deadlock-history-capacity = 123
deadlock-history-collect-retryable = true
"#,
    );
    let path = file.0.to_string_lossy().into_owned();
    let config = tidb_server::parse_node_config([
        "tidb-server",
        "--config",
        &path,
    ]);
    let config =
        config.unwrap_or_else(|error| panic!("configured startup must be admitted: {error}"));
    assert_eq!(config.host, "127.0.0.1");
    assert_eq!(config.pd_endpoints, ["127.0.0.1:2379"]);
    assert_eq!(config.spill_storage.quota_bytes, 1_048_576);
    assert_eq!(config.deadlock_history_capacity, 123);
    assert!(config.deadlock_history_collect_retryable);
    assert_eq!(
        config.spill_storage.encryption,
        SpillEncryptionMethod::Aes128Ctr
    );
    assert!(config
        .spill_storage
        .path
        .starts_with("/private/tmp/tidb-configured-spill"));
    assert_eq!(
        config.spill_storage.path.file_name().unwrap(),
        "tmp-storage"
    );
    assert_eq!(
        config
            .spill_storage
            .path
            .parent()
            .and_then(std::path::Path::file_name)
            .unwrap(),
        "MTI3LjAuMC4xOjQwMDAvMC4wLjAuMDoxMDA4MA=="
    );
    #[cfg(unix)]
    assert_eq!(
        config
            .spill_storage
            .path
            .parent()
            .and_then(std::path::Path::parent)
            .and_then(std::path::Path::file_name)
            .unwrap(),
        format!("{}_tidb", rustix::process::getuid().as_raw()).as_str()
    );
}

#[test]
fn configured_sem_is_installed_before_startup_resource_admission() {
    struct DisableSemOnDrop;

    impl Drop for DisableSemOnDrop {
        fn drop(&mut self) {
            tidb_sem_v2::disable();
            tidb_sem::disable();
        }
    }

    tidb_sem_v2::disable();
    tidb_sem::disable();
    let _reset = DisableSemOnDrop;
    let base = std::env::temp_dir().join(format!("tidb-server-sem-startup-{}", std::process::id()));
    let sem = ConfigFile::write(
        "sem_v2",
        &format!(
            "{{\"version\":\"1.0\",\"tidb_version\":{:?}}}",
            tidb_sem_v2::tidb_release_version()
        ),
    );
    let file = ConfigFile::write(
        "sem_startup",
        &format!(
            "tmp-storage-path = {:?}\ntmp-storage-quota = {}\n\n[security]\nenable-sem = true\nsem-config = {:?}\n",
            base,
            i64::MAX,
            sem.0,
        ),
    );
    let path = file.0.to_string_lossy().into_owned();
    let mut args = required();
    args.extend(["--config", &path]);

    let config = tidb_server::parse_node_config(args).expect("security.enable-sem is an owned startup option");
    let error = run_configured_node(config).unwrap_err();
    assert!(matches!(
        error,
        RunConfiguredNodeError::Spill(SpillStorageOpenError::QuotaExceedsAvailable { .. })
    ));
    assert!(tidb_sem_v2::is_enabled());
    assert!(!tidb_sem::is_enabled());
    let _ = std::fs::remove_dir_all(base);
}

#[test]
fn version_flag_prints_the_effective_source_identity_without_topology() {
    let defaults = Command::new(env!("CARGO_BIN_EXE_tidb-server"))
        .arg("-V")
        .output()
        .expect("run tidb-server -V");
    assert!(defaults.status.success(), "{:?}", defaults.status);
    assert!(
        String::from_utf8(defaults.stdout)
            .unwrap()
            .contains("Store: unistore")
    );

    let file = ConfigFile::write(
        "version_flag",
        "store = \"tikv\"\n\
         tidb-edition = \"Starter\"\n\
         tidb-release-version = \"v9.0.0\"\n\
         server-version = \"8.0.11-TiDB-v9.0.0\"\n",
    );
    let path = file.0.to_string_lossy().into_owned();
    let output = Command::new(env!("CARGO_BIN_EXE_tidb-server"))
        .args(["-V", "--config", path.as_str()])
        .output()
        .expect("run tidb-server -V");
    if tidb_config_kerneltype::is_next_gen() {
        // NextGen's edition and versions are its build's (Go `main`).
        assert!(!output.status.success(), "{:?}", output.status);
        assert!(String::from_utf8_lossy(&output.stderr).contains("not allowed to set in nextgen kernel"));
        return;
    }
    assert!(output.status.success(), "{:?}", output.status);
    let output = String::from_utf8(output.stdout).unwrap();
    assert!(output.contains("Store: tikv"), "{output}");
    assert!(output.contains("Edition: Starter"), "{output}");
    assert!(output.contains("Release Version: v9.0.0"), "{output}");
}

#[test]
fn explicit_cli_values_override_the_config_before_validation() {
    let file = ConfigFile::write(
        "cli_precedence",
        r#"
host = "0.0.0.0"
port = 70000
path = "not-a-pd-endpoint"
store = "bogus"
lease = "not-a-duration"
"#,
    );
    let path = file.0.to_string_lossy().into_owned();
    let mut args = required();
    args.extend([
        "--config",
        &path,
        "--host",
        "127.0.0.1",
        "-P",
        "4406",
        "--store",
        "TIKV",
        "-lease",
        "9s",
    ]);
    let config = tidb_server::parse_node_config(args).unwrap();
    assert_eq!(config.port, 4406);
    assert_eq!(config.schema_lease, Duration::from_secs(9));
    assert_eq!(config.pd_endpoints, ["127.0.0.1:2379", "127.0.0.1:2380"]);
}

#[test]
fn shared_config_reaches_runtime_without_a_second_whitelist() {
    let file = ConfigFile::write(
        "shared_owner",
        r#"
socket = "/private/tmp/shared-{Port}.sock"
advertise-address = "database.example"
[performance]
stats-lease = "17ms"
[status]
report-status = false
status-host = "127.0.0.2"
status-port = 10091
[security]
ssl-ca = "ca.pem"
[isolation-read]
engines = ["tikv", "tidb"]
"#,
    );
    let path = file.0.to_string_lossy().into_owned();
    let mut args = required();
    args.extend(["--config", &path]);
    let config = tidb_server::parse_node_config(args).expect("the shared config owner accepts these options");
    assert_eq!(format!("{:?}", config.stats_lease), "Positive(17ms)");
    assert!(!config.report_status);
    assert_eq!(config.status_host, "127.0.0.2");
    assert_eq!(config.status_port, 10091);
    assert_eq!(config.advertise_address, "database.example");
    assert_eq!(config.socket, "/private/tmp/shared-4000.sock");
    assert_eq!(config.isolation_read_engines, ["tikv", "tidb"]);
}

#[test]
fn automatic_tls_uses_the_go_config_default() {
    let config = tidb_server::parse_node_config(required()).unwrap();
    assert!(!config.auto_tls, "Go defaults security.auto-tls to false");
}

#[test]
fn recognized_config_leaves_use_the_shared_config_owner() {
    for (name, contents) in [
        ("log", "[log]\nlevel = \"debug\"\n"),
        ("status", "[status]\nstatus-port = 10081\n"),
        ("sql_ca", "[security]\nssl-ca = \"ca.pem\"\n"),
        (
            "cluster_verify_cn",
            "[security]\ncluster-verify-cn = [\"tidb\"]\n",
        ),
    ] {
        let file = ConfigFile::write(name, contents);
        let path = file.0.to_string_lossy().into_owned();
        let mut args = required();
        args.extend(["--config", &path]);
        tidb_server::parse_node_config(args).expect("recognized source configuration survives projection");
    }
}

#[test]
fn config_check_and_strict_modes_use_source_validation_without_starting_resources() {
    let valid = ConfigFile::write("config_check", "[performance]\nstats-lease = \"0s\"\n");
    let result = Command::new(env!("CARGO_BIN_EXE_tidb-server"))
        .args(["--config-check", "--config", valid.0.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(result.status.success(), "{:?}", result);
    assert!(String::from_utf8_lossy(&result.stdout).contains("config check successful"));
    let unknown = ConfigFile::write("config_strict", "not-a-tidb-option = true\n");
    let path = unknown.0.to_str().unwrap();
    let mut args = required();
    args.extend(["--config", path]);
    tidb_server::parse_node_config(args.clone()).expect("Go warns by default about unknown config");
    args.push("--config-strict");
    assert!(tidb_server::parse_node_config(args)
        .unwrap_err()
        .to_string()
        .contains("not-a-tidb-option"));
}

#[test]
fn config_path_accepts_inline_syntax_and_reports_missing_files() {
    assert!(tidb_server::node_config_help_text().contains("  -config string\n    \tconfig file path\n"));
    let file = ConfigFile::write("inline", "tmp-storage-quota = -1\n");
    let inline = format!("--config={}", file.0.display());
    let mut args = required()
        .into_iter()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    args.push(inline);
    assert!(tidb_server::parse_node_config(args).is_ok());

    let mut missing = required();
    missing.extend(["--config", "/private/tmp/does-not-exist-tidb-config.toml"]);
    assert!(matches!(
        tidb_server::parse_node_config(missing),
        Err(NodeConfigError::ConfigFile { .. })
    ));
}

#[test]
fn impossible_spill_quota_fails_before_auth_listener_or_cluster_startup() {
    let base = std::env::temp_dir().join(format!(
        "tidb-server-impossible-spill-quota-{}",
        std::process::id()
    ));
    let file = ConfigFile::write(
        "impossible_quota",
        &format!(
            "tmp-storage-path = {:?}\ntmp-storage-quota = {}\n",
            base,
            i64::MAX
        ),
    );
    let path = file.0.to_string_lossy().into_owned();
    let mut args = required();
    args.extend(["--config", &path]);
    let config = tidb_server::parse_node_config(args).unwrap();
    let error = run_configured_node(config).unwrap_err();
    assert!(matches!(
        error,
        RunConfiguredNodeError::Spill(SpillStorageOpenError::QuotaExceedsAvailable { .. })
    ));
    let _ = std::fs::remove_dir_all(base);
}

#[test]
fn source_tikv_startup_uses_the_shared_catalog() {
    // cmd/tidb-server/main_test.go:50 TestRunMain
    // pkg/config/config_test.go:960 TestConfig
    // pkg/config/store_test.go:23 TestStoreType
    let config = tidb_server::parse_node_config(required()).unwrap();
    // Go `DefHost`, the wildcard.
    assert_eq!(config.host, "0.0.0.0");
    assert_eq!(config.port, 4000);
    assert_eq!(config.pd_endpoints, ["127.0.0.1:2379", "127.0.0.1:2380"]);
    // Go's `config.Instance.MaxConnections` default is 0: unlimited.
    assert_eq!(config.max_connections, 0);
    assert_eq!(config.deadlock_history_capacity, 10);
    assert!(!config.deadlock_history_collect_retryable);
}

#[test]
fn source_port_alias_and_long_option_share_one_value_slot() {
    let mut source_alias = required();
    source_alias.extend(["-P", "4406"]);
    assert_eq!(tidb_server::parse_node_config(source_alias).unwrap().port, 4406);

    // Go's `flag` package takes `-P` and `--P` alike, the last one winning;
    // `--port` is no flag Go defines.
    let mut doubled = required();
    doubled.extend(["--P", "4406"]);
    assert_eq!(tidb_server::parse_node_config(doubled).unwrap().port, 4406);
    let mut both = required();
    both.extend(["-P", "4406", "--P", "4407"]);
    assert_eq!(tidb_server::parse_node_config(both).unwrap().port, 4407);
    let mut port = required();
    port.extend(["--port", "4407"]);
    assert!(tidb_server::parse_node_config(port).is_err());
}

/// Go's `initFlagSet` spelling of the store flags: `-store unistore -path
/// <dir>` (the register's B03 refusal, `unsupported option -store`).
#[test]
fn go_single_dash_store_flags_are_accepted() {
    let config = tidb_server::parse_node_config([
        "tidb-server",
        "-store",
        "unistore",
        "-path",
        "127.0.0.1:2379",
        "-P",
        "4406",
    ])
    .expect("Go's single-dash flags parse");
    assert_eq!(config.store_kind, tidb_domain_core::node_config::StoreKind::Unistore);
    assert_eq!(config.port, 4406);
}

#[test]
fn unsupported_or_ambiguous_startup_options_fail_closed() {
    // pkg/config/config_test.go:457 TestRemovedVariableCheck
    let mut mock = required();
    mock.extend(["--store", "mocktikv"]);
    assert!(matches!(
        tidb_server::parse_node_config(mock),
        Err(NodeConfigError::UnsupportedStore(store)) if store == "mocktikv"
    ));

    let file = ConfigFile::write("empty", "");
    let path = file.0.to_string_lossy().into_owned();
    let mut config_file = required();
    config_file.extend(["--config", &path]);
    assert!(tidb_server::parse_node_config(config_file).is_ok());

    // Go's `flag` package: a repeated `-config` takes its last value.
    let mut repeated_config = required();
    repeated_config.extend(["--config", &path, "-config", &path]);
    assert!(tidb_server::parse_node_config(repeated_config).is_ok());

    let mut removed_parallel_id = required();
    removed_parallel_id.extend(["--column-id", "3"]);
    let error = tidb_server::parse_node_config(removed_parallel_id).unwrap_err();
    assert!(error.to_string().contains("flag provided but not defined: -column-id"), "{error}");
}

#[test]
fn a_node_binds_a_non_loopback_listener() {
    // The accounts are the store's `mysql.user` (Go's one account source),
    // so any listener Go binds is admitted.
    let config = tidb_server::parse_node_config(vec![
        "tidb-server",
        "--store",
        "tikv",
        "--path",
        "172.31.36.41:2379",
        "--host",
        "0.0.0.0",
        "-P",
        "4000",
    ])
    .expect("a private-network listener");
    assert_eq!(config.host, "0.0.0.0");
}

/// Go has no connection-count flag: `[instance] max_connections` is the
/// limit, zero meaning unlimited (`checkConnectionCount`).
#[test]
fn connection_limit_comes_from_the_instance_config() {
    for count in [0u32, 1, 256, 4294967295] {
        let file = ConfigFile::write("max_connections", &format!("[instance]\nmax_connections = {count}\n"));
        let path = file.0.to_string_lossy().into_owned();
        let mut args = required();
        args.extend(["--config", &path]);
        assert_eq!(tidb_server::parse_node_config(args).unwrap().max_connections, count as usize);
    }
    let mut args = required();
    args.extend(["--max-connections", "3"]);
    assert!(tidb_server::parse_node_config(args).is_err());
}

#[test]
fn packet_limit_and_help_are_checked_before_startup() {
    // cmd/tidb-server/main_test.go:56 TestExitCodeForSignal
    // pkg/config/config_test.go:1317 TestTxnTotalSizeLimitValid
    for option in ["--max-allowed-packet", "--connection-timeout-ms", "--lease-ms", "--no-auto-tls"] {
        let mut args = required();
        args.extend([option, "0"]);
        assert!(tidb_server::parse_node_config(args).is_err(), "{option} is no Go flag");
    }
    for help in ["--help", "-h", "-help"] {
        assert_eq!(
            tidb_server::parse_node_config(["tidb-server", help]),
            Err(NodeConfigError::HelpRequested)
        );
    }
    assert!(tidb_server::node_config_help_text().starts_with("Usage of tidb-server:\n  -L string\n"));
    assert!(tidb_server::node_config_help_text()
        .contains("  -store string\n    \tregistered store name, [tikv unistore mocktikv] (default \"unistore\")\n"));
    assert!(!tidb_server::node_config_help_text().contains("--read-table"));
    assert!(!tidb_server::node_config_help_text().contains("--column-id"));
}

/// Go `overrideConfig`: `--advertise-address` is what a PEER dials, and
/// it is what this node publishes in `/tidb/server/info`. The flag wins;
/// with none, the bind host stands in -- unless that host is the
/// wildcard, where Go advertises `util.GetLocalIP()` rather than `0.0.0.0`
/// to the cluster. More than one address is refused by name.
#[test]
fn the_advertise_address_follows_gos_resolution() {
    // Go `defaultConf.Host` is `DefHost`, the wildcard.
    let wildcard = tidb_server::parse_node_config(["tidb-server", "--path", "127.0.0.1:2379"])
        .expect("a cluster node needs no --host");
    assert_eq!(wildcard.host, "0.0.0.0");
    let local_ip = tidb_util::misc::get_local_ip();
    assert_eq!(
        wildcard.advertise_address,
        if local_ip.is_empty() { "0.0.0.0" } else { &local_ip },
        "the wildcard host advertises the local IP"
    );

    let mut arguments = required();
    arguments.extend(["--advertise-address", "10.0.0.7"]);
    assert_eq!(
        tidb_server::parse_node_config(arguments).unwrap().advertise_address,
        "10.0.0.7"
    );

    let mut arguments = required();
    arguments.extend(["--host", "127.0.0.1"]);
    assert_eq!(
        tidb_server::parse_node_config(arguments).unwrap().advertise_address,
        "127.0.0.1",
        "an unset advertise address falls back to the bind host"
    );

    let mut arguments = required();
    arguments.extend(["--advertise-address", "10.0.0.7 10.0.0.9"]);
    let error = tidb_server::parse_node_config(arguments).unwrap_err();
    assert!(
        format!("{error:?}").contains("advertise-address"),
        "unexpected error: {error:?}"
    );
}

#[test]
fn every_store_uses_the_shared_session_without_table_descriptors() {
    for store in ["tikv", "unistore"] {
        let config = tidb_server::parse_node_config([
            "tidb-server",
            "--store",
            store,
            "--path",
            "127.0.0.1:2379",
        ])
        .expect("the storage engine must not select another SQL engine");
        assert_eq!(format!("{:?}", config.store_kind).to_lowercase(), store);
    }
}

#[test]
fn static_table_options_cannot_select_an_alternate_sql_engine() {
    for args in [
        vec!["--read-table", "test", "t", "42", "1", "id:1:clustered-pk"],
        vec!["--load-table", "test.t"],
        vec!["--read-table=test.t"],
        vec!["--load-table=test.t"],
        vec!["--max-topn-rows", "3"],
    ] {
        let mut command = vec![
            "tidb-server",
            "--path",
            "127.0.0.1:2379",
        ];
        command.extend(args);
        assert!(
            tidb_server::parse_node_config(command).is_err(),
            "schema must come from the shared catalog"
        );
    }
}

/// Go `Server.Run` returns the status listener's bind error
/// (`startStatusHTTP`) and `main` exits through `terror.MustNil`; the
/// embedded-store node must not keep serving SQL without its status port.
#[test]
fn unistore_node_exits_when_the_status_port_cannot_bind() {
    let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let status_port = occupied.local_addr().unwrap().port().to_string();
    let base = std::env::temp_dir().join(format!("tidb-server-status-bind-{}", std::process::id()));
    std::fs::create_dir_all(&base).unwrap();
    let file = ConfigFile::write("status_bind", &format!("tmp-storage-path = {base:?}\n"));
    let stderr_path = base.with_extension("stderr");
    let stderr = std::fs::File::create(&stderr_path).unwrap();
    // With no log file configured, Go's logger writes to stdout.
    let stdout_path = base.with_extension("stdout");
    let stdout = std::fs::File::create(&stdout_path).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_tidb-server"))
        // Its `tidb-slow.log`: a server that starts beside it removes one it
        // finds missing (Go `initFileLog`).
        .current_dir(&base)
        .args(["--store", "unistore", "--host", "127.0.0.1", "-P", "0", "--socket", ""])
        .args(["--status-host", "127.0.0.1", "--status", &status_port])
        .args(["--config", file.0.to_str().unwrap()])
        .args(crate::kernel_args())
        .stdout(stdout)
        .stderr(stderr)
        .spawn()
        .expect("start tidb-server");
    let deadline = std::time::Instant::now() + Duration::from_secs(180);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break Some(status);
        }
        if std::time::Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            break None;
        }
        tidb_goruntime::proc::sleep(Duration::from_millis(100));
    };
    let log = std::fs::read_to_string(&stderr_path).unwrap_or_default()
        + &std::fs::read_to_string(&stdout_path).unwrap_or_default();
    let _ = std::fs::remove_file(&stderr_path);
    let _ = std::fs::remove_file(&stdout_path);
    let _ = std::fs::remove_dir_all(&base);
    drop(occupied);
    let status = status.unwrap_or_else(|| panic!("the node kept running:\n{log}"));
    assert!(!status.success(), "{status:?}\n{log}");
    // Go `startStatusHTTP`'s "listen failed" line.
    assert!(log.contains("[\"listen failed\"]"), "{log}");
}

/// Go `Server.Run` under `force-init-stats`: the status port answers while the
/// statistics load, the SQL port only opens after them.
#[test]
fn the_sql_port_opens_after_the_startup_statistics() {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};

    const LOAD: &str = "github.com/pingcap/tidb/pkg/statistics/handle/beforeInitStatsLite";
    // Below the ports a kernel hands out (Linux from 32768, macOS from 49152):
    // such a port, freed for the server, can be anyone's next connection.
    let first = 24_000 + (std::process::id() % 4_000) as u16 * 2;
    let sql_port = (first..32_000)
        .step_by(2)
        .find(|port| [*port, port + 1].iter().all(|port| TcpListener::bind(("127.0.0.1", *port)).is_ok()))
        .expect("two free ports");
    let status_port = sql_port + 1;
    let base = std::env::temp_dir().join(format!("tidb-server-init-stats-{}", std::process::id()));
    let log_path = base.with_extension("log");
    let log = std::fs::File::create(&log_path).unwrap();
    std::fs::create_dir_all(&base).unwrap();
    let file = ConfigFile::write("init_stats", &format!("tmp-storage-path = {base:?}\n"));
    let mut child = Command::new(env!("CARGO_BIN_EXE_tidb-server"))
        .env("GO_FAILPOINTS", format!("{LOAD}=pause;github.com/pingcap/tidb/pkg/server/enableTestAPI=return"))
        // Its `tidb-slow.log`: a server that starts beside it removes one it
        // finds missing (Go `initFileLog`).
        .current_dir(&base)
        .args(["--store", "unistore", "--host", "127.0.0.1", "-P", &sql_port.to_string(), "--socket", ""])
        .args(["--status-host", "127.0.0.1", "--status", &status_port.to_string()])
        .args(["--config", file.0.to_str().unwrap()])
        .args(crate::kernel_args())
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .spawn()
        .expect("start tidb-server");
    let mut until = |what: &str, port: u16| {
        let deadline = std::time::Instant::now() + Duration::from_secs(180);
        while TcpStream::connect(("127.0.0.1", port)).is_err() {
            let exit = child.try_wait().unwrap();
            assert!(exit.is_none() && std::time::Instant::now() < deadline, "{what}; the server's exit: {exit:?}");
            tidb_goruntime::proc::sleep(Duration::from_millis(20));
        }
    };
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        until("the status port opens", status_port);
        // Long enough for a server that does not wait to open its port.
        tidb_goruntime::proc::sleep(Duration::from_millis(200));
        assert!(TcpStream::connect(("127.0.0.1", sql_port)).is_err(), "the SQL port opened before the statistics");
        let mut release = TcpStream::connect(("127.0.0.1", status_port)).unwrap();
        write!(release, "DELETE /fail/{LOAD} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").unwrap();
        let mut answer = String::new();
        release.read_to_string(&mut answer).unwrap();
        assert!(answer.starts_with("HTTP/1.1 204"), "{answer}");
        until("the SQL port opens", sql_port);
    }));
    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&base);
    let log = std::fs::read_to_string(&log_path).unwrap_or_default();
    let _ = std::fs::remove_file(&log_path);
    if let Err(panic) = result {
        eprintln!("the server's log:\n{log}");
        std::panic::resume_unwind(panic);
    }
}

#[test]
fn the_legacy_cluster_session_flag_is_no_go_flag() {
    let mut legacy = required();
    legacy.push("--cluster-session");
    assert!(tidb_server::parse_node_config(legacy).is_err());
}

/// Go `main`'s `collect-log` subcommand: `fset.Args()` after the flags name
/// the log to de-redact (`redact.DeRedactFile`) and its output, and the
/// process exits without starting a server; `-redact` replaces each marked
/// value with `?`.
#[test]
fn collect_log_de_redacts_a_log_file_and_exits() {
    let input = ConfigFile::write("collect_log_in", "a ‹b› c\n‹x››y›\n");
    let output = input.0.with_extension("out");
    for (flags, want) in [(vec![], "a b c\nx›y\n"), (vec!["-redact"], "a ? c\n?\n")] {
        let status = Command::new(env!("CARGO_BIN_EXE_tidb-server"))
            .args(flags)
            .args(["collect-log", input.0.to_str().unwrap(), output.to_str().unwrap()])
            .status()
            .expect("run tidb-server collect-log");
        assert!(status.success(), "{status:?}");
        assert_eq!(std::fs::read_to_string(&output).unwrap(), want);
    }
    let _ = std::fs::remove_file(&output);
}
