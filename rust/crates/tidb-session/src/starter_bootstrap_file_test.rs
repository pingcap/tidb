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

//! Go `pkg/session/starter_bootstrap_file_test.go`'s cases without a store;
//! the session and store cases are in the unistore cluster tests.

use super::*;
use tidb_config::config_tree::config::{get_global_config, store_global_config, update_global};

/// Restores the global config when dropped (Go `t.Cleanup(StoreGlobalConfig)`).
struct RestoreConfig(std::sync::Arc<tidb_config::config_tree::config::Config>);
impl Drop for RestoreConfig {
    fn drop(&mut self) {
        store_global_config(self.0.clone());
    }
}

/// Go `TestStarterBootstrapFileValidationAndRendering`.
#[test]
fn test_starter_bootstrap_file_validation_and_rendering() {
    let _restore = RestoreConfig(get_global_config());
    update_global(|conf| conf.keyspace_name = "ks'name".to_owned());

    let bootstrap_file = parse_starter_bootstrap_file(
        br#"{
		"version": 3,
		"bootstrap": ["INSERT INTO mysql.tidb VALUES ('starter_file_test', '<keyspace>.root', 'test')"],
		"upgrades": [
			{"version": 3, "sql": ["INSERT INTO mysql.tidb VALUES ('starter_file_v3', '<keyspace>.v3', 'test')"]},
			{"version": 2, "sql": []}
		]
	}"#,
    )
    .unwrap();
    assert_eq!(bootstrap_file.version, 3);
    assert_eq!(bootstrap_file.upgrades.len(), 2);
    assert_eq!(bootstrap_file.upgrades[0].version, 2);
    assert_eq!(bootstrap_file.upgrades[1].version, 3);
    assert_eq!(bootstrap_file.bootstrap_sql_blocks.len(), 1);
    assert_eq!(bootstrap_file.upgrades[1].sql_blocks.len(), 1);
    assert_eq!(
        render_starter_bootstrap_sql("SELECT '<keyspace>.root'"),
        r"SELECT 'ks\'name.root'"
    );
}

/// Go `TestStarterBootstrapFileValidationErrors`, plus Go's
/// single-object check.
#[test]
fn test_starter_bootstrap_file_validation_errors() {
    for (name, bootstrap_file, err) in [
        (
            "unknown field",
            r#"{"version": 1, "bootstrap": [], "extra": []}"#,
            r#"unknown field "extra""#,
        ),
        (
            "invalid version",
            r#"{"version": 0}"#,
            "bootstrap file version must be greater than 0",
        ),
        (
            "duplicate upgrade",
            r#"{"version": 2, "upgrades": [{"version": 2}, {"version": 2}]}"#,
            "duplicated upgrade version 2",
        ),
        (
            "upgrade past bootstrap file version",
            r#"{"version": 2, "upgrades": [{"version": 3}]}"#,
            "upgrades[0].version 3 is greater than bootstrap file version 2",
        ),
        (
            "unknown placeholder",
            r#"{"version": 1, "bootstrap": ["SELECT '<tenant>'"]}"#,
            r#"bootstrap[0] uses unsupported placeholder "<tenant>""#,
        ),
        (
            "empty sql block",
            r#"{"version": 1, "bootstrap": [" "]}"#,
            "bootstrap[0] must not be empty",
        ),
        (
            "second object",
            r#"{"version": 1} {"version": 2}"#,
            "bootstrap file must contain a single JSON object",
        ),
        (
            "upgrade version",
            r#"{"version": 2, "upgrades": [{"version": 0}]}"#,
            "upgrades[0].version must be greater than 0",
        ),
    ] {
        let error = parse_starter_bootstrap_file(bootstrap_file.as_bytes()).unwrap_err();
        assert!(error.contains(err), "{name}: {error}");
    }
}

/// Go `TestStarterBootstrapFileLoadNoopOutsideStarter`.
#[test]
fn test_starter_bootstrap_file_load_noop_outside_starter() {
    let origin_mode = tidb_config_deploymode::get();
    if tidb_config_kerneltype::is_next_gen() {
        tidb_config_deploymode::set(tidb_config_deploymode::Mode::Premium).unwrap();
    }
    let _restore = RestoreConfig(get_global_config());
    let dir = tempfile::tempdir().unwrap();
    let missing = dir
        .path()
        .join("missing.json")
        .to_string_lossy()
        .into_owned();
    update_global(|conf| conf.starter_params.bootstrap_file = missing);

    assert_eq!(load_starter_bootstrap_file().unwrap(), None);
    if tidb_config_kerneltype::is_next_gen() {
        tidb_config_deploymode::set(origin_mode).unwrap();
    }
}

/// Go `TestStarterBootstrapFileLoadInStarter`.
#[test]
fn test_starter_bootstrap_file_load_in_starter() {
    if tidb_config_kerneltype::is_classic() {
        // starter deploy mode is only available in nextgen
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("starter-bootstrap.json");
    std::fs::write(&path, br#"{"version": 1, "bootstrap": ["SELECT 1"]}"#).unwrap();

    let origin_mode = tidb_config_deploymode::get();
    let _restore = RestoreConfig(get_global_config());
    tidb_config_deploymode::set(tidb_config_deploymode::Mode::Starter).unwrap();
    let path = path.to_string_lossy().into_owned();
    update_global(|conf| conf.starter_params.bootstrap_file = path);

    let bootstrap_file = load_starter_bootstrap_file().unwrap().unwrap();
    assert_eq!(bootstrap_file.version, 1);
    assert_eq!(bootstrap_file.bootstrap_sql_blocks, ["SELECT 1"]);
    tidb_config_deploymode::set(origin_mode).unwrap();
}

/// Go `TestStarterPrivilegeResetMetadataState`.
#[test]
fn test_starter_privilege_reset_metadata_state() {
    let map = |pairs: &[(&str, &str)]| -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    };
    let markers = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    };
    let b = BRANCH_RESET_DONE_KEY;
    let r = RESTORE_RESET_DONE_KEY;
    for (name, config, pending_markers) in [
        ("ordinary keyspace", map(&[]), markers(&[])),
        (
            "restore pending",
            map(&[(r, "False")]),
            markers(&[(r, "False")]),
        ),
        ("restore complete", map(&[(r, "true")]), markers(&[])),
        (
            "branch pending",
            map(&[(b, "False")]),
            markers(&[(b, "False")]),
        ),
        ("branch complete", map(&[(b, "true")]), markers(&[])),
        (
            "branch complete and restore pending",
            map(&[(b, "true"), (r, "False")]),
            markers(&[(r, "False")]),
        ),
        (
            "branch and restore pending",
            map(&[(b, "False"), (r, "false")]),
            markers(&[(b, "False"), (r, "false")]),
        ),
    ] {
        let (state, pending) = parse_privilege_reset(&config).unwrap();
        assert_eq!(pending, !pending_markers.is_empty(), "{name}");
        assert_eq!(state.pending_markers, pending_markers, "{name}");
    }
    let error = parse_privilege_reset(&map(&[(r, "invalid")])).unwrap_err();
    assert!(
        error.contains("invalid starter privilege reset marker"),
        "{error}"
    );
}

/// Go `pendingUpgrades`: only the upgrades after the stored version, in
/// version order.
#[test]
fn test_starter_bootstrap_file_pending_upgrades() {
    let bootstrap_file = parse_starter_bootstrap_file(
        br#"{"version": 3, "upgrades": [{"version": 3}, {"version": 1}, {"version": 2}]}"#,
    )
    .unwrap();
    let versions = |stored| -> Vec<i64> {
        bootstrap_file
            .pending_upgrades(stored)
            .iter()
            .map(|upgrade| upgrade.version)
            .collect()
    };
    assert_eq!(versions(0), [1, 2, 3]);
    assert_eq!(versions(1), [2, 3]);
    assert_eq!(versions(3), Vec::<i64>::new());
}
