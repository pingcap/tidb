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

//! Go `pkg/session/bootstrap_test.go`'s upgrade cases: a bootstrapped store
//! is downgraded, then the next start upgrades it.

use super::*;
use crate::upgrade_def::CURRENT_BOOTSTRAP_VERSION;
use crate::upgrade_run::{finish_bootstrap, get_start_mode, must_get_store_bootstrap_version};

/// Go `RevertVersionAndVariables`' `m.FinishBootstrap(ver)`: the version in
/// meta.
fn set_store_bootstrap_version(stack: &UnistoreClusterStack, ver: i64) {
    crate::bootstrap::mutate_meta_in_new_txn(&stack.opener, tidb_kv::INTERNAL_TXN_BOOTSTRAP, true, |m| m.finish_bootstrap(ver))
        .unwrap();
}

fn server_version(session: &mut Session) -> Vec<Vec<String>> {
    displayed(rows(
        session,
        r#"SELECT VARIABLE_VALUE from mysql.TiDB where VARIABLE_NAME="tidb_server_version""#,
    ))
}

/// Go `RevertVersionAndVariables`.
fn revert_version_and_variables(session: &mut Session, ver: i64) {
    rows(
        session,
        &format!("update mysql.tidb set variable_value='{ver}' where variable_name='tidb_server_version'"),
    );
    if ver <= 195 {
        // for version <= version195, tidb_enable_dist_task should be disabled before upgrade
        rows(
            session,
            "update mysql.global_variables set variable_value='off' where variable_name='tidb_enable_dist_task'",
        );
    }
}

/// Go `BootstrapSession` over the downgraded store: the meta version picks
/// the upgrade mode, the upgrade runs on a new internal session, and
/// `finishBootstrap` stamps the meta version.
fn bootstrap_session(stack: &UnistoreClusterStack) {
    let store = &stack.opener;
    let ver = must_get_store_bootstrap_version(store).unwrap();
    assert_eq!(get_start_mode(ver), tidb_ddl::StartMode::Upgrade);
    crate::domain::cluster_session_node::run_upgrade(
        &stack.factory,
        store,
        &tidb_ddl_serverstate::MemSyncer::new(),
        crate::upgrade_run::init_mdl_for_bootstrap(store, tidb_ddl::StartMode::Upgrade).unwrap(),
    )
    .expect("the upgrade runs");
    finish_bootstrap(store).unwrap();
}

fn show_create_table(session: &mut Session, table: &str) -> String {
    displayed(rows(session, &format!("show create table mysql.{table}")))[0][1].clone()
}

#[test]
fn upgrade_from_version_zero_runs_every_upgrade_function_like_go() {
    // Go skips upgrades below version 250 on NextGen: "the schema version of
    // the first next-gen kernel release is 250" (bootstraptest2).
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let (stack, _users) = cop_backed_stack();
    let mut se = stack.factory.open_session(session_context(91)).expect("session opens");
    rows(&mut se, "USE mysql");

    // bootstrap with currentBootstrapVersion
    assert_eq!(server_version(&mut se), [[CURRENT_BOOTSTRAP_VERSION.to_string()]]);
    assert_eq!(
        must_get_store_bootstrap_version(&stack.opener).unwrap(),
        CURRENT_BOOTSTRAP_VERSION
    );

    // Do something to downgrade the store.
    // downgrade meta bootstrap version
    set_store_bootstrap_version(&stack, 1);
    rows(&mut se, r#"delete from mysql.TiDB where VARIABLE_NAME="tidb_server_version""#);
    rows(
        &mut se,
        "update mysql.global_variables set variable_value='off' where variable_name='tidb_enable_dist_task'",
    );
    rows(
        &mut se,
        r#"delete from mysql.global_variables where VARIABLE_NAME="tidb_distsql_scan_concurrency""#,
    );
    revert_version_and_variables(&mut se, 0);
    // Go's bootstrapped root has no password; `upgradeToVer12` hex-decodes
    // every non-empty pre-4.1 password, which a modern `*...` hash is not.
    rows(&mut se, "update mysql.user set authentication_string='' where user='root'");
    // Make sure the version is downgraded.
    assert!(server_version(&mut se).is_empty());
    let jobs_before = displayed(rows(&mut se, "admin show ddl jobs 1000")).len();

    // Create a new session then upgrade() will run automatically.
    bootstrap_session(&stack);

    let mut se2 = stack.factory.open_session(session_context(92)).expect("session opens");
    assert_eq!(server_version(&mut se2), [[CURRENT_BOOTSTRAP_VERSION.to_string()]]);
    assert_eq!(
        must_get_store_bootstrap_version(&stack.opener).unwrap(),
        CURRENT_BOOTSTRAP_VERSION
    );

    // Verify that 'new_collation_enabled' is false.
    assert_eq!(
        displayed(rows(
            &mut se2,
            "SELECT VARIABLE_VALUE from mysql.TiDB where VARIABLE_NAME='new_collation_enabled'",
        )),
        [["False"]]
    );
    // upgradeToVer2 put the deleted variable back with its default.
    assert_eq!(
        displayed(rows(
            &mut se2,
            "SELECT VARIABLE_VALUE from mysql.global_variables where VARIABLE_NAME='tidb_distsql_scan_concurrency'",
        )),
        [["15"]]
    );

    let jobs = displayed(rows(&mut se2, "admin show ddl jobs 1000"));
    assert!(jobs.len() > jobs_before, "the upgrade ran DDL jobs");
    for job in &jobs {
        // Should not use multi-schema change in bootstrap DDL because the job arguments may be changed.
        assert!(!job[3].contains("multi-schema"), "{job:?}");
    }

    // A store at the current version is not upgraded again.
    let jobs_after_first = jobs.len();
    crate::domain::cluster_session_node::run_upgrade(
        &stack.factory,
        &stack.opener,
        &tidb_ddl_serverstate::MemSyncer::new(),
        crate::upgrade_run::init_mdl_for_bootstrap(&stack.opener, tidb_ddl::StartMode::Upgrade).unwrap(),
    )
    .expect("the no-op upgrade runs");
    assert_eq!(displayed(rows(&mut se2, "admin show ddl jobs 1000")).len(), jobs_after_first);
}

#[test]
fn upgrade_to_ver252_widens_the_binding_timestamps_like_go() {
    let (stack, _users) = cop_backed_stack();
    let mut se_v250 = stack.factory.open_session(session_context(93)).expect("session opens");
    set_store_bootstrap_version(&stack, 250);
    revert_version_and_variables(&mut se_v250, 250);

    let create_tbl_sql = show_create_table(&mut se_v250, "bind_info");
    assert!(create_tbl_sql.contains("`create_time` timestamp(6)"), "{create_tbl_sql}");
    assert!(create_tbl_sql.contains("`update_time` timestamp(6)"), "{create_tbl_sql}");
    // revert it back to timestamp(3) for testing.
    rows(&mut se_v250, "set @@sql_mode = ''");
    rows(&mut se_v250, "alter table mysql.bind_info modify create_time timestamp(3)");
    rows(&mut se_v250, "alter table mysql.bind_info modify update_time timestamp(3)");
    let create_tbl_sql = show_create_table(&mut se_v250, "bind_info");
    assert!(create_tbl_sql.contains("`create_time` timestamp(3)"), "{create_tbl_sql}");
    assert!(create_tbl_sql.contains("`update_time` timestamp(3)"), "{create_tbl_sql}");

    // do upgrade to latest version
    bootstrap_session(&stack);
    let mut se_cur_ver = stack.factory.open_session(session_context(94)).expect("session opens");
    assert_eq!(server_version(&mut se_cur_ver), [[CURRENT_BOOTSTRAP_VERSION.to_string()]]);
    // check if the columns have been changed to timestamp(6)
    let create_tbl_sql = show_create_table(&mut se_cur_ver, "bind_info");
    assert!(create_tbl_sql.contains("`create_time` timestamp(6)"), "{create_tbl_sql}");
    assert!(create_tbl_sql.contains("`update_time` timestamp(6)"), "{create_tbl_sql}");
}

#[test]
fn upgrade_to_ver254_adds_the_runaway_watch_indexes_like_go() {
    let (stack, _users) = cop_backed_stack();
    let mut se_v253 = stack.factory.open_session(session_context(95)).expect("session opens");
    set_store_bootstrap_version(&stack, 253);
    revert_version_and_variables(&mut se_v253, 253);

    // Verify the indexes exist after bootstrap
    assert!(show_create_table(&mut se_v253, "tidb_runaway_watch").contains("idx_start_time"));
    assert!(show_create_table(&mut se_v253, "tidb_runaway_watch_done").contains("idx_done_time"));

    // Remove the indexes to simulate the old version
    rows(&mut se_v253, "ALTER TABLE mysql.tidb_runaway_watch DROP INDEX idx_start_time");
    rows(&mut se_v253, "ALTER TABLE mysql.tidb_runaway_watch_done DROP INDEX idx_done_time");
    assert!(!show_create_table(&mut se_v253, "tidb_runaway_watch").contains("idx_start_time"));
    assert!(!show_create_table(&mut se_v253, "tidb_runaway_watch_done").contains("idx_done_time"));

    // Upgrade to current version
    bootstrap_session(&stack);
    let mut se_cur_ver = stack.factory.open_session(session_context(96)).expect("session opens");
    assert_eq!(server_version(&mut se_cur_ver), [[CURRENT_BOOTSTRAP_VERSION.to_string()]]);

    // Verify the indexes have been created after upgrade
    assert!(show_create_table(&mut se_cur_ver, "tidb_runaway_watch").contains("idx_start_time"));
    assert!(show_create_table(&mut se_cur_ver, "tidb_runaway_watch_done").contains("idx_done_time"));
}

/// Go `checkBootstrapped`: the store is bootstrapped when `mysql.tidb`'s
/// `bootstrapped` row is `True`, read with the bootstrap session's own
/// statement -- a missing row or another value is not.
#[test]
fn check_bootstrapped_reads_the_flag_on_the_bootstrap_session() {
    let (stack, _users) = cop_backed_stack();
    let mut se = stack.factory.open_session(session_context(95)).expect("session opens");
    let check = || {
        crate::domain::cluster_session_node::check_bootstrapped(
            &stack.factory,
            &stack.opener,
            &tidb_ddl_serverstate::MemSyncer::new(),
        )
        .expect("the check runs")
    };
    assert!(check());

    rows(&mut se, "update mysql.tidb set variable_value='False' where variable_name='bootstrapped'");
    assert!(!check());

    rows(&mut se, "delete from mysql.tidb where variable_name='bootstrapped'");
    assert!(!check());

    rows(&mut se, "insert into mysql.tidb values ('bootstrapped', 'True', 'Bootstrap flag. Do not delete.')");
    assert!(check());
}

/// Go `initGlobalVarFromSystemDB`: a starting node takes, through
/// `loadCollationParameter`, the new-collation switch from `mysql.tidb`,
/// read on a separate domain's session (the system time zone beside it is
/// set once per process, Go's `sync.Once`) -- a store bootstrapped
/// with `new_collations_enabled_on_first_bootstrap = false` keeps the old
/// collations on every later start.
#[test]
fn init_global_var_from_system_db_loads_the_collation_switch() {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            tidb_datatype::set_new_collation_enabled_for_test(self.0);
        }
    }
    let _restore = Restore(tidb_datatype::new_collation_enabled());
    let (stack, _users) = cop_backed_stack();
    let mut se = stack.factory.open_session(session_context(94)).expect("session opens");
    rows(&mut se, "update mysql.tidb set variable_value='False' where variable_name='new_collation_enabled'");
    tidb_datatype::set_new_collation_enabled_for_test(true);

    crate::domain::real_tikv_node::init_global_var_from_system_db(&stack.opener).expect("the variables load");
    assert!(!tidb_datatype::new_collation_enabled());

    // Go `loadCollationParameter`: any other value reads as False.
    rows(&mut se, "update mysql.tidb set variable_value='maybe' where variable_name='new_collation_enabled'");
    tidb_datatype::set_new_collation_enabled_for_test(true);
    crate::domain::real_tikv_node::init_global_var_from_system_db(&stack.opener).expect("the variables load");
    assert!(!tidb_datatype::new_collation_enabled());

    rows(&mut se, "update mysql.tidb set variable_value='True' where variable_name='new_collation_enabled'");
    crate::domain::real_tikv_node::init_global_var_from_system_db(&stack.opener).expect("the variables load");
    assert!(tidb_datatype::new_collation_enabled());
}

/// Go `systemDBFilter`: the domain that reads the startup variables loads the
/// `mysql` schema, not the cluster's other schemas.
#[test]
fn the_startup_variables_domain_loads_the_system_schema_alone() {
    let (stack, _users) = cop_backed_stack();
    let mut se = stack.factory.open_session(session_context(94)).expect("session opens");
    rows(&mut se, "create table test.t (a int)");
    let pool = crate::ddl_session_pool::NodeDdlSessionPool::for_global_var_init(
        stack.opener.clone(),
        std::time::Duration::from_secs(10),
    )
    .expect("the domain starts");
    let domain = pool.store_domain().expect("the pool owns its domain");
    let loaded = domain.catalog.get_latest();
    assert!(loaded.table_info_by_name("mysql", "tidb").is_some());
    assert!(!loaded.schema_exists("test"));
    domain.close();
}

#[test]
fn upgrade_to_ver242_writes_the_cluster_id_like_go() {
    // Go skips upgrades below version 250 on NextGen: "the schema version of
    // the first next-gen kernel release is 250" (bootstraptest2).
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let (stack, _users) = cop_backed_stack();
    let mut se = stack.factory.open_session(session_context(97)).expect("session opens");
    let cluster_id = stack.opener.cluster_id().to_string();
    let cluster_id_rows = |session: &mut Session| {
        displayed(rows(session, "select VARIABLE_VALUE from mysql.tidb where VARIABLE_NAME='cluster_id'"))
    };
    assert_eq!(cluster_id_rows(&mut se), [[cluster_id.clone()]]);

    set_store_bootstrap_version(&stack, 241);
    revert_version_and_variables(&mut se, 241);
    rows(&mut se, "delete from mysql.tidb where VARIABLE_NAME='cluster_id'");
    assert!(cluster_id_rows(&mut se).is_empty());

    bootstrap_session(&stack);
    let mut se_cur_ver = stack.factory.open_session(session_context(98)).expect("session opens");
    assert_eq!(cluster_id_rows(&mut se_cur_ver), [[cluster_id]]);
}

/// Go's later `initGlobalVariableIfNotExists` upgrades backfill only absent
/// rows, keeping the old cluster's behavior; `upgradeToVer255` rewrites the
/// retired analyze version.
#[test]
fn upgrade_backfills_only_missing_global_variables_like_go() {
    let (stack, _users) = cop_backed_stack();
    let mut se = stack.factory.open_session(session_context(99)).expect("session opens");
    set_store_bootstrap_version(&stack, 254);
    revert_version_and_variables(&mut se, 254);
    for name in [
        "tidb_analyze_default_num_buckets",
        "tidb_default_string_match_selectivity",
        "tidb_ignore_inlist_plan_digest",
        "tidb_enable_no_backslash_escapes_in_like",
        "tidb_analyze_distsql_scan_concurrency",
    ] {
        rows(&mut se, &format!("delete from mysql.global_variables where VARIABLE_NAME='{name}'"));
    }
    // A user-set value survives the upgrade.
    rows(
        &mut se,
        "update mysql.global_variables set VARIABLE_VALUE='7' where VARIABLE_NAME='tidb_analyze_default_num_topn'",
    );
    rows(
        &mut se,
        "update mysql.global_variables set VARIABLE_VALUE='1' where VARIABLE_NAME='tidb_analyze_version'",
    );
    rows(
        &mut se,
        "update mysql.global_variables set VARIABLE_VALUE='9' where VARIABLE_NAME='tidb_distsql_scan_concurrency'",
    );

    bootstrap_session(&stack);
    let mut se_cur_ver = stack.factory.open_session(session_context(100)).expect("session opens");
    let value = |session: &mut Session, name: &str| {
        displayed(rows(
            session,
            &format!("select VARIABLE_VALUE from mysql.global_variables where VARIABLE_NAME='{name}'"),
        ))
    };
    assert_eq!(value(&mut se_cur_ver, "tidb_analyze_default_num_buckets"), [["256"]]);
    assert_eq!(value(&mut se_cur_ver, "tidb_analyze_default_num_topn"), [["7"]]);
    assert_eq!(value(&mut se_cur_ver, "tidb_default_string_match_selectivity"), [["0.8"]]);
    assert_eq!(value(&mut se_cur_ver, "tidb_ignore_inlist_plan_digest"), [["OFF"]]);
    assert_eq!(value(&mut se_cur_ver, "tidb_enable_no_backslash_escapes_in_like"), [["OFF"]]);
    assert_eq!(value(&mut se_cur_ver, "tidb_analyze_distsql_scan_concurrency"), [["9"]]);
    assert_eq!(value(&mut se_cur_ver, "tidb_analyze_version"), [["2"]]);
}

/// Go `BootstrapSession`: the upgrade's own statements run under
/// `kv.InternalTxnBootstrap`.
#[test]
fn the_upgrade_runs_under_the_bootstrap_request_source() {
    let (stack, _users) = cop_backed_stack();
    let mut se_v250 = stack.factory.open_session(session_context(95)).expect("session opens");
    set_store_bootstrap_version(&stack, 250);
    revert_version_and_variables(&mut se_v250, 250);
    let sources: Arc<tidb_goruntime::sync::Mutex<Vec<String>>> = Arc::default();
    let recorded = Arc::clone(&sources);
    stack.rpc.set_send_hook(Some(Arc::new(move |request| {
        use tikv_client::proto::kvrpcpb;
        if let Some(request) = request.as_any().downcast_ref::<kvrpcpb::PrewriteRequest>() {
            recorded
                .lock()
                .unwrap()
                .push(request.context.as_ref().map(|context| context.request_source.clone()).unwrap_or_default());
        }
    })));
    bootstrap_session(&stack);
    stack.rpc.set_send_hook(None);
    let sources = sources.lock().unwrap().clone();
    assert!(sources.contains(&"internal_others".to_owned()), "{sources:?}");
    assert!(!sources.iter().any(|source| source == "unknown"), "{sources:?}");
}

/// Go `TestInitLegacyECDSASessionToken` (`pkg/session/session_test.go`): a
/// fresh bootstrap commits the one-way legacy ECDSA session-token gate and
/// publishes it, a failed commit or read publishes nothing, and loading it
/// again never undoes an observed transition.
#[test]
fn test_init_legacy_ecdsa_session_token() {
    let original = tidb_vardef::is_legacy_ecdsa_session_token_disabled();
    // fresh bootstrap
    if tidb_config_kerneltype::is_classic() {
        tidb_vardef::set_legacy_ecdsa_session_token_disabled(false);
    }
    let (stack, _users) = cop_backed_stack();
    assert!(tidb_vardef::is_legacy_ecdsa_session_token_disabled());
    let mut disabled = false;
    tidb_kv::run_in_new_txn(
        &tidb_kv::with_internal_source_type(&tidb_gocontext::Context::background(), tidb_kv::INTERNAL_TXN_BOOTSTRAP),
        &stack.opener,
        false,
        |_, txn| {
            disabled = tidb_meta::transaction::Mutator::new(tidb_meta::transaction::KvTransaction::new(txn)).get_legacy_ecdsa_session_token_disabled()?;
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(disabled, tidb_config_kerneltype::is_classic());

    if tidb_config_kerneltype::is_classic() {
        use crate::bootstrap::init_legacy_ecdsa_session_token;
        use tidb_vardef::is_legacy_ecdsa_session_token_disabled;
        let (_pd, store) = tidb_ddl::embedded_store::in_process_write_stack().unwrap();
        tidb_vardef::set_legacy_ecdsa_session_token_disabled(false);
        // Existing clusters without the metadata key retain upgrade compatibility.
        init_legacy_ecdsa_session_token(&store, false).unwrap();
        assert!(!is_legacy_ecdsa_session_token_disabled());

        let injected = "legacy session token metadata failure";
        let error = || Some(tidb_terror::TerrorError::compatible(tidb_terror::TerrorCode::new(1105), injected));
        let cfg = tidb_kv::InjectionConfig::default();
        let failing_store = tidb_kv::new_injected_store(store.clone(), &cfg);
        cfg.set_commit_error(error());
        let failed = init_legacy_ecdsa_session_token(&failing_store, true).unwrap_err();
        assert!(failed.contains(injected), "{failed}");
        assert!(!is_legacy_ecdsa_session_token_disabled());
        init_legacy_ecdsa_session_token(&store, false).unwrap();
        assert!(!is_legacy_ecdsa_session_token_disabled());

        cfg.set_commit_error(None);
        cfg.set_get_error(error());
        let failed = init_legacy_ecdsa_session_token(&failing_store, false).unwrap_err();
        assert!(failed.contains(injected), "{failed}");
        assert!(!is_legacy_ecdsa_session_token_disabled());

        // Fresh bootstrap commits the transition before publishing it in memory.
        cfg.set_get_error(None);
        init_legacy_ecdsa_session_token(&failing_store, true).unwrap();
        assert!(is_legacy_ecdsa_session_token_disabled());
        tidb_vardef::set_legacy_ecdsa_session_token_disabled(false);
        init_legacy_ecdsa_session_token(&store, false).unwrap();
        assert!(is_legacy_ecdsa_session_token_disabled());
        init_legacy_ecdsa_session_token(&store, true).unwrap();

        // A missing flag from another store must never undo an observed transition.
        let (_pd, empty_store) = tidb_ddl::embedded_store::in_process_write_stack().unwrap();
        init_legacy_ecdsa_session_token(&empty_store, false).unwrap();
        assert!(is_legacy_ecdsa_session_token_disabled());
    }
    tidb_vardef::set_legacy_ecdsa_session_token_disabled(original);
}

/// Go `TestMustGetStoreBootstrapVersionRetriesTransaction`: the read runs in
/// a retryable internal transaction, so one retryable commit failure
/// (`mockCommitErrorInNewTxn`) is retried rather than fatal.
#[test]
fn must_get_store_bootstrap_version_retries_transaction() {
    let (stack, _users) = cop_backed_stack();
    set_store_bootstrap_version(&stack, CURRENT_BOOTSTRAP_VERSION);

    let _retry_once =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/kv/mockCommitErrorInNewTxn", r#"return("retry_once")"#);
    assert_eq!(must_get_store_bootstrap_version(&stack.opener).unwrap(), CURRENT_BOOTSTRAP_VERSION);
}

/// Go `TestUpgradeVersion284EnableTxnFile`
/// (`pkg/session/test/bootstraptest/bootstrap_upgrade_test.go`): on the
/// next-gen kernel the upgrade from 283 turns a persisted legacy
/// `tidb_disable_txn_file` into the inverse `tidb_enable_txn_file` inside one
/// pessimistic transaction, rolled back on error; on the classic kernel both
/// rows stay as they were. Go's callbacks read the session's `InTxn` and
/// query through an observer kit; the Rust call sites carry no session, so
/// each callback records only that its site was reached.
#[test]
fn test_upgrade_version284_enable_txn_file() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    struct Case {
        name: &'static str,
        legacy_value: &'static str,
        new_value: &'static str,
        expected_value: &'static str,
        rollback: bool,
    }
    let tests = [
        Case { name: "legacy ON", legacy_value: "ON", new_value: "ON", expected_value: "OFF", rollback: false },
        Case { name: "legacy OFF", legacy_value: "OFF", new_value: "OFF", expected_value: "ON", rollback: false },
        Case { name: "target absent", legacy_value: "ON", new_value: "", expected_value: "OFF", rollback: false },
        Case { name: "legacy absent", legacy_value: "", new_value: "ON", expected_value: "ON", rollback: false },
        Case { name: "rollback on error", legacy_value: "ON", new_value: "ON", expected_value: "ON", rollback: true },
    ];
    let next_gen = tidb_config_kerneltype::is_next_gen();
    for (i, tt) in tests.iter().enumerate() {
        let (stack, _users) = cop_backed_stack();
        // The upgrade must start from 283 (= version284 - 1) so that the
        // ver284 step under test actually runs.
        const UPGRADE_FROM_VERSION: i64 = 283;
        let flag = || Arc::new(AtomicBool::new(false));
        let (committed, read, replaced, rolled_back) = (flag(), flag(), flag(), flag());
        let on = |path: &str, fired: &Arc<AtomicBool>| {
            let fired = Arc::clone(fired);
            tidb_failpoint::enable_call_for_test(&format!("github.com/pingcap/tidb/pkg/session/{path}"), move |_| {
                fired.store(true, Ordering::SeqCst);
            })
        };
        let _commit = on("afterUpgradeToVer284Commit", &committed);
        let _read = on("afterUpgradeToVer284Read", &read);
        let _replace = on("afterUpgradeToVer284Replace", &replaced);
        let _rollback = on("afterUpgradeToVer284Rollback", &rolled_back);
        let _error = (next_gen && tt.rollback).then(|| {
            tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/session/mockUpgradeToVer284Error", "return()")
        });

        let mut se = stack.factory.open_session(session_context(110 + i as u64 * 2)).expect("session opens");
        set_store_bootstrap_version(&stack, UPGRADE_FROM_VERSION);
        revert_version_and_variables(&mut se, UPGRADE_FROM_VERSION);
        for (name, value) in [("tidb_disable_txn_file", tt.legacy_value), ("tidb_enable_txn_file", tt.new_value)] {
            if value.is_empty() {
                rows(&mut se, &format!("DELETE FROM mysql.global_variables WHERE variable_name='{name}'"));
            } else {
                rows(&mut se, &format!("REPLACE INTO mysql.global_variables VALUES ('{name}', '{value}')"));
            }
        }

        if next_gen && tt.rollback {
            let store = &stack.opener;
            let error = crate::domain::cluster_session_node::run_upgrade(
                &stack.factory,
                store,
                &tidb_ddl_serverstate::MemSyncer::new(),
                crate::upgrade_run::init_mdl_for_bootstrap(store, tidb_ddl::StartMode::Upgrade).unwrap(),
            )
            .expect_err("the failed ver284 step stops the upgrade");
            assert!(format!("{error:?}").contains("upgradeToVer284 error"), "{}: {error:?}", tt.name);
        } else {
            bootstrap_session(&stack);
        }

        let mut tk = stack.factory.open_session(session_context(111 + i as u64 * 2)).expect("session opens");
        let mut expected_rows = vec![vec!["tidb_enable_txn_file".to_owned(), tt.expected_value.to_owned()]];
        if next_gen && !tt.legacy_value.is_empty() {
            expected_rows.insert(0, vec!["tidb_disable_txn_file".to_owned(), tt.legacy_value.to_owned()]);
        } else if !next_gen {
            expected_rows = [("tidb_disable_txn_file", tt.legacy_value), ("tidb_enable_txn_file", tt.new_value)]
                .into_iter()
                .filter(|(_, value)| !value.is_empty())
                .map(|(name, value)| vec![name.to_owned(), value.to_owned()])
                .collect();
        }
        assert_eq!(
            displayed(rows(
                &mut tk,
                "SELECT variable_name, variable_value FROM mysql.global_variables WHERE variable_name IN ('tidb_disable_txn_file', 'tidb_enable_txn_file') ORDER BY variable_name",
            )),
            expected_rows,
            "{}",
            tt.name
        );
        if next_gen {
            assert!(read.load(Ordering::SeqCst), "{}", tt.name);
            if tt.rollback {
                assert!(rolled_back.load(Ordering::SeqCst), "{}", tt.name);
                assert!(!committed.load(Ordering::SeqCst), "{}", tt.name);
            } else {
                assert!(committed.load(Ordering::SeqCst), "{}", tt.name);
            }
            if !tt.legacy_value.is_empty() {
                assert!(replaced.load(Ordering::SeqCst), "{}", tt.name);
            }
        } else {
            for fired in [&committed, &read, &replaced, &rolled_back] {
                assert!(!fired.load(Ordering::SeqCst), "{}: classic runs no ver284 step", tt.name);
            }
        }
    }
}

/// Go `checkMaterializedViewBootstrapSchema`
/// (`pkg/session/test/bootstraptest/boot_test.go`).
fn check_materialized_view_bootstrap_schema(session: &mut Session) {
    let tables = [
        "tidb_mview_refresh_info",
        "tidb_mlog_purge_info",
        "tidb_mview_refresh_hist",
        "tidb_mview_refresh_alert",
        "tidb_mlog_purge_hist",
    ];
    for table_name in tables {
        assert_eq!(
            displayed(rows(
                session,
                &format!("SELECT table_name FROM information_schema.tables WHERE table_schema='mysql' AND table_name='{table_name}'"),
            )),
            [[table_name]]
        );
    }
    let column_names: [(&str, &[&str]); 5] = [
        ("tidb_mview_refresh_info", &["MVIEW_ID", "LAST_SUCCESS_READ_TSO", "LAST_SUCCESS_REFRESH_END_UNIX_SECONDS", "NEXT_REFRESH_UNIX_SECONDS"]),
        ("tidb_mlog_purge_info", &["MLOG_ID", "NEXT_PURGE_UNIX_SECONDS", "LAST_PURGED_TSO"]),
        (
            "tidb_mview_refresh_hist",
            &[
                "REFRESH_JOB_ID", "MVIEW_ID", "MVIEW_SCHEMA", "MVIEW_NAME", "REFRESH_METHOD",
                "REFRESH_START_TIME", "REFRESH_END_TIME", "REFRESH_DURATION_SEC", "REFRESH_SCHEDULE_DURATION_SEC",
                "REFRESH_STATUS", "REFRESH_ROWS", "REFRESH_READ_TSO", "REFRESH_COMMIT_TSO", "REFRESH_FAILED_REASON",
                "CANCEL_REQUEST_TIME", "CANCEL_REQUESTED_BY", "LAST_HEARTBEAT_TIME",
            ],
        ),
        ("tidb_mview_refresh_alert", &["MVIEW_ID", "MVIEW_SCHEMA", "MVIEW_NAME", "ALERT_LEVEL", "REFRESH_FAILED", "LAST_SUCCESS_SNAPSHOT_TIME", "UPDATE_TIME"]),
        (
            "tidb_mlog_purge_hist",
            &[
                "PURGE_JOB_ID", "MLOG_ID", "BASE_TABLE_SCHEMA", "BASE_TABLE_NAME", "PURGE_METHOD",
                "PURGE_START_TIME", "PURGE_END_TIME", "PURGE_DURATION_SEC", "PURGE_ROWS", "PURGE_STATUS",
                "PURGE_CUTOFF_TSO", "PURGE_FAILED_REASON", "CANCEL_REQUEST_TIME", "CANCEL_REQUESTED_BY", "LAST_HEARTBEAT_TIME",
            ],
        ),
    ];
    for (table, cols) in column_names {
        let got = displayed(rows(
            session,
            &format!("SELECT column_name FROM information_schema.columns WHERE table_schema='mysql' AND table_name='{table}' ORDER BY ordinal_position"),
        ));
        assert_eq!(got, cols.iter().map(|col| vec![(*col).to_owned()]).collect::<Vec<_>>(), "{table}");
    }
    let index_names: [(&str, &[&str]); 5] = [
        ("tidb_mview_refresh_info", &["PRIMARY"]),
        ("tidb_mlog_purge_info", &["PRIMARY"]),
        (
            "tidb_mview_refresh_hist",
            &[
                "PRIMARY", "idx_mview_name_commit_tso", "idx_mview_name_start_time", "idx_mview_start_time",
                "idx_mview_status_start_time", "idx_refresh_duration_sec", "idx_refresh_schedule_duration_sec",
                "idx_refresh_start_time", "idx_refresh_status_start_time",
            ],
        ),
        ("tidb_mview_refresh_alert", &["PRIMARY"]),
        (
            "tidb_mlog_purge_hist",
            &[
                "PRIMARY", "idx_mlog_start_time", "idx_mlog_status_start_time", "idx_purge_duration_sec",
                "idx_purge_start_time", "idx_purge_status_start_time", "idx_table_name_start_time",
            ],
        ),
    ];
    for (table, indexes) in index_names {
        let got = displayed(rows(
            session,
            &format!("SELECT DISTINCT index_name FROM information_schema.statistics WHERE table_schema='mysql' AND table_name='{table}' ORDER BY index_name"),
        ));
        assert_eq!(got, indexes.iter().map(|index| vec![(*index).to_owned()]).collect::<Vec<_>>(), "{table}");
    }
}

/// Go `TestUpgradeMaterializedViewBootstrap`
/// (`pkg/session/test/bootstraptest/bootstrap_upgrade_test.go`): from 315
/// the upgrade recreates every materialized-view table (ver316, ver321), from
/// 320 the fast refresh source table (ver321).
#[test]
fn test_upgrade_materialized_view_bootstrap() {
    if tidb_config_kerneltype::is_next_gen() {
        // There is no upgrade in the first release of the next-gen kernel.
        return;
    }
    for (i, previous_version) in [315_i64, 320].into_iter().enumerate() {
        let (stack, _users) = cop_backed_stack();
        let mut se = stack.factory.open_session(session_context(130 + i as u64 * 2)).expect("session opens");
        let mut tables = vec!["tidb_mview_fast_refresh_source_info"];
        if previous_version < 316 {
            tables.extend([
                "tidb_mview_refresh_info",
                "tidb_mlog_purge_info",
                "tidb_mview_refresh_hist",
                "tidb_mview_refresh_alert",
                "tidb_mlog_purge_hist",
            ]);
        }
        for table_name in tables {
            rows(&mut se, &format!("DROP TABLE mysql.{table_name}"));
        }
        set_store_bootstrap_version(&stack, previous_version);
        revert_version_and_variables(&mut se, previous_version);
        assert_eq!(server_version(&mut se), [[previous_version.to_string()]]);

        bootstrap_session(&stack);
        let mut tk = stack.factory.open_session(session_context(131 + i as u64 * 2)).expect("session opens");
        assert_eq!(server_version(&mut tk), [[CURRENT_BOOTSTRAP_VERSION.to_string()]]);
        check_materialized_view_bootstrap_schema(&mut tk);
        assert!(
            rows(&mut tk, "SELECT MVIEW_ID, MLOG_ID FROM mysql.tidb_mview_fast_refresh_source_info").is_empty(),
            "from {previous_version}"
        );
    }
}

/// Go `checkOperateViewPrivilegeBootstrapSchema`
/// (`pkg/session/test/bootstraptest/boot_test.go`).
fn check_operate_view_privilege_bootstrap_schema(session: &mut Session) {
    for table in ["user", "db"] {
        assert_eq!(
            displayed(rows(
                session,
                &format!("SELECT column_name FROM information_schema.columns WHERE table_schema='mysql' AND table_name='{table}' AND column_name='Operate_view_priv'"),
            )),
            [["Operate_view_priv"]],
            "{table}"
        );
    }
    assert_eq!(
        displayed(rows(
            session,
            "SELECT LOCATE('Operate View', column_type) > 0 FROM information_schema.columns WHERE table_schema='mysql' AND table_name='tables_priv' AND column_name='Table_priv'",
        )),
        [["1"]]
    );
    assert_eq!(
        displayed(rows(session, "SELECT Operate_view_priv FROM mysql.user WHERE User='root' AND Host='%'")),
        [["Y"]]
    );
}

/// Go `TestUpgradeVersion317OperateViewPrivilege`
/// (`pkg/session/test/bootstraptest/bootstrap_upgrade_test.go`).
#[test]
fn test_upgrade_version317_operate_view_privilege() {
    if tidb_config_kerneltype::is_next_gen() {
        // There is no upgrade in the first release of the next-gen kernel.
        return;
    }
    let (stack, _users) = cop_backed_stack();
    let mut se = stack.factory.open_session(session_context(136)).expect("session opens");
    rows(&mut se, "ALTER TABLE mysql.user DROP COLUMN Operate_view_priv");
    rows(&mut se, "ALTER TABLE mysql.db DROP COLUMN Operate_view_priv");
    rows(
        &mut se,
        "ALTER TABLE mysql.tables_priv MODIFY COLUMN Table_priv SET('Select','Insert','Update','Delete','Create','Drop','Grant','Index','Alter','Create View','Show View','Trigger','References')",
    );
    set_store_bootstrap_version(&stack, 317 - 1);
    revert_version_and_variables(&mut se, 317 - 1);

    bootstrap_session(&stack);
    let mut tk = stack.factory.open_session(session_context(137)).expect("session opens");
    assert_eq!(server_version(&mut tk), [[CURRENT_BOOTSTRAP_VERSION.to_string()]]);
    check_operate_view_privilege_bootstrap_schema(&mut tk);
}

/// Go `TestAdaptiveLimitScanClusterDefaults`: a new cluster turns the
/// features on; an upgraded one keeps them off, and keeps a stored value.
#[test]
fn test_adaptive_limit_scan_cluster_defaults() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    const VARIABLES: [&str; 3] = [
        "tidb_enable_adaptive_limit_scan",
        "tidb_analyze_sampled_ndv_threshold",
        "tidb_enable_dist_task_auto_analyze",
    ];
    let (stack, _users) = cop_backed_stack();
    let check = |connection: u64, want: [[&str; 2]; 3]| {
        let mut se = stack.factory.open_session(session_context(connection)).expect("session opens");
        for (name, want) in VARIABLES.into_iter().zip(want) {
            let sql = format!(
                "select variable_value, @@global.{name} from mysql.global_variables where variable_name = '{name}'"
            );
            assert_eq!(displayed(rows(&mut se, &sql)), [want], "{name}");
        }
        assert_eq!(displayed(rows(&mut se, "select @@session.tidb_enable_adaptive_limit_scan")), [[want[0][1]]]);
        se
    };
    let upgrade_from_316 = |se: &mut Session| {
        set_store_bootstrap_version(&stack, 316);
        revert_version_and_variables(se, 316);
        bootstrap_session(&stack);
        // Go's `BootstrapSession` answers a new domain, which loads the variables.
        stack.factory.global_vars().rebuild_sys_var_cache().expect("the variables load");
    };
    // Initial bootstrap uses the new-cluster policy.
    let new_cluster = [["ON", "1"], ["100000000", "100000000"], ["ON", "1"]];
    let mut se = check(101, new_cluster);
    // The upgrade backfill must preserve an existing value.
    upgrade_from_316(&mut se);
    let mut se = check(102, new_cluster);

    // Simulate an existing cluster before the version317 backfill. It has no
    // ndv_rate column yet, and its saved options must not gain a rate.
    rows(&mut se, "alter table mysql.analyze_options drop column ndv_rate");
    rows(&mut se, "insert into mysql.analyze_options (table_id) values (1)");
    for name in VARIABLES {
        rows(&mut se, &format!("delete from mysql.global_variables where variable_name = '{name}'"));
    }
    upgrade_from_316(&mut se);
    let mut se = check(103, [["OFF", "0"], ["0", "0"], ["OFF", "0"]]);
    assert_eq!(displayed(rows(&mut se, "select ndv_rate from mysql.analyze_options where table_id = 1")), [["-1"]]);
}

/// Go `TestCloudStorageAllowedEndpointsClusterDefaults`: a cluster upgraded
/// without the setting keeps access to every endpoint, unless it is NextGen or
/// runs SEM; a set value stays.
#[test]
fn cloud_storage_allowed_endpoints_cluster_defaults() {
    struct SemOff;
    impl Drop for SemOff {
        fn drop(&mut self) {
            tidb_sem::disable();
        }
    }
    const NAME: &str = "tidb_cloud_storage_allowed_endpoints";
    let missing = format!("delete from mysql.global_variables where variable_name='{NAME}'");
    let every = (!tidb_config_kerneltype::is_next_gen()).then_some("*");
    for (setup, sem, want) in [
        (missing.clone(), false, every),
        (missing, true, None),
        (format!("set global {NAME} = ''"), false, Some("")),
        (format!("set global {NAME} = '*.example.com'"), false, Some("*.example.com")),
    ] {
        let (stack, _users) = cop_backed_stack();
        let mut se = stack.factory.open_session(session_context(97)).expect("session opens");
        let stored = |se: &mut Session| {
            displayed(rows(se, &format!("select variable_value from mysql.global_variables where variable_name='{NAME}'")))
        };
        assert_eq!(stored(&mut se), [[""]]);
        rows(&mut se, &setup);
        revert_version_and_variables(&mut se, 323);
        set_store_bootstrap_version(&stack, 323);
        let off = sem.then(|| {
            tidb_sem::enable();
            SemOff
        });
        bootstrap_session(&stack);
        drop(off);
        let mut se = stack.factory.open_session(session_context(98)).expect("session opens");
        assert_eq!(stored(&mut se), want.map(|value| vec![value.to_owned()]).into_iter().collect::<Vec<_>>(), "{setup}");
    }
}
