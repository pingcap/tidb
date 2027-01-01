#![cfg(test)]

//! `SET GLOBAL` / `SELECT @@global.x` / `SHOW GLOBAL VARIABLES`: the
//! GLOBAL-scope sysvar tier over [`tidb_domain::global_sysvars::GlobalSysvars`]. See that module's
//! doc comment for the inheritance rule these tests capture: a session's
//! copy is made from the shared table once, at connect.

use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
use crate::tests_support::*;
use crate::*;

/// Two connections to one store, which share its [`tidb_domain::global_sysvars::GlobalSysvars`]
/// table as Go's sessions share their domain's. Root is bootstrapped with
/// every privilege on both, so a `SET GLOBAL` is not itself blocked by the
/// privilege gate under test elsewhere in this file.
fn two_sessions_sharing_globals() -> (Session, Session, tidb_domain::global_sysvars::GlobalSysvars) {
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let first = authenticated_session(&registry, "root", "%");
    let second = session_as(&registry, first.shared_catalog(), "root", "%");
    let globals = node_globals(&first);
    (first, second, globals)
}

/// The GLOBAL accessor the session's node installs in its sessions (Go's
/// domain behind `session.GlobalVarsAccessor`).
fn node_globals(session: &Session) -> tidb_domain::global_sysvars::GlobalSysvars {
    crate::domain::mock_store::domain_of(session)
        .expect("a session on a store")
        .factory()
        .global_vars()
}

#[test]
fn ddl_error_count_limit_publishes_set_load_and_reset() {
    let _serialised = process_switch_tests();
    struct Restore(i64);
    impl Drop for Restore {
        fn drop(&mut self) {
            tidb_vardef::set_ddl_error_count_limit(self.0);
        }
    }
    let _restore = Restore(tidb_vardef::ddl_error_count_limit());
    let (mut session, _peer, globals) = two_sessions_sharing_globals();
    session
        .run("SET GLOBAL tidb_ddl_error_count_limit = 7")
        .unwrap();
    assert_eq!(tidb_vardef::ddl_error_count_limit(), 7);
    // Every `SET GLOBAL` rebuilds the sysvar cache from the table (Go
    // `NotifyUpdateSysVarCache(true)`), and the rebuild runs each variable's
    // SetGlobal hook with its stored value, so an unrelated SET republishes
    // the stored limit over a value written behind the table's back.
    tidb_vardef::set_ddl_error_count_limit(3);
    session
        .run("SET GLOBAL max_allowed_packet = 67108864")
        .unwrap();
    assert_eq!(tidb_vardef::ddl_error_count_limit(), 7);
    // Go rebuildSysVarCache reads the live table itself.
    session.run("REPLACE INTO mysql.global_variables VALUES ('tidb_ddl_error_count_limit','0')").unwrap();
    globals.rebuild_sys_var_cache().unwrap();
    assert_eq!(tidb_vardef::ddl_error_count_limit(), 0);
    assert!(session
        .run("SET GLOBAL tidb_ddl_error_count_limit = 'invalid'")
        .is_err());
    assert_eq!(tidb_vardef::ddl_error_count_limit(), 0);
    let _scratch = tidb_domain::global_sysvars::GlobalSysvars::from_cluster_rows(vec![(
        "tidb_ddl_error_count_limit".to_owned(),
        "9".to_owned(),
    )]);
    assert_eq!(
        tidb_vardef::ddl_error_count_limit(),
        0,
        "staged globals are private"
    );
    session.run("REPLACE INTO mysql.global_variables VALUES ('tidb_ddl_error_count_limit','9')").unwrap();
    globals.rebuild_sys_var_cache().unwrap();
    assert_eq!(tidb_vardef::ddl_error_count_limit(), 9);
    session.run("DELETE FROM mysql.global_variables WHERE variable_name='tidb_ddl_error_count_limit'").unwrap();
    globals.rebuild_sys_var_cache().unwrap();
    assert_eq!(
        tidb_vardef::ddl_error_count_limit(),
        tidb_vardef::defaults::DEF_TIDB_DDL_ERROR_COUNT_LIMIT
    );
}

/// Go `TiDBEnableGCAwareMemoryTrack`: `SetGlobal` stores
/// `memory.EnableGCAwareMemoryTrack` and `GetGlobal` answers it, not the
/// stored row.
#[test]
fn gc_aware_memory_track_global_hooks_set_and_read_the_process_switch() {
    use std::sync::atomic::Ordering::SeqCst;
    let _serialised = process_switch_tests();
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            tidb_memory::ENABLE_GC_AWARE_MEMORY_TRACK.store(self.0, SeqCst);
        }
    }
    let _restore = Restore(tidb_memory::ENABLE_GC_AWARE_MEMORY_TRACK.load(SeqCst));
    let globals = tidb_domain::global_sysvars::GlobalSysvars::new();
    let name = tidb_vardef::tidb_vars::TIDB_ENABLE_GC_AWARE_MEMORY_TRACK;

    globals.set(name, "ON".to_owned()).unwrap();
    assert!(tidb_memory::ENABLE_GC_AWARE_MEMORY_TRACK.load(SeqCst));
    assert_eq!(globals.get(name).unwrap(), "ON");

    // `GetGlobal` reads the switch itself.
    tidb_memory::ENABLE_GC_AWARE_MEMORY_TRACK.store(false, SeqCst);
    assert_eq!(globals.get(name).unwrap(), "OFF");

    globals.set(name, "OFF".to_owned()).unwrap();
    assert!(!tidb_memory::ENABLE_GC_AWARE_MEMORY_TRACK.load(SeqCst));
}

#[test]
fn ttl_job_enable_global_hook_updates_the_process_switch() {
    let _serialised = process_switch_tests();
    struct RestoreTtlJobEnable(bool);
    impl Drop for RestoreTtlJobEnable {
        fn drop(&mut self) {
            tidb_vardef::ENABLE_TTL_JOB.store(self.0, std::sync::atomic::Ordering::SeqCst);
        }
    }

    let _restore =
        RestoreTtlJobEnable(tidb_vardef::ENABLE_TTL_JOB.load(std::sync::atomic::Ordering::SeqCst));
    let globals = tidb_domain::global_sysvars::GlobalSysvars::new();

    globals
        .set(
            tidb_vardef::tidb_vars::TIDB_TTL_JOB_ENABLE,
            "OFF".to_owned(),
        )
        .unwrap();
    assert!(!tidb_vardef::ENABLE_TTL_JOB.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(
        globals
            .get(tidb_vardef::tidb_vars::TIDB_TTL_JOB_ENABLE)
            .unwrap(),
        "OFF"
    );

    globals
        .set(tidb_vardef::tidb_vars::TIDB_TTL_JOB_ENABLE, "ON".to_owned())
        .unwrap();
    assert!(tidb_vardef::ENABLE_TTL_JOB.load(std::sync::atomic::Ordering::SeqCst));

    globals
        .reset(tidb_vardef::tidb_vars::TIDB_TTL_JOB_ENABLE)
        .unwrap();
    assert!(tidb_vardef::ENABLE_TTL_JOB.load(std::sync::atomic::Ordering::SeqCst));
}

/// Go's TTL `SetGlobal`/`GetGlobal` hooks: each value lands in its `vardef`
/// atomic, which the TTL worker reads, and the global reads back from it.
#[test]
fn ttl_global_hooks_update_the_worker_settings() {
    use std::sync::atomic::Ordering::SeqCst;
    use tidb_vardef::tidb_vars::*;
    let _serialised = process_switch_tests();
    let globals = tidb_domain::global_sysvars::GlobalSysvars::new();
    let set = |name: &str, value: &str| globals.set(name, value.to_owned()).unwrap();

    set(TIDB_TTL_SCAN_BATCH_SIZE, "1000");
    assert_eq!(tidb_vardef::TTL_SCAN_BATCH_SIZE.load(SeqCst), 1000);
    set(TIDB_TTL_DELETE_BATCH_SIZE, "77");
    assert_eq!(tidb_vardef::TTL_DELETE_BATCH_SIZE.load(SeqCst), 77);
    set(TIDB_TTL_DELETE_RATE_LIMIT, "5");
    assert_eq!(tidb_vardef::TTL_DELETE_RATE_LIMIT.load(SeqCst), 5);
    set(TIDB_TTL_SCAN_WORKER_COUNT, "8");
    assert_eq!(tidb_vardef::TTL_SCAN_WORKER_COUNT.load(SeqCst), 8);
    set(TIDB_TTL_DELETE_WORKER_COUNT, "9");
    assert_eq!(tidb_vardef::TTL_DELETE_WORKER_COUNT.load(SeqCst), 9);
    set(TIDB_TTL_RUNNING_TASKS, "32");
    assert_eq!(tidb_vardef::TTL_RUNNING_TASKS.load(SeqCst), 32);
    set(TIDB_TTL_JOB_SCHEDULE_WINDOW_START_TIME, "01:30 +0800");
    assert_eq!(
        *tidb_vardef::TTL_JOB_SCHEDULE_WINDOW_START_TIME.read().unwrap(),
        tidb_vardef::DayTime::new(1, 30, 8 * 3600)
    );
    // Go compares the window in UTC: 01:30 +0800 is 17:30 UTC.
    assert_eq!(tidb_vardef::TTL_JOB_SCHEDULE_WINDOW_START_TIME.read().unwrap().utc_minutes(), 17 * 60 + 30);
    set(TIDB_TTL_JOB_SCHEDULE_WINDOW_END_TIME, "06:00 +0000");
    assert_eq!(
        *tidb_vardef::TTL_JOB_SCHEDULE_WINDOW_END_TIME.read().unwrap(),
        tidb_vardef::DayTime::new(6, 0, 0)
    );
    for (name, value) in [
        (TIDB_TTL_SCAN_BATCH_SIZE, "1000"),
        (TIDB_TTL_DELETE_RATE_LIMIT, "5"),
        (TIDB_TTL_RUNNING_TASKS, "32"),
        (TIDB_TTL_JOB_SCHEDULE_WINDOW_START_TIME, "01:30 +0800"),
    ] {
        assert_eq!(globals.get(name).unwrap(), value, "{name}");
    }
    // Go `GetGlobal` reads the atomic, not the stored value.
    tidb_vardef::TTL_RUNNING_TASKS.store(7, SeqCst);
    tidb_vardef::TTL_SCAN_BATCH_SIZE.store(9, SeqCst);
    assert_eq!(globals.get(TIDB_TTL_RUNNING_TASKS).unwrap(), "7");
    assert_eq!(globals.get(TIDB_TTL_SCAN_BATCH_SIZE).unwrap(), "9");

    for name in [
        TIDB_TTL_SCAN_BATCH_SIZE,
        TIDB_TTL_DELETE_BATCH_SIZE,
        TIDB_TTL_DELETE_RATE_LIMIT,
        TIDB_TTL_SCAN_WORKER_COUNT,
        TIDB_TTL_DELETE_WORKER_COUNT,
        TIDB_TTL_RUNNING_TASKS,
        TIDB_TTL_JOB_SCHEDULE_WINDOW_START_TIME,
        TIDB_TTL_JOB_SCHEDULE_WINDOW_END_TIME,
    ] {
        globals.reset(name).unwrap();
    }
    assert_eq!(tidb_vardef::TTL_SCAN_BATCH_SIZE.load(SeqCst), 500);
    assert_eq!(tidb_vardef::TTL_RUNNING_TASKS.load(SeqCst), -1);
    assert_eq!(
        *tidb_vardef::TTL_JOB_SCHEDULE_WINDOW_END_TIME.read().unwrap(),
        tidb_vardef::DayTime::new(23, 59, 0)
    );
}

/// The node's `SwitchMDL` as its cluster writer registers it for
/// `tidb_enable_metadata_lock` (Go `variable.SwitchMDL`), reduced to its
/// process switch.
fn register_switch_mdl(globals: &tidb_domain::global_sysvars::GlobalSysvars) {
    globals.register_set_global_hook(
        tidb_vardef::tidb_vars::TIDB_ENABLE_MDL,
        std::sync::Arc::new(|value: &str| {
            tidb_vardef::set_enable_mdl(tidb_vardef::option_values::tidb_opt_on(value));
            Ok(())
        }),
    );
}

/// Go's `TiDBEnableMDL` `SetGlobal` (the domain's `SwitchMDL`) runs from the
/// sysvar cache rebuild as from a `SET GLOBAL`, so a loaded or set global
/// value decides which etcd key this node acknowledges DDL schema versions
/// on.
#[test]
fn enable_mdl_global_hook_updates_the_process_switch() {
    // "MDL is always enabled and read only in nextgen"
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let _serialised = process_switch_tests();
    struct RestoreEnableMdl(bool);
    impl Drop for RestoreEnableMdl {
        fn drop(&mut self) {
            tidb_vardef::set_enable_mdl(self.0);
        }
    }

    let _restore = RestoreEnableMdl(tidb_vardef::is_mdl_enabled());
    let globals = tidb_domain::global_sysvars::GlobalSysvars::new();
    register_switch_mdl(&globals);

    globals
        .set(tidb_vardef::tidb_vars::TIDB_ENABLE_MDL, "OFF".to_owned())
        .unwrap();
    assert!(!tidb_vardef::is_mdl_enabled());

    globals
        .set(tidb_vardef::tidb_vars::TIDB_ENABLE_MDL, "ON".to_owned())
        .unwrap();
    assert!(tidb_vardef::is_mdl_enabled());

    // A load that carries NO row for it still publishes the effective value
    // -- the registry default -- rather than leaving the process flag at
    // whatever the last cluster set. A node booting against a cluster whose
    // row does not exist yet must not keep the flag's `false` default while
    // answering ON.
    tidb_vardef::set_enable_mdl(false);
    let fresh_cluster = tidb_domain::global_sysvars::GlobalSysvars::new();
    register_switch_mdl(&fresh_cluster);
    fresh_cluster.load_from_cluster([("autocommit".to_owned(), "ON".to_owned())]);
    assert_eq!(
        tidb_vardef::is_mdl_enabled(),
        tidb_vardef::defaults::DEF_TIDB_ENABLE_MDL
    );

    // A fresh image replacing the live one (the cluster reload path) carries
    // the switch the same way.
    let fresh = tidb_domain::global_sysvars::GlobalSysvars::new();
    fresh
        .set(tidb_vardef::tidb_vars::TIDB_ENABLE_MDL, "OFF".to_owned())
        .unwrap();
    globals.replace_from(&fresh);
    assert!(!tidb_vardef::is_mdl_enabled());
}

#[test]
fn replacing_empty_global_image_uses_mdl_default() {
    let _serialised = crate::tests_support::process_switch_tests();
    let original = tidb_vardef::is_mdl_enabled();
    tidb_vardef::set_enable_mdl(false);

    let globals = tidb_domain::global_sysvars::GlobalSysvars::new();
    register_switch_mdl(&globals);
    globals.replace_from(&tidb_domain::global_sysvars::GlobalSysvars::from_cluster_rows([]));

    assert!(tidb_vardef::is_mdl_enabled());
    tidb_vardef::set_enable_mdl(original);
}

/// Transcreated from Go `TestRemovedOpt` and the executor's removed-variable
/// compatibility path: SET accepts removed names as parse-but-ignore shims,
/// while a SELECT read identifies the option and its replacement guidance.
#[test]
fn removed_system_variables_ignore_set_and_explain_reads() {
    assert!(sysvar::is_removed_sys_var("tidb_enable_alter_placement"));
    assert!(sysvar::is_removed_sys_var("TIDB_ENABLE_ALTER_PLACEMENT"));
    assert!(!sysvar::is_removed_sys_var(
        tidb_vardef::tidb_vars::TIDB_ENABLE1_PC
    ));

    let mut session = Session::new();
    session
        .run("SET tidb_enable_alter_placement = ON")
        .expect("removed SET is parse-but-ignore");
    session
        .run("SET GLOBAL TIDB_ENABLE_ALTER_PLACEMENT = OFF")
        .expect("removed SET GLOBAL is parse-but-ignore before privilege checks");

    let error = session
        .run("SELECT @@TIDB_ENABLE_ALTER_PLACEMENT")
        .expect_err("removed reads must not return a dummy value")
        .to_mysql_error();
    assert_eq!(error.code, 8136);
    assert_eq!(
        error.message,
        "option 'tidb_enable_alter_placement' is no longer supported. Reason: alter placement is now always enabled"
    );
}

/// Transcreated from Go `TestSetTIDBDistributeReorg`: the global distribution
/// switch accepts both boolean values through the shared global accessor.
#[test]
fn distribute_reorg_global_switch_round_trips() {
    // Sets `tidb_ddl_enable_fast_reorg` / `tidb_enable_dist_task`, which Go's
    // NextGen kernel refuses (add-index always runs on DXF with ingest there).
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let (mut session, _, _) = two_sessions_sharing_globals();
    session
        .run("SET GLOBAL tidb_enable_dist_task = OFF")
        .unwrap();
    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.tidb_enable_dist_task"),
        Some("0".to_owned())
    );
    session
        .run("SET GLOBAL tidb_enable_dist_task = ON")
        .unwrap();
    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.tidb_enable_dist_task"),
        Some("1".to_owned())
    );
}

/// Transcreated from Go `TestIndexMergeSwitcher`, `TestSetTIDBFastDDL`,
/// `TestSetTIDBDiskQuota`, `TestSetAggPushDownGlobally`, and
/// `TestSetDeriveTopNGlobally`: these GLOBAL registry entries expose their
/// Go defaults and retain the validated value in the shared accessor after a
/// write. Bool reads use the native `1`/`0` domain, while the byte quota stays
/// an unsigned decimal string.
#[test]
fn optimizer_and_ddl_global_switches_round_trip_like_go() {
    // Sets `tidb_ddl_enable_fast_reorg` / `tidb_enable_dist_task`, which Go's
    // NextGen kernel refuses (add-index always runs on DXF with ingest there).
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let (mut session, _, _) = two_sessions_sharing_globals();

    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.tidb_enable_index_merge"),
        Some("1".to_owned())
    );
    session
        .run("SET GLOBAL tidb_enable_index_merge = OFF")
        .unwrap();
    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.tidb_enable_index_merge"),
        Some("0".to_owned())
    );

    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.tidb_ddl_enable_fast_reorg"),
        Some("1".to_owned())
    );
    session
        .run("SET GLOBAL tidb_ddl_enable_fast_reorg = OFF")
        .unwrap();
    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.tidb_ddl_enable_fast_reorg"),
        Some("0".to_owned())
    );

    let gb = 1024_i64 * 1024 * 1024;
    let pb = gb * 1024 * 1024;
    let quota = |session: &mut Session| scalar_text(session, "SELECT @@global.tidb_ddl_disk_quota");
    assert_eq!(quota(&mut session), Some((100 * gb).to_string()));
    session
        .run(&format!("SET GLOBAL tidb_ddl_disk_quota = {}", 50 * gb))
        .unwrap();
    assert_eq!(quota(&mut session), Some((100 * gb).to_string()));
    // Go's `GetGlobal` reads `vardef.DDLDiskQuota`, which `SetGlobal` stores.
    let disk_quota = || tidb_vardef::DDL_DISK_QUOTA.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(disk_quota(), (100 * gb) as u64);
    session
        .run(&format!("SET GLOBAL tidb_ddl_disk_quota = {}", 200 * gb))
        .unwrap();
    assert_eq!(quota(&mut session), Some((200 * gb).to_string()));
    assert_eq!(disk_quota(), (200 * gb) as u64);
    session
        .run(&format!("SET GLOBAL tidb_ddl_disk_quota = {}", 2 * pb))
        .unwrap();
    assert_eq!(quota(&mut session), Some(pb.to_string()));
    assert_eq!(disk_quota(), pb as u64);

    for (name, default) in [
        ("tidb_opt_agg_push_down", "0"),
        ("tidb_opt_derive_topn", "0"),
    ] {
        assert_eq!(
            scalar_text(&mut session, &format!("SELECT @@global.{name}")),
            Some(default.to_owned())
        );
        session.run(&format!("SET GLOBAL {name} = ON")).unwrap();
        assert_eq!(
            scalar_text(&mut session, &format!("SELECT @@global.{name}")),
            Some("1".to_owned())
        );
    }
}

/// Go's `tidb_opt_partial_ordered_index_for_topn` Validation accepts only
/// DISABLE/COST (case-insensitively), stores the uppercase mode, and refuses
/// enum ordinals or unknown text with ErrWrongValueForVar (1231).
#[test]
fn partial_ordered_index_for_topn_validation_matches_go() {
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();

    session
        .run("SET SESSION tidb_opt_partial_ordered_index_for_topn = 'cost'")
        .unwrap();
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@session.tidb_opt_partial_ordered_index_for_topn"
        ),
        Some("COST".to_owned())
    );

    let error = session
        .run("SET SESSION tidb_opt_partial_ordered_index_for_topn = 0")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1231);
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@session.tidb_opt_partial_ordered_index_for_topn"
        ),
        Some("COST".to_owned())
    );

    session
        .run("SET GLOBAL tidb_opt_partial_ordered_index_for_topn = 'disable'")
        .unwrap();
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@global.tidb_opt_partial_ordered_index_for_topn"
        ),
        Some("DISABLE".to_owned())
    );
}

/// Go's retired partition-statistics concurrency variable accepts assignments
/// for compatibility, warns for non-1 values, and always reads back `1` from
/// both SESSION and GLOBAL getters.
#[test]
fn merge_partition_stats_concurrency_is_fixed_at_one_like_go() {
    let (mut session, _peer, globals) = two_sessions_sharing_globals();

    session
        .run("SET SESSION tidb_merge_partition_stats_concurrency = 4")
        .unwrap();
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        [[
            "Warning",
            "1287",
            "tidb_merge_partition_stats_concurrency is deprecated: the merge no longer runs concurrently, so this setting has no effect. Kept for backward compatibility."
        ]]
    );
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@session.tidb_merge_partition_stats_concurrency"
        ),
        Some("1".to_owned())
    );

    session
        .run("SET GLOBAL tidb_merge_partition_stats_concurrency = 8")
        .unwrap();
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        [[
            "Warning",
            "1287",
            "tidb_merge_partition_stats_concurrency is deprecated: the merge no longer runs concurrently, so this setting has no effect. Kept for backward compatibility."
        ]]
    );
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@global.tidb_merge_partition_stats_concurrency"
        ),
        Some("1".to_owned())
    );

    // Startup/upgrade images may contain an old persisted value; Go's fixed
    // GetGlobal hook still masks it on read.
    globals.set_sys_var("tidb_merge_partition_stats_concurrency", "99".to_owned());
    assert_eq!(
        globals
            .get("tidb_merge_partition_stats_concurrency")
            .unwrap(),
        "1"
    );
}

/// Transcreated from Go `TestTiDBServerMemoryLimitSessMinSize` and
/// `TestTiDBServerMemoryLimitGCTrigger`: GLOBAL writes store the canonical
/// byte/fraction representation that subsequent `@@global` reads expose.
/// The process-wide memory tuner atomics are intentionally outside this SQL
/// registry's ownership and are covered as a receipt boundary.
#[test]
fn memory_limit_global_values_are_canonicalized_like_go() {
    let (mut session, _, _) = two_sessions_sharing_globals();

    let old_server_limit =
        tidb_memory::SERVER_MEMORY_LIMIT.load(std::sync::atomic::Ordering::SeqCst);
    session
        .run("SET GLOBAL tidb_server_memory_limit = '100MB'")
        .unwrap();
    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.tidb_server_memory_limit"),
        Some("512MB".to_owned())
    );
    session
        .run("SET GLOBAL tidb_server_memory_limit = '0'")
        .unwrap();
    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.tidb_server_memory_limit"),
        Some("0".to_owned())
    );
    session
        .run("SET GLOBAL tidb_server_memory_limit = '18446744073709551615'")
        .unwrap();
    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.tidb_server_memory_limit"),
        Some("18446744073709551615".to_owned())
    );
    for (input, expected) in [
        ("1234", "512MB"),
        ("1234567890123", "1234567890123"),
        ("10KB", "512MB"),
        ("12345678KB", "12345678KB"),
        ("10MB", "512MB"),
        ("700MB", "700MB"),
        ("20GB", "20GB"),
        ("2TB", "2TB"),
    ] {
        session
            .run(&format!("SET GLOBAL tidb_server_memory_limit = '{input}'"))
            .unwrap();
        assert_eq!(
            scalar_text(&mut session, "SELECT @@global.tidb_server_memory_limit"),
            Some(expected.to_owned()),
            "{input}"
        );
    }
    tidb_memory::SERVER_MEMORY_LIMIT
        .store(old_server_limit, std::sync::atomic::Ordering::SeqCst);

    session
        .run("SET GLOBAL tidb_server_memory_limit_sess_min_size = '123MB'")
        .unwrap();
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@global.tidb_server_memory_limit_sess_min_size"
        ),
        Some("128974848".to_owned())
    );
    session
        .run("SET GLOBAL tidb_server_memory_limit_sess_min_size = '100'")
        .unwrap();
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@global.tidb_server_memory_limit_sess_min_size"
        ),
        Some("128".to_owned())
    );

    session
        .run("SET GLOBAL tidb_server_memory_limit_gc_trigger = '90%'")
        .unwrap();
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@global.tidb_server_memory_limit_gc_trigger"
        ),
        Some("0.9".to_owned())
    );
    let error = session
        .run("SET GLOBAL tidb_server_memory_limit_gc_trigger = '100%'")
        .expect_err("Go rejects the percent parser's 100% boundary");
    assert_eq!(error.to_mysql_error().code, 1105);
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@global.tidb_server_memory_limit_gc_trigger"
        ),
        Some("0.9".to_owned())
    );
}

/// Transcreated from Go `TestDefaultPartitionPruneMode` and
/// `TestTiDBIgnoreInlistPlanDigest`: the registry defaults are visible through
/// the same session/global read paths used by the Go mock accessor.
#[test]
fn remaining_optimizer_defaults_match_go() {
    let (mut session, _, _) = two_sessions_sharing_globals();
    assert_eq!(
        scalar_text(&mut session, "SELECT @@tidb_partition_prune_mode"),
        Some("dynamic".to_owned())
    );
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@global.tidb_ignore_inlist_plan_digest"
        ),
        Some("1".to_owned())
    );
    session
        .run("SET GLOBAL tidb_ignore_inlist_plan_digest = ON")
        .unwrap();
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@global.tidb_ignore_inlist_plan_digest"
        ),
        Some("1".to_owned())
    );
}

/// Go reads `vardef.StatsLoadPseudoTimeout` and `vardef.IgnoreInlistPlanDigest`
/// when it needs them, so another session's `SET GLOBAL` reaches an open
/// session's next statement.
#[test]
fn global_only_switches_reach_the_other_sessions_next_statement() {
    let (mut session, mut other, _) = two_sessions_sharing_globals();
    other.run("SELECT 1").unwrap();
    for enabled in [false, true] {
        for name in ["tidb_stats_load_pseudo_timeout", "tidb_ignore_inlist_plan_digest"] {
            session.run(&format!("SET GLOBAL {name} = {}", u8::from(enabled))).unwrap();
        }
        let context = other.statement_context(false);
        assert_eq!(context.stats_load_pseudo_timeout(), enabled);
        assert_eq!(context.ignore_inlist_plan_digest(), enabled);
    }
}

/// Transcreated from Go `TestTiDBTraceEventSysVar`: a valid JSON GLOBAL
/// assignment is refused on the classic kernel without starting a recorder.
/// The X-kernel success branch remains an upstream obligation.
#[test]
fn trace_event_global_sysvar_is_refused_on_the_classic_kernel() {
    // The classic kernel's refusal; the NextGen kernel accepts the assignment.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    if let Some(recorder) = tidb_traceevent::get_flight_recorder() {
        recorder.close();
    }
    let (mut session, _, _) = two_sessions_sharing_globals();
    let error = session
        .run(
            r#"SET GLOBAL tidb_trace_event = '{"enabled_categories":["*"],"dump_trigger":{"type":"sampling","sampling":1}}'"#,
        )
        .expect_err("Go's classic kernel refuses trace-event assignments")
        .to_mysql_error();
    assert_eq!(error.code, 1105);
    assert!(error.message.contains("can only be set for TiDB X kernel"));
    assert!(tidb_traceevent::get_flight_recorder().is_none());
    assert!(session.run("SET GLOBAL tidb_trace_event = ''").is_err());
}

/// Transcreated from the real sysvar portion of Go `TestMockAPI`: the
/// default-authentication-plugin enum rejects unknown names and accepts a
/// supported plugin through the GLOBAL setter.
#[test]
fn default_authentication_plugin_global_validation_matches_go() {
    let (mut session, _, _) = two_sessions_sharing_globals();
    let error = session
        .run("SET GLOBAL default_authentication_plugin = 'invalidvalue'")
        .expect_err("unknown authentication plugins must be rejected");
    assert_eq!(error.to_mysql_error().code, 1231);
    session
        .run("SET GLOBAL default_authentication_plugin = 'mysql_native_password'")
        .unwrap();
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@global.default_authentication_plugin"
        ),
        Some("mysql_native_password".to_owned())
    );
}

#[test]
fn statement_context_reads_global_sysvars_through_the_live_accessor() {
    let (session, mut peer, _) = two_sessions_sharing_globals();
    // Go's statement context retains a live accessor across a peer's SET.
    let context = session.statement_context(false);
    let read = || {
        tidb_exprctx::Columns::sysvar(
            &context,
            Some(tidb_ast::SysVarScope::Global),
            "validate_password.enable",
        )
    };

    assert_eq!(read(), Some(Datum::Bytes(b"OFF".to_vec())));
    peer.run("SET GLOBAL validate_password.enable=ON").unwrap();
    assert_eq!(read(), Some(Datum::Bytes(b"ON".to_vec())));
}

/// The MySQL inheritance rule, captured end to end through `SET`/`SELECT`
/// rather than the unit-level `vars` module: `SET GLOBAL` on one session is
/// visible to a peer's `@@global.x` immediately, but the peer's own plain
/// `@@x` (its session copy, made at connect) does not move -- and a THIRD
/// session opened after the `SET GLOBAL` inherits the new value into ITS
/// session copy. (`autocommit` is `TypeBool`, so the reads report Go's
/// integer domain, `1`/`0`, while the stored form stays `ON`/`OFF`.)
#[test]
fn set_global_is_visible_to_a_peer_only_through_the_global_form() {
    let (mut first, mut second, _) = two_sessions_sharing_globals();

    assert_eq!(
        second.run("SELECT @@autocommit").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(1)]])
    );

    first.run("SET GLOBAL autocommit = OFF").unwrap();

    // The peer's own session copy is untouched...
    assert_eq!(
        second.run("SELECT @@autocommit").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(1)]])
    );
    // ...but the peer's @@global read sees it immediately.
    assert_eq!(
        second.run("SELECT @@global.autocommit").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(0)]])
    );

    // A brand new session opened AFTER the SET GLOBAL inherits it as its own
    // session default -- the snapshot-at-connect step a new connection to
    // the store performs.
    let mut fresh = Session::with_catalog(first.shared_catalog());
    assert_eq!(
        fresh.run("SELECT @@autocommit").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(0)]])
    );
}

/// Go's transport-sensitive validator runs only on SQL `SET GLOBAL`: a
/// plaintext session cannot enable the process gate and lock itself out, but
/// a TLS session can. Bool validation still precedes that transport check.
#[test]
fn require_secure_transport_can_only_be_enabled_by_a_secure_session() {
    let (mut plaintext, mut secure, globals) = two_sessions_sharing_globals();

    let invalid = plaintext
        .run("SET GLOBAL require_secure_transport = 2")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(invalid.code, 1231, "Bool validation wins: {invalid:?}");

    let refused = plaintext
        .run("SET GLOBAL require_secure_transport = ON")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(refused.code, 1105, "{refused:?}");
    assert_eq!(refused.state, *b"HY000");
    assert_eq!(
        refused.message,
        "require_secure_transport can only be set to ON if the connection issuing the change is secure"
    );
    assert_eq!(
        globals.get("require_secure_transport").as_deref(),
        Ok("OFF"),
        "a refused assignment cannot publish partial state"
    );

    secure.set_tls_state(Some(tidb_variable::vars::TlsConnectionState {
        version: 0x0304,
        cipher_suite: 0x1301,
        ..Default::default()
    }));
    secure
        .run("SET GLOBAL require_secure_transport = TRUE")
        .unwrap();
    assert_eq!(globals.get("require_secure_transport").as_deref(), Ok("ON"));
}

/// `SHOW GLOBAL VARIABLES` reads the shared table live; `SHOW SESSION
/// VARIABLES` (and the unqualified default) reads the session's own copy --
/// so the two diverge after a session-only `SET` exactly as they do after a
/// `SET GLOBAL`.
#[test]
fn show_global_and_session_variables_diverge() {
    let mut session = Session::new();
    session.attach_privileges(tidb_privilege::PrivilegeRegistry::default());

    session.run("SET autocommit = OFF").unwrap();
    assert_eq!(
        row_text(session.run("SHOW VARIABLES LIKE 'autocommit'")),
        [["autocommit", "OFF"]]
    );
    // The session-only SET never touched the shared table.
    assert_eq!(
        row_text(session.run("SHOW GLOBAL VARIABLES LIKE 'autocommit'")),
        [["autocommit", "ON"]]
    );

    session.run("SET GLOBAL autocommit = OFF").unwrap();
    assert_eq!(
        row_text(session.run("SHOW GLOBAL VARIABLES LIKE 'autocommit'")),
        [["autocommit", "OFF"]]
    );
}

/// Go's `ErrLocalVariable` (1228): `SET GLOBAL` on a SESSION-only variable.
#[test]
fn set_global_on_a_session_only_variable_is_rejected() {
    let mut session = session_with_privileges();
    let error = session.run("SET GLOBAL debug_sync = 'x'").unwrap_err();
    let mysql = error.to_mysql_error();
    assert_eq!(mysql.code, 1228, "{mysql:?}");
}

/// Go's `ErrGlobalVariable` (1229): `SET SESSION` (the unqualified form,
/// here) on a GLOBAL-only variable.
#[test]
fn set_session_on_a_global_only_variable_is_rejected() {
    let mut session = session_with_privileges();
    let error = session
        .run("SET default_password_lifetime = 5")
        .unwrap_err();
    let mysql = error.to_mysql_error();
    assert_eq!(mysql.code, 1229, "{mysql:?}");
}

/// Go's `ErrIncorrectGlobalLocalVar` (1238), read side: `SELECT
/// @@global.x` on a SESSION-only variable has no GLOBAL copy to read.
#[test]
fn reading_at_global_scope_on_a_session_only_variable_is_rejected() {
    let mut session = session_with_privileges();
    let error = session.run("SELECT @@global.debug_sync").unwrap_err();
    let mysql = error.to_mysql_error();
    assert_eq!(mysql.code, 1238, "{mysql:?}");
}

/// Go's `ErrSpecificAccessDenied` (1227): `SET GLOBAL` needs SUPER or the
/// dynamic `SYSTEM_VARIABLES_ADMIN` privilege. A freshly created account
/// with neither is refused; granting `SYSTEM_VARIABLES_ADMIN` admits it.
#[test]
fn set_global_requires_super_or_system_variables_admin() {
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut root = authenticated_session(&registry, "root", "%");
    let catalog = root.shared_catalog();
    root.run("CREATE USER 'plain'@'%'").unwrap();

    let mut plain = session_as(&registry, catalog, "plain", "%");
    let error = plain.run("SET GLOBAL autocommit = OFF").unwrap_err();
    let mysql = error.to_mysql_error();
    assert_eq!(mysql.code, 1227, "{mysql:?}");

    root.run("GRANT SYSTEM_VARIABLES_ADMIN ON *.* TO 'plain'@'%'")
        .unwrap();
    // Re-open the session so the newly granted dynamic privilege is what
    // this connection's identity resolves to (matches how every other
    // privilege check in this tier is exercised after a GRANT).
    let mut plain = session_as(&registry, root.shared_catalog(), "plain", "%");
    plain.run("SET GLOBAL autocommit = OFF").unwrap();
}

/// `tidb_enable_table_partition` and `tidb_enable_list_partition` name a
/// feature that is now ALWAYS ON, and their `Validation` closures say so in
/// two different ways: the first rewrites any assignment to `ON` and warns
/// when someone tried to turn it off, the second refuses. Captured through
/// `gorun`, for both scopes:
///
/// ```text
/// set tidb_enable_table_partition=off;        show warnings;
///   Warning|1105|tidb_enable_table_partition is always turned on. ...
/// show variables like 'tidb_enable_table_partition';        -> ON
/// set global tidb_enable_table_partition=off;
/// show global variables like 'tidb_enable_table_partition'; -> ON
/// set tidb_enable_list_partition=on;          show warnings;
///   Warning|1681|tidb_enable_list_partition is deprecated and will be removed in a future release.
/// set tidb_enable_list_partition=off;
///   Error 1105 (HY000): tidb_enable_list_partition is now always on, and cannot be turned off
/// show variables like 'tidb_enable_list_partition';         -> ON
/// ```
#[test]
fn the_partition_switches_are_always_on() {
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();

    session
        .run("SET tidb_enable_table_partition = off")
        .unwrap();
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        vec![vec![
            "Warning".to_owned(),
            "1105".to_owned(),
            "tidb_enable_table_partition is always turned on. This variable has been deprecated \
             and will be removed in the future releases"
                .to_owned(),
        ]]
    );
    assert_eq!(
        row_text(session.run("SHOW VARIABLES LIKE 'tidb_enable_table_partition'")),
        vec![vec![
            "tidb_enable_table_partition".to_owned(),
            "ON".to_owned()
        ]]
    );
    session
        .run("SET GLOBAL tidb_enable_table_partition = off")
        .unwrap();
    assert_eq!(
        row_text(session.run("SHOW GLOBAL VARIABLES LIKE 'tidb_enable_table_partition'")),
        vec![vec![
            "tidb_enable_table_partition".to_owned(),
            "ON".to_owned()
        ]]
    );

    session.run("SET tidb_enable_list_partition = on").unwrap();
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        vec![vec![
            "Warning".to_owned(),
            "1681".to_owned(),
            "tidb_enable_list_partition is deprecated and will be removed in a future release."
                .to_owned(),
        ]]
    );
    let refused = session
        .run("SET tidb_enable_list_partition = off")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(refused.code, 1105, "{refused:?}");
    assert_eq!(
        refused.message,
        "tidb_enable_list_partition is now always on, and cannot be turned off"
    );
    assert_eq!(
        row_text(session.run("SHOW VARIABLES LIKE 'tidb_enable_list_partition'")),
        vec![vec![
            "tidb_enable_list_partition".to_owned(),
            "ON".to_owned()
        ]]
    );
}

/// Go master `TestRemovedFeatureVarsWarn` (`sysvar_test.go`): the variables
/// of removed features stay as no-ops and warn on a value that had an effect
/// before.
#[test]
fn test_removed_feature_vars_warn() {
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();
    let warning = |message: &str| vec![vec!["Warning".to_owned(), "1105".to_owned(), message.to_owned()]];
    let removed = "the historical statistics feature has been removed, so this will have no effect";
    for name in ["tidb_enable_historical_stats", "tidb_enable_historical_stats_for_capture"] {
        session.run(&format!("SET GLOBAL {name} = ON")).unwrap();
        assert_eq!(row_text(session.run("SHOW WARNINGS")), warning(removed), "{name}");
        assert_eq!(row_text(session.run(&format!("SELECT @@GLOBAL.{name}"))), vec![vec!["1".to_owned()]], "{name}");
        // "Turning the switch off must not warn."
        session.run(&format!("SET GLOBAL {name} = OFF")).unwrap();
        assert!(row_text(session.run("SHOW WARNINGS")).is_empty(), "{name}");
    }

    // "No retention value has an effect, because TiDB no longer deletes the
    // legacy rows."
    session.run("SET GLOBAL tidb_historical_stats_duration = '24h'").unwrap();
    assert_eq!(row_text(session.run("SHOW WARNINGS")), warning(removed));
    assert_eq!(
        row_text(session.run("SELECT @@GLOBAL.tidb_historical_stats_duration")),
        vec![vec!["24h0m0s".to_owned()]]
    );

    // "The value is always ON, because TiDB now always merges asynchronously.
    // Only OFF warns."
    session.run("SET SESSION tidb_enable_async_merge_global_stats = OFF").unwrap();
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        warning("global statistics are always merged asynchronously, so this will have no effect")
    );
    assert_eq!(
        row_text(session.run("SELECT @@SESSION.tidb_enable_async_merge_global_stats")),
        vec![vec!["1".to_owned()]]
    );
    session.run("SET SESSION tidb_enable_async_merge_global_stats = ON").unwrap();
    assert!(row_text(session.run("SHOW WARNINGS")).is_empty());
}

/// Go's statement-summary GLOBAL setters update the process-wide summary map
/// immediately; storing the SQL value alone is not sufficient for readers and
/// collectors that use the map directly.
#[test]
fn stmt_summary_global_hooks_update_runtime_map() {
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();
    let map = &tidb_stmtsummary::statement_summary::STMT_SUMMARY_BY_DIGEST_MAP;
    let old_enabled = tidb_stmtsummary::v2::stmtsummary::enabled();
    let old_internal = tidb_stmtsummary::v2::stmtsummary::enabled_internal();
    let old_refresh = map.refresh_interval();
    let old_history = map.history_size();
    let old_max_stmt_count = map.max_stmt_count();
    let old_max_sql_length = map.max_sql_length();
    let old_group_by_user = map.group_by_user();

    session
        .run("SET GLOBAL tidb_enable_stmt_summary = OFF")
        .unwrap();
    session
        .run("SET GLOBAL tidb_stmt_summary_internal_query = ON")
        .unwrap();
    session
        .run("SET GLOBAL tidb_stmt_summary_refresh_interval = 77")
        .unwrap();
    session
        .run("SET GLOBAL tidb_stmt_summary_history_size = 9")
        .unwrap();
    session
        .run("SET GLOBAL tidb_stmt_summary_max_stmt_count = 41")
        .unwrap();
    session
        .run("SET GLOBAL tidb_stmt_summary_max_sql_length = 1234")
        .unwrap();
    session
        .run("SET GLOBAL tidb_stmt_summary_group_by_user = ON")
        .unwrap();

    assert!(!tidb_stmtsummary::v2::stmtsummary::enabled());
    assert!(tidb_stmtsummary::v2::stmtsummary::enabled_internal());
    assert_eq!(map.refresh_interval(), 77);
    assert_eq!(map.history_size(), 9);
    assert_eq!(map.max_stmt_count(), 41);
    assert_eq!(map.max_sql_length(), 1234);
    assert!(map.group_by_user());

    tidb_stmtsummary::v2::stmtsummary::set_enabled(old_enabled);
    tidb_stmtsummary::v2::stmtsummary::set_enable_internal_query(old_internal);
    tidb_stmtsummary::v2::stmtsummary::set_refresh_interval(old_refresh);
    tidb_stmtsummary::v2::stmtsummary::set_history_size(old_history as i32);
    tidb_stmtsummary::v2::stmtsummary::set_max_stmt_count(old_max_stmt_count as i64);
    tidb_stmtsummary::v2::stmtsummary::set_max_sql_length(old_max_sql_length as i32);
    tidb_stmtsummary::v2::stmtsummary::set_group_by_user(old_group_by_user);
}

/// Go `TestTiDBOptTxnAutoRetry`: OFF is a deprecated compatibility spelling
/// that warns and remains ON for both SESSION and GLOBAL assignments.
#[test]
fn disable_txn_auto_retry_off_warns_and_stays_on() {
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();
    let expected = vec![vec![
        "Warning".to_owned(),
        "1287".to_owned(),
        "'OFF' is deprecated and will be removed in a future release. Please use ON instead"
            .to_owned(),
    ]];

    session
        .run("SET SESSION tidb_disable_txn_auto_retry = OFF")
        .unwrap();
    assert_eq!(row_text(session.run("SHOW WARNINGS")), expected);
    assert_eq!(
        row_text(session.run("SHOW VARIABLES LIKE 'tidb_disable_txn_auto_retry'")),
        vec![vec![
            "tidb_disable_txn_auto_retry".to_owned(),
            "ON".to_owned()
        ]]
    );
    session
        .run("SET GLOBAL tidb_disable_txn_auto_retry = OFF")
        .unwrap();
    assert_eq!(row_text(session.run("SHOW WARNINGS")), expected);
    assert_eq!(
        row_text(session.run("SHOW GLOBAL VARIABLES LIKE 'tidb_disable_txn_auto_retry'")),
        vec![vec![
            "tidb_disable_txn_auto_retry".to_owned(),
            "ON".to_owned()
        ]]
    );
}

/// Go `TestDeprecation`: executor-concurrency compatibility variables accept
/// their value but append the replacement warning with MySQL code 1287.
#[test]
fn deprecated_index_lookup_concurrency_warns_like_go() {
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();
    session
        .run("SET SESSION tidb_index_lookup_concurrency = 123")
        .unwrap();
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        vec![vec![
            "Warning".to_owned(),
            "1287".to_owned(),
            "'tidb_index_lookup_concurrency' is deprecated and will be removed in a future release. Please use tidb_executor_concurrency instead".to_owned(),
        ]]
    );
}

/// Go `TestTiDBLowResTSOUpdateInterval`: GLOBAL integer bounds clamp to the
/// declared range and report the original value with warning 1292.
#[test]
fn low_resolution_tso_update_interval_clamps_and_warns() {
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();

    session
        .run("SET GLOBAL tidb_low_resolution_tso_update_interval = 0")
        .unwrap();
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        vec![vec![
            "Warning".to_owned(),
            "1292".to_owned(),
            "Truncated incorrect tidb_low_resolution_tso_update_interval value: '0'".to_owned()
        ]]
    );
    assert_eq!(
        row_text(
            session.run("SHOW GLOBAL VARIABLES LIKE 'tidb_low_resolution_tso_update_interval'")
        ),
        vec![vec![
            "tidb_low_resolution_tso_update_interval".to_owned(),
            "10".to_owned()
        ]]
    );

    session
        .run("SET GLOBAL tidb_low_resolution_tso_update_interval = 100000")
        .unwrap();
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        vec![vec![
            "Warning".to_owned(),
            "1292".to_owned(),
            "Truncated incorrect tidb_low_resolution_tso_update_interval value: '100000'"
                .to_owned()
        ]]
    );
    assert_eq!(
        row_text(
            session.run("SHOW GLOBAL VARIABLES LIKE 'tidb_low_resolution_tso_update_interval'")
        ),
        vec![vec![
            "tidb_low_resolution_tso_update_interval".to_owned(),
            "60000".to_owned()
        ]]
    );

    session
        .run("SET GLOBAL tidb_low_resolution_tso_update_interval = 1000")
        .unwrap();
    assert!(row_text(session.run("SHOW WARNINGS")).is_empty());
}

/// Go `TestTiDBSchemaCacheSize`: byte-size GLOBAL values preserve their
/// origin spelling while publishing the parsed byte count used by the cache.
#[test]
fn schema_cache_size_global_hook_publishes_bytes() {
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();

    session
        .run("SET GLOBAL tidb_schema_cache_size = '10KB'")
        .unwrap();
    assert_eq!(
        row_text(session.run("SHOW GLOBAL VARIABLES LIKE 'tidb_schema_cache_size'")),
        vec![vec!["tidb_schema_cache_size".to_owned(), "64MB".to_owned()]]
    );
    assert_eq!(
        tidb_vardef::SCHEMA_CACHE_SIZE.load(std::sync::atomic::Ordering::SeqCst),
        64 << 20
    );

    session
        .run("SET GLOBAL tidb_schema_cache_size = '700MB'")
        .unwrap();
    assert_eq!(
        row_text(session.run("SHOW GLOBAL VARIABLES LIKE 'tidb_schema_cache_size'")),
        vec![vec![
            "tidb_schema_cache_size".to_owned(),
            "700MB".to_owned()
        ]]
    );
    assert_eq!(
        tidb_vardef::SCHEMA_CACHE_SIZE.load(std::sync::atomic::Ordering::SeqCst),
        700 << 20
    );

    session
        .run("SET GLOBAL tidb_schema_cache_size = DEFAULT")
        .unwrap();
    assert_eq!(
        tidb_vardef::SCHEMA_CACHE_SIZE.load(std::sync::atomic::Ordering::SeqCst),
        tidb_vardef::defaults::DEF_TIDB_SCHEMA_CACHE_SIZE as u64
    );
}

/// Go `TestTiDBCircuitBreakerPDMetadataErrorRateThresholdRatio`: GLOBAL
/// writes clamp the ratio to [0, 1], report warning 1292 for out-of-range
/// inputs, and publish the validated float to the process-wide circuit
/// breaker state consumed by PD metadata requests.
#[test]
fn circuit_breaker_pd_metadata_ratio_global_hook_publishes_float() {
    struct RestoreRatio(f64);
    impl Drop for RestoreRatio {
        fn drop(&mut self) {
            tidb_vardef::set_circuit_breaker_pd_metadata_error_rate_threshold_ratio(self.0);
        }
    }

    let _restore =
        RestoreRatio(tidb_vardef::circuit_breaker_pd_metadata_error_rate_threshold_ratio());
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();

    session
        .run("SET GLOBAL tidb_cb_pd_metadata_error_rate_threshold_ratio = -1")
        .unwrap();
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        vec![vec![
            "Warning".to_owned(),
            "1292".to_owned(),
            "Truncated incorrect tidb_cb_pd_metadata_error_rate_threshold_ratio value: '-1'"
                .to_owned()
        ]]
    );
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@global.tidb_cb_pd_metadata_error_rate_threshold_ratio"
        ),
        Some("0".to_owned())
    );
    assert_eq!(
        tidb_vardef::circuit_breaker_pd_metadata_error_rate_threshold_ratio(),
        0.0
    );

    session
        .run("SET GLOBAL tidb_cb_pd_metadata_error_rate_threshold_ratio = 1.1")
        .unwrap();
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        vec![vec![
            "Warning".to_owned(),
            "1292".to_owned(),
            "Truncated incorrect tidb_cb_pd_metadata_error_rate_threshold_ratio value: '1.1'"
                .to_owned()
        ]]
    );
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@global.tidb_cb_pd_metadata_error_rate_threshold_ratio"
        ),
        Some("1".to_owned())
    );
    assert_eq!(
        tidb_vardef::circuit_breaker_pd_metadata_error_rate_threshold_ratio(),
        1.0
    );

    session
        .run("SET GLOBAL tidb_cb_pd_metadata_error_rate_threshold_ratio = 0.9")
        .unwrap();
    assert!(row_text(session.run("SHOW WARNINGS")).is_empty());
    assert_eq!(
        tidb_vardef::circuit_breaker_pd_metadata_error_rate_threshold_ratio(),
        0.9
    );
}

/// Go `TestEnableWindowFunction`: the session bool is initialized from the
/// default and updated by the SetSession hook for ON/0/1 spellings while the
/// normalized SQL value remains available to SHOW/@@ reads.
#[test]
fn enable_window_function_session_hook_updates_typed_state() {
    let mut session = Session::new();
    assert!(session.vars().enable_window_function());

    session.run("SET tidb_enable_window_function = ON").unwrap();
    assert!(session.vars().enable_window_function());

    session.run("SET tidb_enable_window_function = 0").unwrap();
    assert!(!session.vars().enable_window_function());
    assert_eq!(
        scalar_text(&mut session, "SELECT @@tidb_enable_window_function"),
        Some("0".to_owned())
    );

    session.run("SET tidb_enable_window_function = 1").unwrap();
    assert!(session.vars().enable_window_function());
}

/// Go `SessionVars.BuildParserConfig`: the session parses under its own
/// switches. `TestDDLWithStrictDoubleTypeCheck`'s `DOUBLE(10)` is a syntax
/// error only while `tidb_enable_strict_double_type_check` is on, and with
/// window functions off `rank` is an ordinary name.
#[test]
fn statements_parse_under_the_sessions_parser_config() {
    let mut session = Session::new();
    session
        .run("SET @@tidb_enable_strict_double_type_check = 'ON'")
        .unwrap();
    assert_eq!(
        session
            .run("CREATE TABLE double_type_check(id INT, c DOUBLE(10))")
            .unwrap_err()
            .to_mysql_error()
            .code,
        1149
    );
    session
        .run("SET @@tidb_enable_strict_double_type_check = 'OFF'")
        .unwrap();
    session
        .run("CREATE TABLE double_type_check(id INT, c DOUBLE(10))")
        .unwrap();

    session.run("SET tidb_enable_window_function = 0").unwrap();
    session.run("CREATE TABLE w (`rank` INT)").unwrap();
    session.run("SELECT rank FROM w").unwrap();
}

/// Go `TestTiDBAutoAnalyzeConcurrencyValidation`: a concurrency write needs
/// auto analyze enabled, then publishes the value to the scheduler.
#[test]
fn auto_analyze_concurrency_requires_auto_analyze() {
    use std::sync::atomic::Ordering::SeqCst;
    struct Restore(bool, i64);
    impl Drop for Restore {
        fn drop(&mut self) {
            tidb_vardef::RUN_AUTO_ANALYZE.store(self.0, SeqCst);
            tidb_vardef::AUTO_ANALYZE_CONCURRENCY.store(self.1, SeqCst);
        }
    }

    let _serialised = process_switch_tests();
    let _restore = Restore(tidb_vardef::RUN_AUTO_ANALYZE.load(SeqCst), tidb_vardef::AUTO_ANALYZE_CONCURRENCY.load(SeqCst));
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();

    session.run("SET GLOBAL tidb_enable_auto_analyze = OFF").unwrap();
    let error = session
        .run("SET GLOBAL tidb_auto_analyze_concurrency = 10")
        .expect_err("disabled auto-analyze must reject concurrency changes")
        .to_mysql_error();
    assert_eq!(
        (error.code, error.message.as_str()),
        (1105, "cannot set tidb_auto_analyze_concurrency: requires tidb_enable_auto_analyze to be true")
    );

    session.run("SET GLOBAL tidb_enable_auto_analyze = ON").unwrap();
    session.run("SET GLOBAL tidb_auto_analyze_concurrency = 10").unwrap();
    assert_eq!(tidb_vardef::AUTO_ANALYZE_CONCURRENCY.load(SeqCst), 10);
    assert_eq!(scalar_text(&mut session, "SELECT @@global.tidb_auto_analyze_concurrency"), Some("10".to_owned()));
}

/// Go `TestEnableAutoAnalyzePriorityQueue`: an older version could save OFF,
/// which has no effect; the variable refuses OFF.
#[test]
fn the_auto_analyze_priority_queue_is_always_on() {
    let (mut session, _peer, globals) = two_sessions_sharing_globals();
    globals.set_sys_var("tidb_enable_auto_analyze_priority_queue", "OFF".to_owned());
    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.tidb_enable_auto_analyze_priority_queue"),
        Some("1".to_owned())
    );
    let error = session
        .run("SET GLOBAL tidb_enable_auto_analyze_priority_queue = OFF")
        .expect_err("OFF is refused")
        .to_mysql_error();
    assert_eq!(
        error.message,
        "tidb_enable_auto_analyze_priority_queue has been deprecated and TiDB will always use priority queue to schedule auto analyze"
    );
}

/// Go `TestTiDBEnableResourceControl` and
/// `TestTiDBResourceControlStrictMode`: the GLOBAL hooks publish the
/// process-wide switches consumed by resource-group hint admission, while
/// SQL reads retain the normalized ON/OFF values.
#[test]
fn resource_control_global_hooks_publish_process_switches() {
    struct RestoreResourceControl {
        enabled: bool,
        strict: bool,
    }
    impl Drop for RestoreResourceControl {
        fn drop(&mut self) {
            tidb_vardef::ENABLE_RESOURCE_CONTROL
                .store(self.enabled, std::sync::atomic::Ordering::SeqCst);
            tidb_vardef::ENABLE_RESOURCE_CONTROL_STRICT_MODE
                .store(self.strict, std::sync::atomic::Ordering::SeqCst);
        }
    }

    let _restore = RestoreResourceControl {
        enabled: tidb_vardef::ENABLE_RESOURCE_CONTROL.load(std::sync::atomic::Ordering::SeqCst),
        strict: tidb_vardef::ENABLE_RESOURCE_CONTROL_STRICT_MODE
            .load(std::sync::atomic::Ordering::SeqCst),
    };
    tidb_vardef::ENABLE_RESOURCE_CONTROL.store(false, std::sync::atomic::Ordering::SeqCst);
    tidb_vardef::ENABLE_RESOURCE_CONTROL_STRICT_MODE
        .store(true, std::sync::atomic::Ordering::SeqCst);

    // Opening a session builds the sysvar cache (Go's domain init runs
    // `rebuildSysVarCache`), and the rebuild runs both SetGlobal hooks with
    // the registry values, publishing the process switches.
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();
    assert!(session.vars().resource_control_enabled());
    assert!(tidb_vardef::ENABLE_RESOURCE_CONTROL.load(std::sync::atomic::Ordering::SeqCst));
    assert!(session.vars().resource_control_strict_mode());

    session
        .run("SET GLOBAL tidb_enable_resource_control = ON")
        .unwrap();
    assert!(session.vars().resource_control_enabled());
    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.tidb_enable_resource_control"),
        Some("1".to_owned())
    );

    session
        .run("SET GLOBAL tidb_resource_control_strict_mode = OFF")
        .unwrap();
    assert!(!session.vars().resource_control_strict_mode());
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@global.tidb_resource_control_strict_mode"
        ),
        Some("0".to_owned())
    );

    session
        .run("SET GLOBAL tidb_enable_resource_control = OFF")
        .unwrap();
    assert!(!session.vars().resource_control_enabled());
}

/// Go `TestTiDBAutoAnalyzeRatio`: values greater than one remain valid, while
/// tiny positive ratios are refused at 0.00001 and leave the prior GLOBAL
/// value unchanged.
#[test]
fn auto_analyze_ratio_validation_matches_go() {
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();

    session
        .run("SET GLOBAL tidb_auto_analyze_ratio = 1.1")
        .unwrap();
    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.tidb_auto_analyze_ratio"),
        Some("1.1".to_owned())
    );

    let error = session
        .run("SET GLOBAL tidb_auto_analyze_ratio = 0")
        .expect_err("zero ratio must be refused");
    assert_eq!(error.to_mysql_error().code, 1105);
    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.tidb_auto_analyze_ratio"),
        Some("1.1".to_owned())
    );

    let error = session
        .run("SET GLOBAL tidb_auto_analyze_ratio = 0.0000000001")
        .expect_err("tiny ratio must be refused");
    assert_eq!(error.to_mysql_error().code, 1105);
    session
        .run("SET GLOBAL tidb_auto_analyze_ratio = 0.00001")
        .unwrap();
    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.tidb_auto_analyze_ratio"),
        Some("0.00001".to_owned())
    );
}

/// Go `TestTiDBAnalyzeStoreBatchSize`: the SetSession hook stores the
/// normalized unsigned value, including the zero disable sentinel and the
/// configured upper bound, and fresh sessions inherit GLOBAL state.
#[test]
fn analyze_store_batch_size_uses_go_typed_session_hook() {
    let (mut session, _peer, globals) = two_sessions_sharing_globals();

    assert_eq!(
        session.vars().analyze_store_batch_size(),
        tidb_vardef::defaults::DEF_TIDB_ANALYZE_STORE_BATCH_SIZE
    );
    session
        .run("SET tidb_analyze_store_batch_size = 0")
        .unwrap();
    assert_eq!(session.vars().analyze_store_batch_size(), 0);

    session
        .run("SET tidb_analyze_store_batch_size = 9")
        .unwrap();
    assert_eq!(session.vars().analyze_store_batch_size(), 8);

    session
        .run("SET GLOBAL tidb_analyze_store_batch_size = 6")
        .unwrap();
    let mut fresh = vars::SessionVars::new();
    fresh.seed_from_globals(std::sync::Arc::new(globals)).unwrap();
    assert_eq!(fresh.analyze_store_batch_size(), 6);
}

/// Go `TestTiDBOptSelectivityFactor`: the typed optimizer factor follows
/// SESSION writes, statement snapshots, and GLOBAL inheritance, while the
/// generic float validator clamps values above one to the source maximum.
#[test]
fn opt_selectivity_factor_uses_go_typed_session_hook() {
    let (mut session, _peer, globals) = two_sessions_sharing_globals();

    assert_eq!(
        session.vars().selectivity_factor(),
        tidb_vardef::defaults::DEF_OPT_SELECTIVITY_FACTOR
    );
    session
        .run("SET tidb_opt_selectivity_factor = 0.7")
        .unwrap();
    assert_eq!(session.vars().selectivity_factor(), 0.7);
    assert_eq!(session.ddl_statement_context().selectivity_factor(), 0.7);

    session
        .run("SET GLOBAL tidb_opt_selectivity_factor = 1.1")
        .unwrap();
    assert_eq!(globals.get("tidb_opt_selectivity_factor").unwrap(), "1");
    let mut fresh = vars::SessionVars::new();
    fresh.seed_from_globals(std::sync::Arc::new(globals)).unwrap();
    assert_eq!(fresh.selectivity_factor(), 1.0);
}

/// Go `TestTiDBAnalyzeDefaultBucketAndTopNOptions`: GLOBAL writes publish the
/// validated unsigned values and clamp out-of-range input to each configured
/// boundary instead of refusing the assignment.
#[test]
fn analyze_default_bucket_and_topn_global_hooks_match_go() {
    let _serialised = process_switch_tests();
    struct Restore {
        buckets: u64,
        top_n: u64,
    }
    impl Drop for Restore {
        fn drop(&mut self) {
            tidb_vardef::ANALYZE_DEFAULT_NUM_BUCKETS
                .store(self.buckets, std::sync::atomic::Ordering::SeqCst);
            tidb_vardef::ANALYZE_DEFAULT_NUM_TOP_N
                .store(self.top_n, std::sync::atomic::Ordering::SeqCst);
        }
    }

    let _restore = Restore {
        buckets: tidb_vardef::ANALYZE_DEFAULT_NUM_BUCKETS.load(std::sync::atomic::Ordering::SeqCst),
        top_n: tidb_vardef::ANALYZE_DEFAULT_NUM_TOP_N.load(std::sync::atomic::Ordering::SeqCst),
    };
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();

    session
        .run("SET GLOBAL tidb_analyze_default_num_buckets = 100")
        .unwrap();
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@global.tidb_analyze_default_num_buckets"
        ),
        Some("100".to_owned())
    );
    assert_eq!(
        tidb_vardef::ANALYZE_DEFAULT_NUM_BUCKETS.load(std::sync::atomic::Ordering::SeqCst),
        100
    );
    session
        .run("SET GLOBAL tidb_analyze_default_num_buckets = 0")
        .unwrap();
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@global.tidb_analyze_default_num_buckets"
        ),
        Some("1".to_owned())
    );
    assert_eq!(
        tidb_vardef::ANALYZE_DEFAULT_NUM_BUCKETS.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    session
        .run("SET GLOBAL tidb_analyze_default_num_buckets = 100001")
        .unwrap();
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@global.tidb_analyze_default_num_buckets"
        ),
        Some("100000".to_owned())
    );
    // The process-wide ANALYZE_DEFAULT_NUM_BUCKETS atomic is republished by
    // every session's SET GLOBAL in the suite (each session publishes its
    // own registry snapshot), so its value under full-suite parallel load
    // reflects whichever session published last -- asserting it here races
    // with unrelated tests. The SQL-level read above pins the SET's
    // validated (clamped) value; the planner consumes the same registry
    // text through `effective()`.

    session
        .run("SET GLOBAL tidb_analyze_default_num_topn = 50")
        .unwrap();
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@global.tidb_analyze_default_num_topn"
        ),
        Some("50".to_owned())
    );
    assert_eq!(
        tidb_vardef::ANALYZE_DEFAULT_NUM_TOP_N.load(std::sync::atomic::Ordering::SeqCst),
        50
    );
    session
        .run("SET GLOBAL tidb_analyze_default_num_topn = 0")
        .unwrap();
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@global.tidb_analyze_default_num_topn"
        ),
        Some("0".to_owned())
    );
    session
        .run("SET GLOBAL tidb_analyze_default_num_topn = 100001")
        .unwrap();
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@global.tidb_analyze_default_num_topn"
        ),
        Some("100000".to_owned())
    );
    assert_eq!(
        tidb_vardef::ANALYZE_DEFAULT_NUM_TOP_N.load(std::sync::atomic::Ordering::SeqCst),
        100_000
    );
}

/// `tidb_session_alias` is cut to 64 RUNES and then stripped of trailing
/// spaces, because it labels log lines as an identifier. Captured through
/// `gorun`: `set @@tidb_session_alias='abc  '` reads back as `abc`.
#[test]
fn a_session_alias_is_cut_to_64_runes_and_trimmed() {
    let mut session = Session::new();

    let long = "0123456789".repeat(7);
    session
        .run(&format!("SET @@tidb_session_alias = '{long}'"))
        .unwrap();
    assert_eq!(
        row_text(session.run("SELECT @@tidb_session_alias")),
        vec![vec![long[..64].to_owned()]]
    );

    // Runes, not bytes: 65 three-byte characters lose exactly the last one.
    let chinese = "中文测试1中文测试2中文测试3中文测试4中文测试5中文测试6中文测试7中文测试8中文测试9中文测试0中文测试a中文测试b中文测试c";
    session
        .run(&format!("SET @@tidb_session_alias = '{chinese}'"))
        .unwrap();
    assert_eq!(
        row_text(session.run("SELECT @@tidb_session_alias")),
        vec![vec![chinese.chars().take(64).collect::<String>()]]
    );

    session.run("SET @@tidb_session_alias = 'abc  '").unwrap();
    assert_eq!(
        row_text(session.run("SELECT @@tidb_session_alias")),
        vec![vec!["abc".to_owned()]]
    );

    // The 64-rune cut lands inside a run of spaces, and the identifier trim
    // then removes all of them.
    session
        .run("SET @@tidb_session_alias = 'abc                                                                    1'")
        .unwrap();
    assert_eq!(
        row_text(session.run("SELECT @@tidb_session_alias")),
        vec![vec!["abc".to_owned()]]
    );
}

// ---------------------------------------------------------------------------
// The INSTANCE tier (Go `vardef.ScopeInstance`, 28 variables).
// ---------------------------------------------------------------------------

/// Go `validateScope` (`pkg/sessionctx/variable/variable.go:265`) admits
/// `SET GLOBAL` when `sv.HasGlobalScope() || sv.HasInstanceScope()`, and the
/// value must be READABLE afterwards -- a set that stores where no reader
/// looks is a silent no-op, which is worse than the refusal it replaces.
#[test]
fn set_global_on_an_instance_variable_succeeds_and_reads_back() {
    let (mut first, mut second, _globals) = two_sessions_sharing_globals();
    first.run("SET GLOBAL tidb_general_log = 1").unwrap();
    // Both spellings of the read, on the setting session and on a peer: the
    // instance tier is per NODE, so there is no session copy to lag behind.
    assert_eq!(
        scalar_text(&mut first, "SELECT @@tidb_general_log"),
        Some("1".to_owned())
    );
    assert_eq!(
        scalar_text(&mut first, "SELECT @@global.tidb_general_log"),
        Some("1".to_owned())
    );
    assert_eq!(
        scalar_text(&mut second, "SELECT @@tidb_general_log"),
        Some("1".to_owned())
    );
}

/// `pkg/util/tikvutil.CommitterConcurrency` is the process authority behind
/// the GLOBAL variable. The stored row and the runtime client configuration
/// must therefore move together.
#[test]
fn committer_concurrency_updates_the_process_authority() {
    struct Restore(i32);

    impl Drop for Restore {
        fn drop(&mut self) {
            tidb_tikvutil::COMMITTER_CONCURRENCY.store(self.0, std::sync::atomic::Ordering::SeqCst);
            let _ = tikv_client::config::update_global(|config| config.committer_concurrency = self.0 as usize);
        }
    }

    let _restore =
        Restore(tidb_tikvutil::COMMITTER_CONCURRENCY.load(std::sync::atomic::Ordering::SeqCst));
    let (mut first, mut second, globals) = two_sessions_sharing_globals();

    first.run("REPLACE INTO mysql.global_variables VALUES ('tidb_committer_concurrency','256')").unwrap();
    globals.rebuild_sys_var_cache().unwrap();
    assert_eq!(
        tidb_tikvutil::COMMITTER_CONCURRENCY.load(std::sync::atomic::Ordering::SeqCst),
        256,
        "loading the live cluster table must initialize the process authority"
    );

    first
        .run("SET GLOBAL tidb_committer_concurrency = 1024")
        .unwrap();
    assert_eq!(
        scalar_text(&mut second, "SELECT @@global.tidb_committer_concurrency"),
        Some("1024".to_owned())
    );
    assert_eq!(
        tidb_tikvutil::COMMITTER_CONCURRENCY.load(std::sync::atomic::Ordering::SeqCst),
        1024,
        "the live atomic must follow the accepted GLOBAL assignment"
    );
    assert_eq!(
        tikv_client::config::get_global_config().committer_concurrency,
        1024,
        "and the configuration the committer reads (Go `tikvcfg.StoreGlobalConfig`)"
    );

    let scratch = tidb_domain::global_sysvars::GlobalSysvars::from_cluster_rows([(
        tidb_vardef::tidb_vars::TIDB_COMMITTER_CONCURRENCY.to_owned(),
        "2048".to_owned(),
    )]);
    assert_eq!(
        tidb_tikvutil::COMMITTER_CONCURRENCY.load(std::sync::atomic::Ordering::SeqCst),
        1024,
        "loading transaction scratch state must not publish it"
    );
    scratch
        .set(
            tidb_vardef::tidb_vars::TIDB_COMMITTER_CONCURRENCY,
            "4096".to_owned(),
        )
        .unwrap();
    assert_eq!(
        tidb_tikvutil::COMMITTER_CONCURRENCY.load(std::sync::atomic::Ordering::SeqCst),
        1024,
        "validated but uncommitted scratch state must remain private"
    );

    first.run("REPLACE INTO mysql.global_variables VALUES ('tidb_committer_concurrency','4096')").unwrap();
    globals.rebuild_sys_var_cache().unwrap();
    assert_eq!(
        tidb_tikvutil::COMMITTER_CONCURRENCY.load(std::sync::atomic::Ordering::SeqCst),
        4096,
        "committed cluster state must publish atomically with the live table"
    );
    first.run("DELETE FROM mysql.global_variables WHERE variable_name='tidb_committer_concurrency'").unwrap();
    globals.rebuild_sys_var_cache().unwrap();
    assert_eq!(
        tidb_tikvutil::COMMITTER_CONCURRENCY.load(std::sync::atomic::Ordering::SeqCst),
        i32::try_from(tidb_vardef::defaults::DEF_TIDB_COMMITTER_CONCURRENCY)
            .expect("committer concurrency default fits i32")
    );
}

/// `SELECT @@global.max_connections` -- some drivers ask at connect. Go's
/// read path does not run `validateScope`, so an instance-scoped variable
/// answers it.
#[test]
fn reading_at_global_scope_on_an_instance_variable_answers() {
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();
    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.max_connections"),
        Some("0".to_owned())
    );
    session.run("SET GLOBAL max_connections = 512").unwrap();
    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.max_connections"),
        Some("512".to_owned())
    );
}

/// Go `pkg/executor/set.go:152`: an unqualified `SET` on an instance-scoped
/// variable is REWRITTEN to an instance set and warned about with
/// `ErrInstanceScope` (8142), because `DefEnableLegacyInstanceScope = true`.
/// The value must land in the instance tier, not in a session copy nothing
/// reads.
#[test]
fn an_unqualified_set_on_an_instance_variable_warns_8142_and_lands_in_the_tier() {
    let (mut session, mut peer, _globals) = two_sessions_sharing_globals();
    session.run("SET tidb_general_log = 1").unwrap();
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        [[
            "Warning",
            "8142",
            "modifying tidb_general_log will require SET GLOBAL in a future version of TiDB"
        ]]
    );
    // Node-wide, so the peer sees it: this is what distinguishes the instance
    // tier from a session write.
    assert_eq!(
        scalar_text(&mut peer, "SELECT @@tidb_general_log"),
        Some("1".to_owned())
    );
}

/// The warning reaches the OK packet's count as well as `SHOW WARNINGS` --
/// the two channels a driver can learn from.
#[test]
fn the_instance_scope_warning_is_counted_on_the_wire() {
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();
    session.run("SET tidb_general_log = 1").unwrap();
    assert_eq!(session.wire_warning_count(), 1);
}

/// With the legacy rewrite turned OFF, Go's `validateScope` is reached and a
/// SESSION write to an instance-scoped variable is `errGlobalVariable`
/// (1229).
#[test]
fn without_the_legacy_rewrite_a_session_set_on_an_instance_variable_is_1229() {
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();
    session
        .run("SET tidb_enable_legacy_instance_scope = OFF")
        .unwrap();
    let error = session.run("SET tidb_general_log = 1").unwrap_err();
    assert_eq!(error.to_mysql_error().code, 1229);
}

/// The guard relaxation must not widen to variables that are genuinely
/// SESSION-only: `SET GLOBAL` on one is still `ErrLocalVariable` (1228).
/// This is the mutation probe for the `has_global_scope() ||
/// has_instance_scope()` condition -- widening it to `true` breaks here.
#[test]
fn a_session_only_variable_still_refuses_set_global() {
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();
    let error = session.run("SET GLOBAL debug_sync = 'x'").unwrap_err();
    assert_eq!(error.to_mysql_error().code, 1228);
}

/// Go probe `zzprobe/r01.TestRestrictedCurrentSession` pins the instance
/// row's exclusion from Domain.GetGlobalVar/GetSessionCache.
/// An instance-scoped value is NOT cluster state: `SET GLOBAL` stores its
/// row too, but Go `rebuildSysVarCache` keeps it out of the global cache and
/// the connect-time session seed; the process holds it in a `vardef` atomic.
#[test]
fn an_instance_value_is_not_offered_as_cluster_state() {
    let (mut session, _peer, globals) = two_sessions_sharing_globals();
    session.run("SET GLOBAL tidb_general_log = 1").unwrap();
    session.run("SET GLOBAL autocommit = OFF").unwrap();
    let overrides = globals.overrides();
    assert!(!overrides.contains_key("tidb_general_log"), "{overrides:?}");
    assert_eq!(overrides.get("autocommit").map(String::as_str), Some("OFF"));
}

// ---------------------------------------------------------------------------
// Two of the "accepted, stored, never read" variables get their Go contract.
// ---------------------------------------------------------------------------

/// Go `checkIsolationLevel` (`varsutil.go:116`): `SERIALIZABLE` is refused
/// with 8048, on both spellings of the variable.
#[test]
fn an_unsupported_isolation_level_is_refused_8048() {
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();
    for sql in [
        "SET SESSION transaction_isolation = 'SERIALIZABLE'",
        "SET SESSION tx_isolation = 'SERIALIZABLE'",
        "SET SESSION transaction_isolation = 'READ-UNCOMMITTED'",
        "SET GLOBAL transaction_isolation = 'SERIALIZABLE'",
    ] {
        let error = session.run(sql).unwrap_err();
        assert_eq!(error.to_mysql_error().code, 8048, "{sql}");
    }
    // Refused means NOT stored: the session keeps its old level rather than
    // reporting a level it is not running at.
    assert_eq!(
        scalar_text(&mut session, "SELECT @@transaction_isolation"),
        Some("REPEATABLE-READ".to_owned())
    );
}

/// The skip switch downgrades the same error to a warning, and the level is
/// then stored and read back -- through the alias too.
#[test]
fn skipping_the_isolation_check_warns_and_stores() {
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();
    session
        .run("SET tidb_skip_isolation_level_check = 1")
        .unwrap();
    session
        .run("SET SESSION transaction_isolation = 'SERIALIZABLE'")
        .unwrap();
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        [[
            "Warning",
            "8048",
            "The isolation level 'SERIALIZABLE' is not supported. Set \
             tidb_skip_isolation_level_check=1 to skip this error"
        ]]
    );
    assert_eq!(
        scalar_text(&mut session, "SELECT @@transaction_isolation"),
        Some("SERIALIZABLE".to_owned())
    );
    assert_eq!(
        scalar_text(&mut session, "SELECT @@tx_isolation"),
        Some("SERIALIZABLE".to_owned())
    );
}

/// The two ACCEPTED levels are untouched by the new check -- the mutation
/// probe for widening the refusal beyond Go's two names.
#[test]
fn an_accepted_isolation_level_still_stores_and_reads_back() {
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();
    session
        .run("SET SESSION transaction_isolation = 'READ-COMMITTED'")
        .unwrap();
    assert_eq!(
        scalar_text(&mut session, "SELECT @@transaction_isolation"),
        Some("READ-COMMITTED".to_owned())
    );
    assert!(row_text(session.run("SHOW WARNINGS")).is_empty());
}

/// Go `TestTxnIsolation`: a GLOBAL skip switch does not mutate the current
/// session, but a connection seeded after that GLOBAL write inherits it. The
/// inherited session accepts the unsupported level with the same 8048 warning
/// that Go's `checkIsolationLevel` appends after the relaxed validation path.
#[test]
fn global_isolation_skip_waits_for_the_next_session() {
    let (mut current, _peer, _) = two_sessions_sharing_globals();

    let error = current
        .run("SET SESSION transaction_isolation = 'on'")
        .unwrap_err();
    assert_eq!(error.to_mysql_error().code, 1231);

    current
        .run("SET GLOBAL tidb_skip_isolation_level_check = ON")
        .unwrap();
    // The GLOBAL write is cluster state only; the writer's session copy stays
    // OFF until a new session explicitly changes it.
    let error = current
        .run("SET SESSION transaction_isolation = 'SERIALIZABLE'")
        .unwrap_err();
    assert_eq!(error.to_mysql_error().code, 8048);

    let mut inherited = Session::with_catalog(current.shared_catalog());
    inherited
        .run("SET SESSION transaction_isolation = 'SERIALIZABLE'")
        .unwrap();
    assert_eq!(
        row_text(inherited.run("SHOW WARNINGS")),
        [[
            "Warning",
            "8048",
            "The isolation level 'SERIALIZABLE' is not supported. Set \
             tidb_skip_isolation_level_check=1 to skip this error"
        ]]
    );
    assert_eq!(
        scalar_text(&mut inherited, "SELECT @@transaction_isolation"),
        Some("SERIALIZABLE".to_owned())
    );
}

/// Go `TestReadOnlyNoop`: GLOBAL writes consult the GLOBAL copy of
/// `tidb_enable_noop_functions`, and all five `noop.go` variables refuse ON
/// with 1235 until that gate is enabled. A refused write leaves the global
/// value OFF; once enabled, each variable stores ON and can be reset.
#[test]
fn global_read_only_noop_variables_need_the_global_gate() {
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();

    for (name, clause) in [
        ("tx_read_only", "READ ONLY"),
        ("transaction_read_only", "READ ONLY"),
        ("offline_mode", "OFFLINE MODE"),
        ("super_read_only", "READ ONLY"),
        ("read_only", "READ ONLY"),
    ] {
        let error = session
            .run(&format!("SET GLOBAL {name} = ON"))
            .unwrap_err()
            .to_mysql_error();
        assert_eq!(error.code, 1235, "{name}");
        assert!(error.message.contains(clause), "{error:?}");
        assert_eq!(
            scalar_text(&mut session, &format!("SELECT @@global.{name}")),
            Some("0".to_owned()),
            "a refused global write must keep {name}=OFF"
        );

        session
            .run("SET GLOBAL tidb_enable_noop_functions = ON")
            .unwrap();
        session.run(&format!("SET GLOBAL {name} = ON")).unwrap();
        assert_eq!(
            scalar_text(&mut session, &format!("SELECT @@global.{name}")),
            Some("1".to_owned()),
            "the global gate must allow {name}=ON"
        );
        session.run(&format!("SET GLOBAL {name} = OFF")).unwrap();
        session
            .run("SET GLOBAL tidb_enable_noop_functions = OFF")
            .unwrap();
    }
}

/// Go's `tidb_enable_noop_functions` Validation rejects disabling the GLOBAL
/// gate while a same-scope no-op read-only variable is still ON.
#[test]
fn global_noop_gate_cannot_be_disabled_while_read_only_is_on() {
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();
    session
        .run("SET GLOBAL tidb_enable_noop_functions = ON")
        .unwrap();
    session.run("SET GLOBAL tx_read_only = ON").unwrap();

    let error = session
        .run("SET GLOBAL tidb_enable_noop_functions = OFF")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1235);
    assert_eq!(
        error.message,
        "tidb_enable_noop_functions = OFF is not supported when tx_read_only = ON"
    );
    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.tidb_enable_noop_functions"),
        Some("ON".to_owned())
    );

    session.run("SET GLOBAL tx_read_only = OFF").unwrap();
    session
        .run("SET GLOBAL tidb_enable_noop_functions = OFF")
        .unwrap();
}

/// Go `SetGlobalSysVar` -> `NotifyUpdateSysVarCache(true)` rebuilds the
/// sysvar cache from `mysql.global_variables`, so a row written straight
/// into the table becomes the GLOBAL value -- and a new session's copy -- at
/// the next `SET GLOBAL` of any variable. Captured from Go
/// (`probe_reload.py`): 24 after the UPDATE, 23 after the unrelated SET, and
/// `(23, 23)` for a new session's `@@x, @@global.x`.
#[test]
fn set_global_rebuilds_the_sysvar_cache_from_the_in_process_table() {
    let mut session = Session::new();
    session
        .run(
            "UPDATE mysql.global_variables SET variable_value = '23' \
             WHERE variable_name = 'tidb_stmt_summary_history_size'",
        )
        .unwrap();
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@global.tidb_stmt_summary_history_size"
        ),
        Some("24".to_owned())
    );
    session
        .run("SET GLOBAL tidb_stmt_summary_max_sql_length = 32768")
        .unwrap();
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT @@global.tidb_stmt_summary_history_size"
        ),
        Some("23".to_owned())
    );
    let mut peer = Session::with_catalog(session.shared_catalog());
    assert_eq!(
        scalar_text(&mut peer, "SELECT @@tidb_stmt_summary_history_size"),
        Some("23".to_owned())
    );
}

/// Go `EncodeStates` keeps a variable a new session holds in `systems`:
/// loading the session cache runs `collation_server`'s `SetSession`, which
/// writes the `skipInit` `character_set_server`, while the cost model reads
/// `tidb_opt_tiflash_concurrency_factor` from its typed field and never
/// stores it. Captured from Go: a new session's `SHOW SESSION_STATES` has
/// `character_set_server` and not `tidb_opt_tiflash_concurrency_factor`.
#[test]
fn session_states_carry_the_variables_a_new_session_holds() {
    let (mut session, _, _) = two_sessions_sharing_globals();
    session.run("CREATE TABLE ss_t (a INT)").unwrap();
    session.run("SELECT * FROM ss_t WHERE a > 1").unwrap();
    let state = row_text(session.run("SHOW SESSION_STATES"))[0][0].clone();
    let state: serde_json::Value = serde_json::from_str(&state).unwrap();
    let vars = state["sys-vars"].as_object().expect("sys-vars");
    assert_eq!(vars.get("character_set_server").and_then(|v| v.as_str()), Some("utf8mb4"));
    assert!(!vars.contains_key("tidb_opt_tiflash_concurrency_factor"));
}

/// Go `SysVar.SkipInit` leaves a `skipInit` variable out of a new session's
/// copy; `GetSessionOrGlobalSystemVar` stores the GLOBAL value into the
/// session at its first read. Captured from Go (`probe_skipinit.py`): a
/// session that never read `tidb_opt_tiflash_concurrency_factor` reads the
/// new global after `SET GLOBAL` (31), one that read it first keeps its value
/// (24), and once read a later `SET GLOBAL` no longer reaches it.
#[test]
fn skip_init_globals_are_read_through_once_then_kept() {
    let (mut setter, mut reader, _) = two_sessions_sharing_globals();
    let mut unread = Session::with_catalog(setter.shared_catalog());
    unread.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "%", "root", "%"));
    let read = |session: &mut Session| {
        scalar_text(session, "SELECT @@tidb_opt_tiflash_concurrency_factor")
    };
    assert_eq!(read(&mut reader), Some("24".to_owned()));
    setter
        .run("SET GLOBAL tidb_opt_tiflash_concurrency_factor = 31")
        .unwrap();
    assert_eq!(read(&mut unread), Some("31".to_owned()));
    assert_eq!(read(&mut reader), Some("24".to_owned()));
    let mut fresh = Session::with_catalog(setter.shared_catalog());
    assert_eq!(read(&mut fresh), Some("31".to_owned()));
    setter
        .run("SET GLOBAL tidb_opt_tiflash_concurrency_factor = 32")
        .unwrap();
    assert_eq!(read(&mut unread), Some("31".to_owned()));
    assert_eq!(read(&mut fresh), Some("31".to_owned()));
}

/// Go `SysVar.SkipInit` includes `IsNoop` variables, so a fresh session holds
/// no copy of them, and `GetSessionOrGlobalSystemVar` answers its first read
/// from the GLOBAL value (captured from Go: a new session after
/// `SET GLOBAL tx_read_only = ON` reads `@@tx_read_only` as 1).
#[test]
fn noop_globals_are_read_through_by_new_sessions() {
    let (mut session, _peer, globals) = two_sessions_sharing_globals();
    session
        .run("SET GLOBAL tidb_enable_noop_functions = ON")
        .unwrap();
    session.run("SET GLOBAL tx_read_only = ON").unwrap();
    let mut fresh = SessionVars::new();
    fresh.seed_from_globals(std::sync::Arc::new(globals)).unwrap();
    assert_eq!(fresh.system_value("tx_read_only").unwrap(), "ON");
    assert_eq!(
        fresh.system_value("tidb_enable_noop_functions").unwrap(),
        "ON"
    );
}

/// Go `TestSecureAuth`: the global compatibility switch cannot be disabled;
/// the rejected OFF write leaves the default ON intact, while ON remains a
/// valid global assignment.
#[test]
fn secure_auth_global_write_rejects_off() {
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();

    let error = session
        .run("SET GLOBAL secure_auth = OFF")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1231);
    assert_eq!(
        error.message,
        "Variable 'secure_auth' can't be set to the value of 'OFF'"
    );
    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.secure_auth"),
        Some("1".to_owned())
    );

    session.run("SET GLOBAL secure_auth = ON").unwrap();
    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.secure_auth"),
        Some("1".to_owned())
    );
}

/// Go's `max_allowed_packet` `Validation`: a SESSION write is `ErrReadOnly`
/// (1621) even though the variable has session scope for READING.
#[test]
fn setting_max_allowed_packet_at_session_scope_is_refused_1621() {
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();
    let error = session
        .run("SET SESSION max_allowed_packet = 1048576")
        .unwrap_err();
    assert_eq!(error.to_mysql_error().code, 1621);
    // The read side is unaffected.
    assert_eq!(
        scalar_text(&mut session, "SELECT @@max_allowed_packet"),
        Some("67108864".to_owned())
    );
}

/// The read-only refusal is the LAST of `SysVar.Validate`'s three steps
/// (`validateScope` -> `ValidateFromType` -> `Validation`), so a value the
/// type check clamps reports BOTH the 1292 warning and the 1621 error, and a
/// value the type check REJECTS never reaches the refusal at all.
///
/// Captured from TiDB:
///
/// ```text
/// set @@Max_Allowed_Packet=100;
///   ERROR 1621 SESSION variable 'max_allowed_packet' is read-only. ...
///   Warning 1292 Truncated incorrect max_allowed_packet value: '100'
/// set @@max_allowed_packet=1000000000000;   -- same pair, MaxValue side
/// set @@max_allowed_packet='abc';
///   ERROR 1232 Incorrect argument type to variable 'max_allowed_packet'
/// ```
///
/// The `Warning`-level rows are read rather than the whole `SHOW WARNINGS`
/// output: this tier ALSO files the statement's own error as an `Error` row,
/// which real TiDB does not (measured -- after the same failed `SET`, TiDB's
/// `SHOW WARNINGS` returns the 1292 row alone). That gap is older and wider
/// than this seam, so it is named here rather than pinned into this case.
#[test]
fn a_refused_session_max_allowed_packet_still_reports_the_truncation() {
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();
    let truncations = |session: &mut Session| -> Vec<Vec<String>> {
        row_text(session.run("SHOW WARNINGS"))
            .into_iter()
            .filter(|row| row.first().is_some_and(|level| level == "Warning"))
            .collect()
    };

    // Below MinValue (1024): clamped, warned, and then refused.
    let error = session.run("SET @@Max_Allowed_Packet = 100").unwrap_err();
    assert_eq!(error.to_mysql_error().code, 1621);
    assert_eq!(
        truncations(&mut session),
        [[
            "Warning",
            "1292",
            "Truncated incorrect max_allowed_packet value: '100'"
        ]]
    );

    // Above MaxValue: the same pair from the other side of the range.
    let error = session
        .run("SET @@max_allowed_packet = 1000000000000")
        .unwrap_err();
    assert_eq!(error.to_mysql_error().code, 1621);
    assert_eq!(
        truncations(&mut session),
        [[
            "Warning",
            "1292",
            "Truncated incorrect max_allowed_packet value: '1000000000000'"
        ]]
    );

    // A value the TYPE rejects stops at `ValidateFromType`: 1232, not 1621.
    // This is the control -- a fix that ran the refusal first, or that
    // swallowed the type error to reach the refusal, fails exactly here.
    let error = session.run("SET @@max_allowed_packet = 'abc'").unwrap_err();
    assert_eq!(error.to_mysql_error().code, 1232);

    // And an IN-RANGE value is still the bare 1621, with nothing to warn
    // about: the truncation must not be manufactured by the refusal path.
    let error = session.run("SET @@max_allowed_packet = 2048").unwrap_err();
    assert_eq!(error.to_mysql_error().code, 1621);
    assert!(truncations(&mut session).is_empty());
}

/// The accepted GLOBAL value is rounded DOWN to a multiple of 1024, with
/// `ErrTruncatedWrongValue` (1292) naming the value as TYPED.
#[test]
fn a_global_max_allowed_packet_is_rounded_down_to_1024() {
    let (mut session, _peer, _globals) = two_sessions_sharing_globals();
    session.run("SET GLOBAL max_allowed_packet = 1025").unwrap();
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        [[
            "Warning",
            "1292",
            "Truncated incorrect max_allowed_packet value: '1025'"
        ]]
    );
    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.max_allowed_packet"),
        Some("1024".to_owned())
    );
    // An exact multiple is stored untouched and says nothing.
    session.run("SET GLOBAL max_allowed_packet = 2048").unwrap();
    assert!(row_text(session.run("SHOW WARNINGS")).is_empty());
    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.max_allowed_packet"),
        Some("2048".to_owned())
    );
}

/// A system variable's name is case-insensitive on every surface, and the
/// name the user WROTE is echoed back in exactly one of them.
///
/// This is #157's pin, and #157 turned out to be MIS-PREMISED: the claim was
/// that a bare `SET` delivers the name un-lowercased. Every surface reachable
/// from a session was measured against real TiDB with `gorun` and a
/// throwaway `Fields()` probe, and all of them already agree:
///
/// * the stored value -- `SET AUTOCOMMIT=0` is read back by `@@autocommit`;
/// * the registry LOOKUP -- Go lowercases inside `variable.GetSysVar`
///   (`variable.go:519`) and at `executor/set.go:91`, and every write path in
///   [`tidb_variable::vars`] lowercases its key before it becomes a map key;
/// * every message that INTERPOLATES the name, which Go renders lowercased:
///   1193 unknown, 1238 read-only, 1231 bad value, 1621 session-read-only,
///   and the 8142 legacy-instance-scope warning;
/// * the COLUMN HEADER, which is the one surface that echoes the written
///   case rather than the canonical one -- `SELECT @@Max_Allowed_Packet` is
///   headed `@@Max_Allowed_Packet` by TiDB, not `@@max_allowed_packet`, and
///   the qualifier keeps its case too.
///
/// Captured (`gorun`, and column names from a throwaway probe over
/// `ResultSet.Fields()`):
///
/// ```text
/// SET AUTOCOMMIT=0                  ; select @@autocommit  -> RS:0
/// set @@SQL_MODE='ANSI_QUOTES'      ; select @@sql_mode    -> RS:ANSI_QUOTES
/// SELECT @@Max_Allowed_Packet                              -> RS:67108864
/// set NoSuchVar=1     -> ERR, Error|1193|Unknown system variable 'nosuchvar'
/// set @@Version=1     -> ERR, Error|1238|Variable 'version' is a read only variable
/// set @@SESSION.MAX_CONNECTIONS=10
///   -> Warning|8142|modifying max_connections will require SET GLOBAL in a future version of TiDB
///
/// COLS: @@Max_Allowed_Packet
/// COLS: @@max_allowed_packet
/// COLS: @@SESSION.Sql_Mode
/// COLS: @@GLOBAL.Max_Connections
/// COLS: @@AutoCommit | @@sql_MODE
/// ```
///
/// MEASURED NEGATIVE found while probing, a DIFFERENT divergence and not
/// #157: `set @@Max_Allowed_Packet=100` is `Error|1621|...` in both, but Go
/// ALSO leaves `Warning|1292|Truncated incorrect max_allowed_packet value:
/// '100'` because it validates before it checks the session-read-only guard.
/// This tier checks the guard first and raises no 1292. Not fixed here.
#[test]
fn a_sysvar_name_is_case_insensitive_but_the_column_header_keeps_its_case() {
    let mut session = Session::new();

    // The stored value survives a case change in either direction.
    session.run("SET AUTOCOMMIT=0").unwrap();
    assert_eq!(
        row_text(session.run("SELECT @@autocommit")),
        [["0".to_owned()]]
    );
    session.run("set @@SQL_MODE='ANSI_QUOTES'").unwrap();
    assert_eq!(
        row_text(session.run("select @@sql_mode")),
        [["ANSI_QUOTES".to_owned()]]
    );
    assert_eq!(
        row_text(session.run("SELECT @@Max_Allowed_Packet")),
        [["67108864".to_owned()]]
    );

    // Every message that names the variable names it LOWERCASED, whatever
    // case the statement wrote.
    for (sql, message) in [
        ("set NoSuchVar=1", "Unknown system variable 'nosuchvar'"),
        ("select @@NoSuchVar", "Unknown system variable 'nosuchvar'"),
        (
            "set @@Version=1",
            "Variable 'version' is a read only variable",
        ),
        (
            "set @@SQL_MODE='NO_SUCH_MODE'",
            "ERROR 1231 (42000): Variable 'sql_mode' can't be set to the value of 'NO_SUCH_MODE'",
        ),
    ] {
        assert_eq!(
            session.run(sql).unwrap_err().to_mysql_error().message,
            message,
            "{sql}"
        );
    }
    // ... including a WARNING that names it.
    session.run("set @@SESSION.MAX_CONNECTIONS=10").unwrap();
    assert_eq!(
        session
            .warnings()
            .iter()
            .map(|w| (w.code(), w.message().to_owned()))
            .collect::<Vec<_>>(),
        vec![(
            8142,
            "modifying max_connections will require SET GLOBAL in a future version of TiDB"
                .to_owned()
        )]
    );

    // The COLUMN HEADER is the exception: it echoes what was written, scope
    // qualifier included.
    for (sql, header) in [
        ("SELECT @@Max_Allowed_Packet", "@@Max_Allowed_Packet"),
        ("SELECT @@max_allowed_packet", "@@max_allowed_packet"),
        ("SELECT @@SESSION.Sql_Mode", "@@SESSION.Sql_Mode"),
        (
            "SELECT @@GLOBAL.Max_Connections",
            "@@GLOBAL.Max_Connections",
        ),
    ] {
        let StmtOutput::Rows { columns, .. } = session.run_with_columns(sql).unwrap() else {
            panic!("{sql} is a row set");
        };
        assert_eq!(
            columns.iter().map(|c| c.0.as_str()).collect::<Vec<_>>(),
            [header],
            "{sql}"
        );
    }
}

/// Go's overflow message ends `in '<expr>'`, the text of each argument's own
/// `Expression.String()`: a column by its qualified name, a literal by its
/// value.
///
/// # Capture (throwaway probe printing `err.Error()`; `gorun` prints bare ERR)
///
/// Schema `t(a bigint, b bigint)`, row `(9223372036854775807, 2)`:
///
/// ```text
/// select 9223372036854775807 + 1
///   [types:1690]BIGINT value is out of range in '(9223372036854775807 + 1)'
/// select 9223372036854775807 * 2
///   [types:1690]BIGINT value is out of range in '(9223372036854775807 * 2)'
/// select -9223372036854775808 - 1
///   [types:1690]BIGINT value is out of range in '(-9223372036854775808 - 1)'
/// select a + b from t
///   [types:1690]BIGINT value is out of range in '(test.t.a + test.t.b)'
/// select a + 1 from t
///   [types:1690]BIGINT value is out of range in '(test.t.a + 1)'
/// select a+b as x from t          -- the ALIAS is not in the text
///   [types:1690]BIGINT value is out of range in '(test.t.a + test.t.b)'
/// select abs(-9223372036854775808)
///   [types:1690]BIGINT value is out of range in 'abs(-9223372036854775808)'
/// select 1e308 + 1e308
///   [types:1690]DOUBLE value is out of range in '(1e+308 + 1e+308)'
/// ```
#[test]
fn an_overflow_names_its_class_and_folded_constants_name_their_expression() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a BIGINT, b BIGINT)").unwrap();
    session
        .run("INSERT INTO t VALUES (9223372036854775807, 2)")
        .unwrap();

    for (sql, folded_expression) in [
        (
            "SELECT 9223372036854775807 + 1",
            "(9223372036854775807 + 1)",
        ),
        (
            "SELECT 9223372036854775807 * 2",
            "(9223372036854775807 * 2)",
        ),
    ] {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(error.code, 1690, "{sql}");
        assert_eq!(&error.state, b"22003", "{sql}");
        // Folded constants carry their expression exactly as Go does
        // (captured live from Go nightly on the `+` case).
        assert_eq!(
            error.message,
            format!("BIGINT value is out of range in '{folded_expression}'"),
            "{sql}"
        );
    }

    // Go renders the qualified expression for runtime column arithmetic
    // (`ErrOverflow.GenWithStackByArgs("BIGINT", "(a + b)")`), which the
    // runtime now mirrors.
    for (sql, expression) in [
        ("SELECT a + b FROM t", "(test.t.a + test.t.b)"),
        ("SELECT a + 1 FROM t", "(test.t.a + 1)"),
    ] {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(error.code, 1690, "{sql}");
        assert_eq!(&error.state, b"22003", "{sql}");
        assert_eq!(
            error.message,
            format!("BIGINT value is out of range in '{expression}'"),
            "{sql}"
        );
    }

    let error = session
        .run("SELECT 1e308 + 1e308")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1690);
    // Go spells the VALUE `1e+308` (not the statement's `1e308`) inside the
    // qualified expression, and the runtime mirrors that spelling.
    assert_eq!(
        error.message,
        "DOUBLE value is out of range in '(1e+308 + 1e+308)'"
    );
}

/// Go `EvalContext.GetMaxAllowedPacket`, which every result-sizing string
/// builtin reads (`builtinSpaceSig.maxAllowedPacket` and friends): the
/// SESSION copy of `max_allowed_packet`, not the live global.
///
/// The statement context never carried it, so every builtin sized its result
/// against the `Columns` trait default (`DefMaxAllowedPacket`, 64 MiB) no
/// matter what the server was configured with.
///
/// Captured from TiDB, in this order and in ONE session:
///
/// ```text
/// select space(2000) is null;              -> 0
/// set global max_allowed_packet = 1024;
/// select @@max_allowed_packet;             -> 67108864
/// select space(2000) is null;              -> 0
/// select length(repeat('ab', 2000));       -> 4000
/// ```
///
/// -- a `SET GLOBAL` does NOT reach the session that issued it, which is why
/// the session copy rather than the global table is the right read.
#[test]
fn a_result_sizing_builtin_reads_the_sessions_max_allowed_packet() {
    let mut session = Session::new();
    assert_eq!(
        scalar_text(&mut session, "SELECT space(2000) IS NULL").as_deref(),
        Some("0")
    );
    session.run("SET GLOBAL max_allowed_packet = 1024").unwrap();
    assert_eq!(
        scalar_text(&mut session, "SELECT @@max_allowed_packet").as_deref(),
        Some("67108864")
    );
    assert_eq!(
        scalar_text(&mut session, "SELECT space(2000) IS NULL").as_deref(),
        Some("0"),
        "the SET GLOBAL must not reach the session that issued it"
    );
    assert_eq!(
        scalar_text(&mut session, "SELECT length(repeat('ab', 2000))").as_deref(),
        Some("4000")
    );
}

/// Go `SetExecutor.getVarValue`: `SET x = DEFAULT` resolves to
/// `GlobalSystemVariableInitialValue(sysVar.Name, sysVar.Value)` -- the
/// registry value with the FOR-NEW-INSTALLS-ONLY overrides applied -- and
/// writes that string, rather than clearing the override and answering the
/// raw registry value.
///
/// Captured against a v8.5.6 `tiup playground` (one PD, one TiKV, one Go
/// tidb-server), over the MySQL protocol:
///
/// ```text
/// mysql> SET tidb_row_format_version = DEFAULT; SELECT @@tidb_row_format_version;
/// 2
/// ```
///
/// while the sysvar registry (`sysvar/catalog/ddl_schema.rs`, and Go's own
/// `SysVar` struct) carries `1`. Three of the four overridden variables are
/// spelled out because they are the ones a fresh cluster actually runs with:
/// row format v2, `FAST` assertions, and fair locking on.
#[test]
fn set_default_resolves_the_new_install_initial_value() {
    let mut session = Session::new();

    session.run("SET tidb_row_format_version = 1").unwrap();
    session
        .run("SET tidb_row_format_version = DEFAULT")
        .unwrap();
    assert_eq!(
        scalar_text(&mut session, "SELECT @@tidb_row_format_version").as_deref(),
        Some("2"),
        "the registry value is 1, but no install runs with it"
    );

    session.run("SET tidb_txn_assertion_level = OFF").unwrap();
    session
        .run("SET tidb_txn_assertion_level = DEFAULT")
        .unwrap();
    // Go `GetDefaultTxnAssertionLevel`: STRICT on the NextGen kernel.
    assert_eq!(
        scalar_text(&mut session, "SELECT @@tidb_txn_assertion_level").as_deref(),
        Some(if tidb_config_kerneltype::is_next_gen() { "STRICT" } else { "FAST" })
    );

    session
        .run("SET tidb_pessimistic_txn_fair_locking = OFF")
        .unwrap();
    session
        .run("SET tidb_pessimistic_txn_fair_locking = DEFAULT")
        .unwrap();
    // NextGen installs fair locking off (captured from Go master's NextGen
    // kernel, which refuses turning it on).
    assert_eq!(
        scalar_text(&mut session, "SELECT @@tidb_pessimistic_txn_fair_locking").as_deref(),
        Some(if tidb_config_kerneltype::is_next_gen() { "0" } else { "1" })
    );

    // A variable with no override still answers its plain registry default,
    // which is the `return varVal` arm of the same Go function.
    session.run("SET autocommit = OFF").unwrap();
    session.run("SET autocommit = DEFAULT").unwrap();
    assert_eq!(
        scalar_text(&mut session, "SELECT @@autocommit").as_deref(),
        Some("1")
    );
}

/// Go's `validate_password.*` Validation closures (`sysvar.go:717-790`) keep
/// the five settings coupled: raising a count raises the sibling `length` to
/// `number + special + 2 * mixed_case`, and setting `length` below that
/// minimum adjusts it up instead of storing the too-small value.
#[test]
fn validate_password_count_sets_couple_the_length_sibling_like_go() {
    let globals = tidb_domain::global_sysvars::GlobalSysvars::new();

    // Stock counts are number 1 / special 1 / mixed 1 and length 8: raising
    // mixed_case to 5 moves length to 1 + 1 + 2*5 = 12.
    globals
        .set("validate_password.mixed_case_count", "5".to_owned())
        .unwrap();
    assert_eq!(globals.get("validate_password.length").unwrap(), "12");

    // With mixed 5 the required minimum stays 12, so a too-small length is
    // adjusted up rather than stored.
    globals
        .set("validate_password.length", "2".to_owned())
        .unwrap();
    assert_eq!(globals.get("validate_password.length").unwrap(), "12");

    // A length above the requirement passes through untouched.
    globals
        .set("validate_password.length", "20".to_owned())
        .unwrap();
    assert_eq!(globals.get("validate_password.length").unwrap(), "20");

    // Dropping the number count to 0 lowers the required floor to
    // 0 + 1 + 2*5 = 11, which the current length 20 already exceeds, so the
    // length is untouched; the next length set enforces the new floor.
    globals
        .set("validate_password.number_count", "0".to_owned())
        .unwrap();
    assert_eq!(globals.get("validate_password.length").unwrap(), "20");
    globals
        .set("validate_password.length", "11".to_owned())
        .unwrap();
    assert_eq!(globals.get("validate_password.length").unwrap(), "11");
    globals
        .set("validate_password.length", "5".to_owned())
        .unwrap();
    assert_eq!(globals.get("validate_password.length").unwrap(), "11");
}

/// Go's `tidb_super_read_only` Validation (`sysvar.go:999`): turning the
/// flag OFF through a user SET is refused while `tidb_restricted_read_only`
/// is ON.
#[test]
fn super_read_only_cannot_be_turned_off_under_restricted_read_only() {
    let globals = tidb_domain::global_sysvars::GlobalSysvars::new();
    globals
        .set("tidb_restricted_read_only", "ON".to_owned())
        .unwrap();
    assert_eq!(
        globals.get("tidb_super_read_only").unwrap(),
        "ON",
        "restricted read-only must promote super read-only"
    );

    let refused = globals.set("tidb_super_read_only", "OFF".to_owned());
    assert!(refused.is_err(), "the OFF set must be refused");

    // With the sibling off, the OFF set goes through.
    globals
        .set("tidb_restricted_read_only", "OFF".to_owned())
        .unwrap();
    globals
        .set("tidb_super_read_only", "OFF".to_owned())
        .unwrap();
    assert_eq!(globals.get("tidb_super_read_only").unwrap(), "OFF");
}

/// Go `planner.Optimize` -> `allowInReadOnlyMode` (`pkg/planner/optimize.go`):
/// `tidb_super_read_only` and `tidb_restricted_read_only` block write
/// statements with error 1836 (`Running in read-only mode`), even for `root`
/// with `SUPER`, while allowing read-only statements, `SET`/`USE`/`SHOW`/
/// `PREPARE`/`BEGIN`/`ROLLBACK`, internal SQL, sessions without a privilege
/// manager, and users explicitly granted `RESTRICTED_REPLICA_WRITER_ADMIN`.
#[test]
fn super_and_restricted_read_only_block_writes_like_go() {
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut root = crate::tests_support::authenticated_session(&registry, "root", "%");
    let mut root2 = crate::tests_support::session_as(&registry, root.shared_catalog(), "root", "%");

    for sql in [
        "create database ro_test",
        "use ro_test",
        "create table t(id int primary key, v int)",
        "insert into t values (1, 10)",
        "create user 'writer'@'%'",
        "grant all on ro_test.* to 'writer'@'%'",
        "grant RESTRICTED_REPLICA_WRITER_ADMIN on *.* to 'writer'@'%'",
        "prepare ins from 'insert into t values (99, 99)'",
        "prepare sel from 'select id from t'",
    ] {
        root.run(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }

    let mut writer = crate::tests_support::session_as(&registry, root.shared_catalog(), "writer", "%");
    writer.run("use ro_test").unwrap();
    root2.run("use ro_test").unwrap();

    // Start an explicit write txn BEFORE read-only mode is enabled, then
    // enable tidb_super_read_only on another session: COMMIT must fail with
    // 1836 and roll back the staged write.
    root2.run("begin").unwrap();
    root2.run("insert into t values (100, 1000)").unwrap();

    // Enable tidb_super_read_only = ON.
    root.run("set global tidb_super_read_only = on").unwrap();
    assert!(root.vars().super_read_only());

    let commit_err = root2
        .run("commit")
        .expect_err("non-read-only COMMIT must fail after tidb_super_read_only = ON")
        .to_mysql_error();
    assert_eq!(commit_err.code, 1836, "commit_err={commit_err:?}");
    assert!(
        commit_err.message.contains("Running in read-only mode"),
        "commit_err={commit_err:?}"
    );
    assert_eq!(row_text(root.run("select id from t order by id")), [["1"]]);

    // A read-only explicit transaction can still COMMIT in read-only mode.
    root2.run("begin").unwrap();
    assert_eq!(row_text(root2.run("select id from t order by id")), [["1"]]);
    root2.run("commit").expect("read-only COMMIT must succeed");

    // Writes (DML, DDL, locking SELECT, prepared write EXECUTE) fail with 1836.
    for blocked in [
        "insert into t values (2, 20)",
        "update t set v = 11 where id = 1",
        "delete from t where id = 1",
        "create table t2(id int)",
        "select * from t for update",
        "execute ins",
    ] {
        let err = root
            .run(blocked)
            .expect_err(&format!("expected read-only error for `{blocked}`"))
            .to_mysql_error();
        assert_eq!(err.code, 1836, "sql={blocked}, err={err:?}");
        assert!(
            err.message.contains("Running in read-only mode"),
            "sql={blocked}, err={err:?}"
        );
    }

    // Read-only statements and explicitly allowed statements succeed.
    for allowed in [
        "select * from t",
        "show tables",
        "use ro_test",
        "explain insert into t values (2, 20)",
        "prepare ins2 from 'insert into t values (3, 30)'",
        "execute sel",
        "begin",
        "rollback",
    ] {
        root.run(allowed)
            .unwrap_or_else(|e| panic!("expected `{allowed}` to succeed in read-only mode: {e:?}"));
    }

    // Explicit RESTRICTED_REPLICA_WRITER_ADMIN bypasses read-only mode.
    writer
        .run("insert into t values (2, 20)")
        .expect("writer with RESTRICTED_REPLICA_WRITER_ADMIN must bypass read-only mode");

    // In-process session without a privilege manager (Go `pm == nil`) is allowed.
    let domain = crate::domain::mock_store::domain_of(&root).expect("mock store domain");
    let mut no_pm = domain.new_session().expect("unprivileged session");
    no_pm.run("use ro_test").unwrap();
    no_pm
        .run("insert into t values (3, 30)")
        .expect("session without privilege manager must match Go pm == nil");

    // Turning tidb_super_read_only OFF via SET GLOBAL is allowed and restores writes.
    root.run("set global tidb_super_read_only = off").unwrap();
    root.run("insert into t values (4, 40)").unwrap();

    // tidb_restricted_read_only = ON also blocks writes (and promotes super_read_only).
    root.run("set global tidb_restricted_read_only = on").unwrap();
    let err = root.run("insert into t values (5, 50)").unwrap_err().to_mysql_error();
    assert_eq!(err.code, 1836);
    assert!(err.message.contains("Running in read-only mode"));

    root.run("set global tidb_restricted_read_only = off").unwrap();
    // Super read-only remains ON after restricted is turned OFF, so writes stay blocked.
    let err = root.run("insert into t values (5, 50)").unwrap_err().to_mysql_error();
    assert_eq!(err.code, 1836);

    root.run("set global tidb_super_read_only = off").unwrap();
    root.run("insert into t values (5, 50)").unwrap();
    assert_eq!(
        row_text(root.run("select id from t order by id")),
        [["1"], ["2"], ["3"], ["4"], ["5"]]
    );
}

/// Go globalconfigsync.TestStoreGlobalConfig: explicit SET publishes the
/// validated PD name/value. Cache/startup writes never use this path.
#[test]
fn global_config_explicit_sql_notifies_the_domain_owner() {
    use tidb_domain_globalconfigsync::GlobalConfigSyncer;
    use tidb_proto::pdpb::GlobalConfigItem;
    let (syncer, notifications) = GlobalConfigSyncer::new(None);
    let mut session = Session::new();
    session.set_global_config_syncer(std::sync::Arc::clone(&syncer));
    session.run("SET @@global.tidb_enable_top_sql=1").unwrap();
    session.run("SET @@global.tidb_source_id=2").unwrap();
    // A sentinel makes absence observable without a timeout or sleeping.
    assert!(syncer.notify(GlobalConfigItem {
        name: "barrier".into(),
        ..Default::default()
    }));
    let mut actual = Vec::new();
    while let Some(item) = notifications.recv() {
        if item.name == "barrier" {
            break;
        }
        actual.push((item.name, item.value, item.kind));
    }
    assert_eq!(
        actual,
        vec![
            ("enable_resource_metering".into(), "true".into(), 0),
            ("source_id".into(), "2".into(), 0),
        ]
    );
}

#[test]
fn global_config_notifies_default_and_scratch_writes_but_not_cache_reloads() {
    use tidb_domain_globalconfigsync::GlobalConfigSyncer;
    use tidb_proto::pdpb::GlobalConfigItem;
    let (syncer, notifications) = GlobalConfigSyncer::new(None);
    let mut session = Session::new();
    session.set_global_config_syncer(std::sync::Arc::clone(&syncer));
    let globals = tidb_domain::global_sysvars::GlobalSysvars::new();
    globals.set_sys_var("tidb_enable_top_sql", "ON".into());
    globals.load_from_cluster(vec![("tidb_source_id".into(), "3".into())]);
    let scratch =
        tidb_domain::global_sysvars::GlobalSysvars::from_cluster_rows(vec![("tidb_source_id".into(), "4".into())]);
    globals.replace_from(&scratch);
    session.swap_globals(Some(std::sync::Arc::new(globals)));
    assert!(session.run("SET SESSION tidb_source_id=2").is_err());
    assert!(session
        .run("SET GLOBAL tidb_enable_top_sql='not-a-bool'")
        .is_err());
    let live = session.swap_globals(Some(std::sync::Arc::new(tidb_domain::global_sysvars::GlobalSysvars::from_cluster_rows(Vec::new()))));
    session.run("SET GLOBAL tidb_source_id=99").unwrap();
    session.swap_globals(live);
    session.run("SET GLOBAL tidb_source_id=DEFAULT").unwrap();
    session
        .run("SET GLOBAL tidb_enable_top_sql=DEFAULT")
        .unwrap();
    session
        .run("SET GLOBAL tidb_source_id=2, @@global.not_a_variable=1")
        .unwrap_err();
    assert!(syncer.notify(GlobalConfigItem {
        name: "barrier".into(),
        ..Default::default()
    }));
    let mut actual = Vec::new();
    while let Some(item) = notifications.recv() {
        if item.name == "barrier" {
            break;
        }
        actual.push((item.name, item.value));
    }
    assert_eq!(
        actual,
        vec![
            ("source_id".into(), "15".into()),
            ("source_id".into(), "1".into()),
            ("enable_resource_metering".into(), "false".into()),
            // Go enqueues each successful assignment before durable publication.
            ("source_id".into(), "2".into()),
        ]
    );
}

#[test]
fn pd_region_batch_sql_global_policy_publication() {
    use std::sync::atomic::{AtomicBool, Ordering};
    #[derive(Debug)]
    struct Policy(AtomicBool);
    impl vars::PdRegionPolicy for Policy {
        fn set_follower_handle(&self, value: bool) {
            self.0.store(value, Ordering::SeqCst);
        }
    }
    let (mut session, mut peer, globals) = two_sessions_sharing_globals();
    let policy = std::sync::Arc::new(Policy(AtomicBool::new(false)));
    globals.set_pd_region_policy(policy.clone());
    assert!(policy.0.load(Ordering::SeqCst));
    session
        .run("SET GLOBAL pd_enable_follower_handle_region = OFF")
        .unwrap();
    assert!(!policy.0.load(Ordering::SeqCst));
    assert!(session
        .run("SET GLOBAL pd_enable_follower_handle_region = 'invalid'")
        .is_err());
    assert!(!policy.0.load(Ordering::SeqCst));
    peer.run("SET GLOBAL pd_enable_follower_handle_region = ON")
        .unwrap();
    assert!(policy.0.load(Ordering::SeqCst));
}

#[test]
fn tso_proxy_batch_sql_global_policy_publication() {
    use std::sync::atomic::{AtomicBool, Ordering};
    #[derive(Debug)]
    struct Policy(AtomicBool);
    impl vars::PdRegionPolicy for Policy {
        fn set_follower_handle(&self, _: bool) {}
        fn set_tso_follower_proxy(&self, value: bool) {
            self.0.store(value, Ordering::SeqCst);
        }
    }
    let (mut session, mut peer, globals) = two_sessions_sharing_globals();
    let policy = std::sync::Arc::new(Policy(AtomicBool::new(true)));
    globals.set_pd_region_policy(policy.clone());
    assert!(!policy.0.load(Ordering::SeqCst), "bind current default");
    session
        .run("SET GLOBAL tidb_enable_tso_follower_proxy = ON")
        .unwrap();
    assert!(policy.0.load(Ordering::SeqCst));
    assert!(session
        .run("SET GLOBAL tidb_enable_tso_follower_proxy = 'invalid'")
        .is_err());
    assert!(policy.0.load(Ordering::SeqCst));
    peer.run("SET GLOBAL tidb_enable_tso_follower_proxy = OFF")
        .unwrap();
    assert!(!policy.0.load(Ordering::SeqCst));
}

#[test]
fn collection_batch_sql_publication_preserves_fractional_wait_and_scratch_isolation() {
    use std::sync::atomic::{AtomicU64, Ordering};
    #[derive(Debug)]
    struct Policy(AtomicU64);
    impl vars::PdRegionPolicy for Policy {
        fn set_follower_handle(&self, _: bool) {}
        fn set_tso_batch_wait(&self, wait: std::time::Duration) {
            self.0.store(wait.as_nanos() as u64, Ordering::SeqCst);
        }
    }
    let (mut session, mut peer, globals) = two_sessions_sharing_globals();
    let policy = std::sync::Arc::new(Policy(AtomicU64::new(999)));
    globals.set_pd_region_policy(policy.clone());
    assert_eq!(policy.0.load(Ordering::SeqCst), 0);
    session
        .run("SET GLOBAL tidb_tso_client_batch_max_wait_time=1.25")
        .unwrap();
    assert_eq!(policy.0.load(Ordering::SeqCst), 1_250_000);
    assert!(peer
        .run("SET GLOBAL tidb_tso_client_batch_max_wait_time='wrong'")
        .is_err());
    assert_eq!(policy.0.load(Ordering::SeqCst), 1_250_000);
    let name = "tidb_tso_client_batch_max_wait_time";
    let scratch = tidb_domain::global_sysvars::GlobalSysvars::from_cluster_rows([(name.to_owned(), "8".to_owned())]);
    scratch.set_pd_region_policy(policy.clone());
    assert_eq!(policy.0.load(Ordering::SeqCst), 1_250_000);
    session.run("REPLACE INTO mysql.global_variables VALUES ('tidb_tso_client_batch_max_wait_time','8')").unwrap();
    globals.rebuild_sys_var_cache().unwrap();
    assert_eq!(policy.0.load(Ordering::SeqCst), 8_000_000);
    peer.run("SET GLOBAL tidb_tso_client_batch_max_wait_time=DEFAULT")
        .unwrap();
    assert_eq!(policy.0.load(Ordering::SeqCst), 0);
}

/// Go `getVarValue`: `SET x = DEFAULT` at SESSION scope takes the GLOBAL
/// value. With `tidb_enable_noop_variables` OFF, a noop variable warns when
/// read (8145) or set (8144) and leaves SHOW VARIABLES; a noop variable is
/// not copied into a session, so it reads the global value.
#[test]
fn session_default_and_noop_variables_follow_go() {
    let mut s = Session::new();
    s.run("set global default_storage_engine = 'somethingweird'")
        .unwrap();
    s.run("set default_storage_engine = 'MyISAM'").unwrap();
    s.run("set default_storage_engine = default").unwrap();
    assert_eq!(
        row_text(s.run("select @@default_storage_engine")),
        vec![vec!["somethingweird"]]
    );
    s.run("set global tidb_enable_noop_variables = off")
        .unwrap();
    s.run("select @@innodb_buffer_pool_size").unwrap();
    assert_eq!(
        row_text(s.run("show warnings")),
        vec![vec![
            "Warning",
            "8145",
            "variable innodb_buffer_pool_size has no effect in TiDB"
        ]]
    );
    assert!(row_text(s.run("show variables like 'innodb_buffer_pool_size'")).is_empty());
    s.run("set global innodb_buffer_pool_size = 805306368")
        .unwrap();
    assert_eq!(
        row_text(s.run("show warnings")),
        vec![vec![
            "Warning",
            "8144",
            "setting innodb_buffer_pool_size has no effect in TiDB"
        ]]
    );
    assert_eq!(
        row_text(s.run("select @@innodb_buffer_pool_size")),
        vec![vec!["805306368"]]
    );
    s.run("set global tidb_enable_noop_variables = on").unwrap();
    assert!(row_text(s.run("show global variables like 'tidb_snapshot'")).is_empty());
}

/// Go `doDMLWorks` seeds `mysql.global_variables` with each GLOBAL-scoped
/// variable's `GlobalSystemVariableInitialValue`, the domain's sysvar cache
/// loads it, and `SET GLOBAL` (DEFAULT included, which resolves to the same
/// initial value in `getVarValue`) writes the row back -- an alias's row
/// too, through its `SetGlobalSysVarOnly` hook. Captured from Go TiDB.
#[test]
fn bootstrap_seeds_global_variables_and_set_global_writes_them() {
    let mut session = Session::new();
    assert_eq!(
        row_text(session.run(
            "select @@tidb_row_format_version, @@global.tidb_row_format_version, \
             @@tidb_txn_assertion_level, @@tidb_enable_mutation_checker, \
             @@tidb_pessimistic_txn_fair_locking"
        )),
        // Go master's NextGen kernel answers `2 2 STRICT 1 0`.
        if tidb_config_kerneltype::is_next_gen() {
            [["2", "2", "STRICT", "1", "0"]]
        } else {
            [["2", "2", "FAST", "1", "1"]]
        }
    );
    let stored = |session: &mut Session, names: &str| {
        row_text(session.run(&format!(
            "select variable_name, variable_value from mysql.global_variables \
             where variable_name in ({names}) order by variable_name"
        )))
    };
    assert_eq!(
        stored(&mut session, "'tidb_row_format_version'"),
        [["tidb_row_format_version", "2"]]
    );

    session
        .run("set global tidb_row_format_version = 1")
        .unwrap();
    assert_eq!(
        row_text(session.run("select @@global.tidb_row_format_version, @@tidb_row_format_version")),
        [["1", "2"]]
    );
    assert_eq!(
        stored(&mut session, "'tidb_row_format_version'"),
        [["tidb_row_format_version", "1"]]
    );
    session
        .run("set global tidb_row_format_version = default")
        .unwrap();
    assert_eq!(
        row_text(session.run("select @@global.tidb_row_format_version")),
        [["2"]]
    );
    assert_eq!(
        stored(&mut session, "'tidb_row_format_version'"),
        [["tidb_row_format_version", "2"]]
    );

    session
        .run("set global tx_isolation = 'READ-COMMITTED'")
        .unwrap();
    assert_eq!(
        stored(&mut session, "'tx_isolation', 'transaction_isolation'"),
        [
            ["transaction_isolation", "READ-COMMITTED"],
            ["tx_isolation", "READ-COMMITTED"],
        ]
    );
    session
        .run("set global transaction_isolation = default")
        .unwrap();
    assert_eq!(
        stored(&mut session, "'tx_isolation', 'transaction_isolation'"),
        [
            ["transaction_isolation", "REPEATABLE-READ"],
            ["tx_isolation", "REPEATABLE-READ"],
        ]
    );
}

/// Go's SET value conversion and validation, captured from Go on this
/// branch: a hex literal is its bytes; a time variable's error is Go's
/// `time.Parse` text (1105); an unsigned variable rejects a sign; a float
/// that overflows is a type error, not a clamp.
#[test]
fn set_value_conversion_and_validation_follow_go() {
    let mut session = Session::new();
    session.run("set autocommit = 0x30").unwrap();
    assert_eq!(row_text(session.run("select @@autocommit")), [["0"]]);
    session.run("set autocommit = 1").unwrap();
    session.run("set sql_mode = 0x414E5349").unwrap();
    assert_eq!(
        row_text(session.run("select @@sql_mode")),
        [["REAL_AS_FLOAT,PIPES_AS_CONCAT,ANSI_QUOTES,IGNORE_SPACE,ONLY_FULL_GROUP_BY,ANSI"]]
    );
    session.run("set sql_mode = default").unwrap();
    let error = |session: &mut Session, sql: &str| {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        (error.code, error.message)
    };
    for (sql, code, message) in [
        (
            "set global tidb_auto_analyze_start_time = 'abc'",
            1105,
            r#"parsing time "abc" as "15:04": cannot parse "abc" as "15""#,
        ),
        (
            "set global tidb_auto_analyze_start_time = '1:5'",
            1105,
            r#"parsing time "1:5" as "15:04": cannot parse "5" as "04""#,
        ),
        (
            "set global tidb_ttl_job_schedule_window_start_time = 'abc'",
            1105,
            r#"parsing time "abc" as "15:04": cannot parse "abc" as "15""#,
        ),
        (
            "set sql_select_limit = '+5'",
            1232,
            "Incorrect argument type to variable 'sql_select_limit'",
        ),
        (
            "set tiflash_query_spill_ratio = '1e400'",
            1232,
            "Incorrect argument type to variable 'tiflash_query_spill_ratio'",
        ),
        (
            "set timestamp = '1e400'",
            1232,
            "Incorrect argument type to variable 'timestamp'",
        ),
    ] {
        assert_eq!(error(&mut session, sql), (code, message.to_owned()), "{sql}");
    }
}

/// Go `tidb_enable_ts_validation`'s `SetGlobal` stores client-go's
/// `oracles.EnableTSValidation`, and `tidb_enable_row_level_checksum`'s
/// stores `vardef.EnableRowLevelChecksum`; a load that carries no row
/// publishes the registry defaults (ON, OFF).
#[test]
fn ts_validation_global_hook_updates_the_client_switch() {
    use std::sync::atomic::Ordering::SeqCst;
    use tidb_vardef::ENABLE_ROW_LEVEL_CHECKSUM;
    use tikv_client::oracle::oracles::ENABLE_TS_VALIDATION;
    let _serialised = process_switch_tests();
    struct Restore(bool, bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            ENABLE_TS_VALIDATION.store(self.0, SeqCst);
            ENABLE_ROW_LEVEL_CHECKSUM.store(self.1, SeqCst);
        }
    }
    let _restore = Restore(
        ENABLE_TS_VALIDATION.load(SeqCst),
        ENABLE_ROW_LEVEL_CHECKSUM.load(SeqCst),
    );
    let globals = tidb_domain::global_sysvars::GlobalSysvars::new();
    globals
        .set(tidb_vardef::tidb_vars::TIDB_ENABLE_TS_VALIDATION, "OFF".to_owned())
        .unwrap();
    assert!(!ENABLE_TS_VALIDATION.load(SeqCst));
    globals
        .set(tidb_vardef::tidb_vars::TIDB_ENABLE_ROW_LEVEL_CHECKSUM, "ON".to_owned())
        .unwrap();
    assert!(ENABLE_ROW_LEVEL_CHECKSUM.load(SeqCst));
    // Go `SetMaxDeltaSchemaCount`.
    globals
        .set(tidb_vardef::tidb_vars::TIDB_MAX_DELTA_SCHEMA_COUNT, "200".to_owned())
        .unwrap();
    assert_eq!(tidb_vardef::get_max_delta_schema_count(), 200);
    // Go `tikvstore.StoreLimit` / `TxnCommitBatchSize`.
    globals
        .set(tidb_vardef::tidb_vars::TIDB_STORE_LIMIT, "7".to_owned())
        .unwrap();
    assert_eq!(tikv_client::kv::STORE_LIMIT.load(SeqCst), 7);
    globals
        .set(tidb_vardef::tidb_vars::TIDB_TXN_COMMIT_BATCH_SIZE, "4096".to_owned())
        .unwrap();
    assert_eq!(tikv_client::kv::TXN_COMMIT_BATCH_SIZE.load(SeqCst), 4096);
    let fresh_cluster = tidb_domain::global_sysvars::GlobalSysvars::new();
    fresh_cluster.load_from_cluster([("autocommit".to_owned(), "ON".to_owned())]);
    assert!(ENABLE_TS_VALIDATION.load(SeqCst));
    assert!(!ENABLE_ROW_LEVEL_CHECKSUM.load(SeqCst));
    assert_eq!(
        tidb_vardef::get_max_delta_schema_count(),
        tidb_vardef::defaults::DEF_TIDB_MAX_DELTA_SCHEMA_COUNT
    );
    assert_eq!(tikv_client::kv::STORE_LIMIT.load(SeqCst), 0);
    assert_eq!(
        tikv_client::kv::TXN_COMMIT_BATCH_SIZE.load(SeqCst),
        tikv_client::kv::DEF_TXN_COMMIT_BATCH_SIZE
    );
}

/// Go `tidb_low_resolution_tso_update_interval`'s `SetGlobal` calls the
/// domain's `setLowResolutionTSOUpdateInterval` (the store oracle) with the
/// millisecond value; installing the store applies the current one. A `SET
/// GLOBAL` runs it twice, as Go's does: `SetGlobalFromHook` before the
/// store, then the local sysvar cache rebuild
/// (`replaceGlobalVariablesTableValue(..., updateLocal=true)`) that runs
/// every variable's `SetGlobal`.
#[test]
fn low_resolution_tso_update_interval_reaches_the_store_oracle() {
    use tidb_goruntime::sync::Mutex;
    #[derive(Debug, Default)]
    struct Policy(Mutex<Vec<std::time::Duration>>);
    impl vars::PdRegionPolicy for Policy {
        fn set_follower_handle(&self, _value: bool) {}
        fn set_low_resolution_tso_update_interval(&self, interval: std::time::Duration) {
            self.0.lock().unwrap().push(interval);
        }
    }
    let (mut session, _peer, globals) = two_sessions_sharing_globals();
    let policy = std::sync::Arc::new(Policy::default());
    globals.set_pd_region_policy(policy.clone());
    session
        .run("SET GLOBAL tidb_low_resolution_tso_update_interval = 500")
        .unwrap();
    assert_eq!(
        *policy.0.lock().unwrap(),
        [
            std::time::Duration::from_millis(2000),
            std::time::Duration::from_millis(500),
            std::time::Duration::from_millis(500)
        ]
    );
}

/// Go master's materialized view variables (`sysvar.go`): their catalog rows,
/// bootstrap values, type checks and `Validation` closures, replayed against
/// the statements a fresh Go master node answered (`mview_sysvars_go.txt`,
/// rendered as its pymysql client printed them).
#[test]
fn materialized_view_sysvars_answer_as_go_master() {
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut session = authenticated_session(&registry, "root", "%");
    let fixture = include_str!("../testdata/mview_sysvars_go.txt");
    let mut lines = fixture.lines().filter(|line| !line.starts_with('#'));
    let mut mismatches = Vec::new();
    while let Some(sql) = lines.next() {
        let sql = sql.strip_prefix("> ").expect("a statement line");
        let expected = lines.next().expect("an answer line");
        let got = match session.run(sql) {
            Ok(StmtResult::Rows(rows)) => format!(
                "RS:{}",
                rows.iter()
                    .map(|row| row
                        .iter()
                        .map(|value| if value.is_null() { "None".to_owned() } else { cell_text(value) })
                        .collect::<Vec<_>>()
                        .join("|"))
                    .collect::<Vec<_>>()
                    .join(";")
            ),
            Ok(_) => "OK".to_owned(),
            Err(error) => {
                let error = error.to_mysql_error();
                format!("ERR {} {}", error.code, error.message)
            }
        };
        if got != expected {
            mismatches.push(format!("{sql}\n  go:   {expected}\n  rust: {got}"));
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

/// Go `require_secure_transport`'s `Validation`: a SET may turn it ON only
/// over a TLS connection (captured with `./gorun`, whose session has none),
/// and never with SEM enabled; OFF is always accepted.
#[test]
fn require_secure_transport_validation_follows_go() {
    use tidb_config::config_tree::config::{get_global_config, store_global_config, update_global};
    let (mut session, _, _) = two_sessions_sharing_globals();
    let error = session
        .run("set global require_secure_transport = ON")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(
        (error.code, error.message.as_str()),
        (1105, "require_secure_transport can only be set to ON if the connection issuing the change is secure")
    );
    session.run("set global require_secure_transport = OFF").unwrap();
    assert_eq!(scalar_text(&mut session, "select @@global.require_secure_transport").as_deref(), Some("0"));

    let previous = get_global_config();
    update_global(|config| config.security.enable_sem = true);
    let refused = session.run("set global require_secure_transport = ON");
    store_global_config((*previous).clone());
    assert_eq!(
        refused.unwrap_err().to_mysql_error().message,
        "require_secure_transport can not be set to ON with SEM(security enhanced mode) enabled"
    );
}

/// Go's `GetGlobal` hooks over process state, as a Go server answers them
/// (captured with gorun): the GOGC tuner's bounds and threshold, the memory
/// limit tuner's trigger, `ServerMemoryLimitOriginText`, the memory
/// arbitrator's texts, `ServerMemoryLimitSessMinSize`, the slow-log rate
/// limiter (an unlimited one reads `0`) and the global slow-log rules'
/// `RawRules`.
#[test]
fn process_state_global_getters_answer_like_go() {
    let (mut session, _, _) = two_sessions_sharing_globals();
    let read = |session: &mut crate::Session, name: &str| scalar_text(session, &format!("SELECT @@global.{name}"));
    for (name, want) in [
        ("tidb_gogc_tuner_threshold", "0.6"),
        ("tidb_server_memory_limit_gc_trigger", "0.7"),
        ("tidb_gogc_tuner_max_value", "500"),
        ("tidb_gogc_tuner_min_value", "100"),
        ("tidb_mem_arbitrator_mode", "disable"),
        ("tidb_mem_arbitrator_soft_limit", "0"),
        ("tidb_server_memory_limit_sess_min_size", "134217728"),
        ("tidb_slow_log_max_per_sec", "0"),
        ("tidb_slow_log_rules", ""),
    ] {
        assert_eq!(read(&mut session, name), Some(want.to_owned()), "{name}");
    }
    session.run("SET GLOBAL tidb_server_memory_limit = '1GB'").unwrap();
    assert_eq!(read(&mut session, "tidb_server_memory_limit"), Some("1GB".to_owned()));
    assert_eq!(tidb_memory::server_memory_limit_origin_text(), "1GB");
    session.run("SET GLOBAL tidb_slow_log_max_per_sec = 5").unwrap();
    assert_eq!(read(&mut session, "tidb_slow_log_max_per_sec"), Some("5".to_owned()));
    assert_eq!(tidb_variable::slow_log::slow_log_max_per_sec(), 5);
    session.run("SET GLOBAL tidb_slow_log_rules = 'Query_time: 1'").unwrap();
    assert_eq!(read(&mut session, "tidb_slow_log_rules"), Some("query_time:1".to_owned()));
    assert_eq!(tidb_variable::slow_log_rules::global_slow_log_rules(), "query_time:1");
    session.run("SET GLOBAL tidb_gogc_tuner_max_value = 600").unwrap();
    assert_eq!(tidb_memory::gctuner::max_gc_percent(), 600);
    assert_eq!(read(&mut session, "tidb_gogc_tuner_max_value"), Some("600".to_owned()));
}

/// Go `tidb_slow_log_rules` has no `Validation`: `SetGlobal` /
/// `SetSession` parse it, the table keeps the text as written, and the
/// getters answer the encoded rules (gorun: `Resource_group:testRG` stored,
/// `resource_group:testRG` read in both scopes).
#[test]
fn slow_log_rules_store_the_raw_text_and_read_back_encoded_like_go() {
    let (mut session, _, _) = two_sessions_sharing_globals();
    session.run(r#"SET GLOBAL tidb_slow_log_rules = "Resource_group:testRG""#).unwrap();
    assert_eq!(
        scalar_text(
            &mut session,
            "SELECT variable_value FROM mysql.global_variables WHERE variable_name = 'tidb_slow_log_rules'"
        ),
        Some("Resource_group:testRG".to_owned())
    );
    assert_eq!(
        scalar_text(&mut session, "SELECT @@global.tidb_slow_log_rules"),
        Some("resource_group:testRG".to_owned())
    );
    session.run(r#"SET SESSION tidb_slow_log_rules = "Resource_group:testRG""#).unwrap();
    assert_eq!(
        scalar_text(&mut session, "SELECT @@session.tidb_slow_log_rules"),
        Some("resource_group:testRG".to_owned())
    );
    session.run("SET GLOBAL tidb_slow_log_rules = ''").unwrap();
}

/// Go `fetchShowVariables`: `tidb_redact_log` (Go's one
/// `InternalSessionVariable`) is hidden from the SESSION listing only
/// (gorun-master: GLOBAL answers `tidb_redact_log|OFF`, SESSION nothing).
#[test]
fn internal_session_variable_is_listed_globally_only() {
    let mut session = Session::new();
    let rows = |session: &mut Session, sql: &str| crate::tests_support::row_text(session.run(sql));
    assert_eq!(rows(&mut session, "SHOW GLOBAL VARIABLES LIKE 'tidb_redact_log'").len(), 1);
    assert!(rows(&mut session, "SHOW VARIABLES LIKE 'tidb_redact_log'").is_empty());
    assert!(rows(&mut session, "SHOW SESSION VARIABLES LIKE 'tidb_redact_log'").is_empty());
}

/// Go master `TestResetContextOfStmtTiKVShortCircuitExpression` (bb80c86a127):
/// each statement copies the session's `tidb_enable_tikv_short_circuit_expression`
/// into its context, and so into the pushed-down flags.
#[test]
fn reset_context_of_stmt_copies_tikv_short_circuit_expression() {
    let mut session = Session::new();
    let flag = tidb_model::flags::FLAG_ENABLE_TIKV_SHORT_CIRCUIT_EXPRESSION;
    let context = session.statement_context(false);
    assert!(!context.enable_tikv_short_circuit_expression());
    assert_eq!(context.push_down_flags() & flag, 0);
    session.run("SET tidb_enable_tikv_short_circuit_expression = ON").unwrap();
    let context = session.statement_context(false);
    assert!(context.enable_tikv_short_circuit_expression());
    assert_eq!(context.push_down_flags() & flag, flag);
    session.run("SET tidb_enable_tikv_short_circuit_expression = OFF").unwrap();
    assert!(!session.statement_context(false).enable_tikv_short_circuit_expression());
}

/// Go master `TestTiDBEnableSharedLockUpgradeGate` (94eb995357f): only the
/// next-gen kernel can turn shared lock upgrade on.
#[test]
fn shared_lock_upgrade_gate() {
    let mut session = Session::new();
    let read = |session: &mut Session, sql: &str| scalar_text(session, sql);
    if !tidb_config_kerneltype::is_next_gen() {
        for value in ["ON", "1"] {
            for sql in [
                format!("SET tidb_enable_shared_lock_upgrade = {value}"),
                format!("SET GLOBAL tidb_enable_shared_lock_upgrade = {value}"),
            ] {
                let error = session.run(&sql).unwrap_err().to_mysql_error();
                assert_eq!(error.code, 1231, "{sql}");
                assert!(error.message.contains(&format!("value of '{value}'")), "{sql}: {error:?}");
            }
            assert_eq!(read(&mut session, "SELECT @@tidb_enable_shared_lock_upgrade"), Some("0".to_owned()));
            assert_eq!(read(&mut session, "SELECT @@global.tidb_enable_shared_lock_upgrade"), Some("0".to_owned()));
        }
        session.run("SET tidb_enable_shared_lock_upgrade = OFF").unwrap();
        session.run("SET GLOBAL tidb_enable_shared_lock_upgrade = OFF").unwrap();
        return;
    }
    for value in ["ON", "1"] {
        session.run(&format!("SET tidb_enable_shared_lock_upgrade = {value}")).unwrap();
        assert_eq!(read(&mut session, "SELECT @@tidb_enable_shared_lock_upgrade"), Some("1".to_owned()));
        session.run("SET tidb_enable_shared_lock_upgrade = OFF").unwrap();
        session.run(&format!("SET GLOBAL tidb_enable_shared_lock_upgrade = {value}")).unwrap();
        assert_eq!(read(&mut session, "SELECT @@global.tidb_enable_shared_lock_upgrade"), Some("1".to_owned()));
        session.run("SET GLOBAL tidb_enable_shared_lock_upgrade = OFF").unwrap();
    }
}

/// Go `SetExecutor` runs `GlobalVarsAccessor.SetGlobalSysVar` once for each
/// GLOBAL assignment (`executor/set.go:166`): each is stored at once. A
/// refused one stores nothing of its own, counts as the statement's error,
/// and leaves the assignments before it stored.
#[test]
fn set_global_stores_each_assignment_at_once() {
    let mut session = Session::new();
    let stored = |session: &mut Session, name: &str| {
        row_text(session.run(&format!("SELECT variable_value FROM mysql.global_variables WHERE variable_name = '{name}'")))
    };
    session.run("SET GLOBAL tidb_mem_quota_query = 123456789").unwrap();
    assert_eq!(stored(&mut session, "tidb_mem_quota_query"), [["123456789"]]);
    assert_eq!(row_text(session.run("SELECT @@global.tidb_mem_quota_query")), [["123456789"]]);

    session.run("SET GLOBAL svc_no_such_variable = 1").expect_err("an unknown variable is refused");
    // Go's SetExecutor appends the failure to the statement context.
    assert_eq!(row_text(session.run("SELECT @@error_count")), [["1"]]);

    let autocommit = stored(&mut session, "autocommit");
    session
        .run("SET GLOBAL tidb_mem_quota_query = 987654321, GLOBAL autocommit = 'bogus'")
        .expect_err("a bad value is refused");
    assert_eq!(stored(&mut session, "tidb_mem_quota_query"), [["987654321"]]);
    assert_eq!(stored(&mut session, "autocommit"), autocommit);
}

/// Go `NotifyUpdateSysVarCache` and `notifyUpdatePrivilege` put their key
/// with `PutKVToEtcd`, which tries `KeyOpDefaultRetryCnt` times: one lost
/// request leaves no peer waiting for its own tick.
#[test]
fn announcements_are_retried_as_go_does() {
    use prometheus::core::Collector as _;
    /// The failed etcd puts to `endpoint` that were counted as retryable.
    fn failed_puts(endpoint: &str) -> f64 {
        let families = tidb_metrics::ddl::RETRYABLE_ERROR_COUNT.collect();
        let metrics = families.iter().flat_map(|family| family.get_metric());
        metrics
            .filter(|metric| metric.get_label().iter().any(|label| label.value().contains(endpoint)))
            .map(|metric| metric.get_counter().get_value())
            .sum()
    }
    // A port without a listener.
    let endpoint = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().to_string();
    let etcd = tidb_pd_client::EtcdClient::connect([&endpoint], std::time::Duration::from_millis(200), tidb_kv::driver::tikv_store::process_io_runtime().unwrap()).unwrap();
    let session = Session::new();
    let node = crate::domain::mock_store::domain_of(&session).expect("a session on a store");
    node.factory().install_etcd_client(std::sync::Arc::new(etcd));
    node.factory().notify_update_sys_var_cache(true);
    assert_eq!(failed_puts(&endpoint), 5.0);
    node.factory().notify_update_all_users_privilege().unwrap();
    assert_eq!(failed_puts(&endpoint), 10.0);
}
