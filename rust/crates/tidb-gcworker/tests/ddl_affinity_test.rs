//! Go `pkg/ddl/affinity_test.go`'s test that runs the GC worker.

use std::sync::Arc;

use tidb_jemalloc as _;
use tidb_session::testkit::TestKit;

tidb_planner_init::link!();

/// Go `affinityPolicies`: the balance policies PD holds for `ids`.
fn affinity_policies(ids: &[String]) -> Vec<String> {
    let groups = tidb_domain_affinity::get_groups(ids).unwrap();
    ids.iter()
        .map(|id| groups.get(id).map_or_else(|| "missing".to_owned(), |group| group.group.balance_policy.clone()))
        .collect()
}

/// Go `affinityGroupIDsOf`: a table's group IDs in partition order.
fn affinity_group_ids_of(tk: &mut TestKit, db: &str, name: &str) -> Vec<String> {
    let (factory, opener) = tk.session().gc_worker_parts_for_test();
    let codec = opener.store().store().keyspace();
    let (_, info) = factory.catalog.get_latest().table_info_by_name(db, name).expect(name);
    let info = info.read();
    match info.get_partition_info() {
        None => vec![tidb_ddl::ddl_affinity::get_table_affinity_group_id(&codec, info.id)],
        Some(partition) => partition
            .read()
            .definitions
            .snapshot()
            .iter()
            .map(|definition| tidb_ddl::ddl_affinity::get_partition_affinity_group_id(&codec, info.id, definition.id))
            .collect(),
    }
}

/// Go `TestAffinityDeferredGCAndRecoverPreservesPolicy`.
#[test]
fn test_affinity_deferred_gc_and_recover_preserves_policy() {
    tidb_ddl_util::emulator_gc_disable();
    tidb_domain_affinity::init_manager(None);
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    for (name, value) in [("tikv_gc_safe_point", "20060102-15:04:05 -0700"), ("tikv_gc_enable", "true")] {
        tk.must_exec(&format!(
            "insert into mysql.tidb values ('{name}', '{value}', '') on duplicate key update variable_value = values(variable_value)"
        ));
    }

    // 1. DROP TABLE defers PD group deletion until GC so RECOVER TABLE within
    // the GC window retains both table- and partition-level groups and their
    // PD-only balance policies.
    tk.must_exec("create table t_recover_policy(a int) affinity='table'");
    tk.must_exec("alter table t_recover_policy affinity_policy = 'fixed'");
    let table_ids = affinity_group_ids_of(&mut tk, "test", "t_recover_policy");
    assert_eq!(affinity_policies(&table_ids), ["fixed"]);

    tk.must_exec("create table tp_recover_policy(a int) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)");
    tk.must_exec("alter table tp_recover_policy partition p0 affinity_policy = 'fixed'");
    tk.must_exec("alter table tp_recover_policy partition p1 affinity_policy = 'auto'");
    let partition_ids = affinity_group_ids_of(&mut tk, "test", "tp_recover_policy");
    assert_eq!(affinity_policies(&partition_ids), ["fixed", "auto"]);

    tk.must_exec("drop table t_recover_policy");
    tk.must_exec("drop table tp_recover_policy");
    assert_eq!(affinity_policies(&table_ids), ["fixed"]);
    assert_eq!(affinity_policies(&partition_ids), ["fixed", "auto"]);

    tk.must_exec("recover table t_recover_policy");
    tk.must_exec("recover table tp_recover_policy");
    assert_eq!(affinity_group_ids_of(&mut tk, "test", "t_recover_policy"), table_ids);
    assert_eq!(affinity_policies(&table_ids), ["fixed"]);
    assert_eq!(affinity_group_ids_of(&mut tk, "test", "tp_recover_policy"), partition_ids);
    assert_eq!(affinity_policies(&partition_ids), ["fixed", "auto"]);

    // 2. TRUNCATE PARTITION followed by DROP DATABASE keeps both the
    // database's current groups and the earlier truncated partition group
    // until GC runs, after which delete-range GC removes all of them.
    tk.must_exec("create database db_deferred_gc");
    tk.must_exec("create table db_deferred_gc.t1(a int) affinity='table'");
    tk.must_exec("create table db_deferred_gc.tp1(a int) affinity='partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)");
    tk.must_exec("alter table db_deferred_gc.tp1 partition p0 affinity_policy = 'fixed'");
    let earlier_truncated = affinity_group_ids_of(&mut tk, "db_deferred_gc", "tp1")[..1].to_vec();
    tk.must_exec("alter table db_deferred_gc.tp1 truncate partition p0");
    assert_eq!(affinity_policies(&earlier_truncated), ["fixed"]);

    let mut all_groups = affinity_group_ids_of(&mut tk, "db_deferred_gc", "t1");
    all_groups.extend(earlier_truncated.iter().cloned());
    all_groups.extend(affinity_group_ids_of(&mut tk, "db_deferred_gc", "tp1"));

    tk.must_exec("drop database db_deferred_gc");
    assert_eq!(
        tidb_domain_affinity::get_groups(&all_groups).unwrap().len(),
        all_groups.len(),
        "DROP DATABASE must defer retired groups until delete-range GC"
    );
    assert_eq!(affinity_policies(&earlier_truncated), ["fixed"]);

    let _ignore =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/store/gcworker/ignoreDeleteRangeFailed", "return");
    let (factory, opener) = tk.session().gc_worker_parts_for_test();
    let deps = tidb_gcworker::node::gc_worker_deps(&factory, opener.store(), Arc::new(opener.clone()));
    tidb_gcworker::MockGcWorker::new(deps).unwrap().delete_ranges(u64::MAX).unwrap();
    assert!(
        tidb_domain_affinity::get_groups(&all_groups).unwrap().is_empty(),
        "GC after safe point must delete both current database groups and earlier truncated partition groups"
    );
}
