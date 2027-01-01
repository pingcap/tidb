//! Go `pkg/bindinfo`'s tests of the binding handle over the mock store
//! (`binding_operator_test.go`, `binding_cache_test.go`,
//! `session_handle_test.go`, `tests/`).

use std::sync::Arc;

use tidb_bindinfo::binding::{Binding, collect_table_names, no_db_digest, normalize_stmt_for_binding};
use tidb_bindinfo::binding_handle::{BUILTIN_PSEUDO_SQL_4_BIND_LOCK, BindingHandle, set_lease};

use crate::testkit::TestKit;

/// Go `dom.BindingHandle()`.
fn binding_handle(tk: &mut TestKit) -> Arc<BindingHandle> {
    let domain = tk.session().domain_handle().expect("the session's domain");
    Arc::clone(domain.binding_handle().expect("the domain's binding handle"))
}

/// Go `bindinfo.NewBindingHandle(&mockSessionPool{tk.Session()})` after
/// `LoadFromStorageToCache(true, false)`.
fn freshly_loaded(tk: &mut TestKit) -> BindingHandle {
    let handle = BindingHandle::new(Arc::clone(binding_handle(tk).s_pool()));
    handle.load_from_storage_to_cache(true, false).unwrap();
    handle
}

/// Go `MatchingBinding(tk.Session(), noDBDigest, CollectTableNames(stmt))`.
fn matching_binding(handle: &BindingHandle, sql: &str) -> Option<Arc<Binding>> {
    let stmt = tidb_parser::parse(sql).unwrap();
    handle.matching_binding(&no_db_digest(&stmt), &collect_table_names(&stmt), "test", false)
}

/// Go `utilCleanBindingEnv`.
fn util_clean_binding_env(tk: &mut TestKit) {
    tk.must_exec("update mysql.bind_info set status='deleted' where source != 'builtin'");
    tk.must_exec("admin reload bindings");
    tk.must_exec("delete from mysql.bind_info where source != 'builtin'");
    tk.must_exec("admin reload bindings");
}

fn statuses(tk: &mut TestKit) -> Vec<String> {
    tk.must_query("show global bindings").rows().iter().map(|row| row[3].clone()).collect()
}

fn check_from_binding(tk: &mut TestKit, sql: &str, from_binding: &str) {
    tk.must_query(sql);
    tk.must_query("select @@last_plan_from_binding").check([from_binding]);
}

/// Go `ShowExec.fetchShowBind`'s `visibleChecker`: a binding is listed only
/// to users who may read every table it names; a table that does not exist
/// hides nothing.
#[test]
fn show_bindings_lists_only_bindings_over_readable_tables() {
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut root = crate::tests_support::authenticated_session(&registry, "root", "%");
    for sql in [
        "create user reader",
        "create table test.t1(a int, key(a))",
        "create table test.t2(a int, key(a))",
        "create table test.gone(a int, key(a))",
        "create global binding using select /*+ use_index(t1, a) */ * from test.t1 where a = 1",
        "create global binding using select /*+ use_index(t2, a) */ * from test.t2 where a = 1",
        "create global binding using select * from test.t1, test.t2",
        "create global binding using select * from test.gone",
        "drop table test.gone",
        "grant select on test.t1 to reader",
    ] {
        root.run(sql).unwrap();
    }
    let listed = |session: &mut crate::Session| {
        let mut listed: Vec<_> = crate::tests_support::query_text(session, "show global bindings")
            .1
            .into_iter()
            .map(|row| row[0].clone())
            .collect();
        listed.sort();
        listed
    };
    assert_eq!(listed(&mut root).len(), 4);
    let mut reader = crate::tests_support::session_as(&registry, root.shared_catalog(), "reader", "%");
    assert_eq!(listed(&mut reader), ["select * from `test` . `gone`", "select * from `test` . `t1` where `a` = ?"]);
}

/// Go `TestBindingCacheBatchReload`.
#[test]
fn test_binding_cache_batch_reload() {
    let mut tk = TestKit::new();
    let handle = binding_handle(&mut tk);
    let (mut queries, mut digests) = (Vec::new(), Vec::new());
    for db in ["batch_a", "batch_b", "batch_c"] {
        tk.must_exec(&format!("create database {db}"));
        tk.must_exec(&format!("create table {db}.t(a int, b int, key idx_a(a), key idx_b(b))"));
        let query = format!("select * from {db}.t where a=1 and b=2");
        tk.must_exec(&format!(
            "create global binding for {query} using select /*+ use_index(t, idx_a) */ * from {db}.t where a=1 and b=2"
        ));
        digests.push(normalize_stmt_for_binding(&tidb_parser::parse(&query).unwrap(), "").1);
        queries.push(query);
    }
    tk.must_exec(&format!("drop global binding for {}", queries[0]));
    tk.must_exec(&format!(
        "create global binding for {} using select /*+ use_index(t, idx_b) */ * from batch_a.t where a=1 and b=2",
        queries[0]
    ));
    tk.must_exec(&format!("drop global binding for sql digest '{}', '{}'", digests[1], digests[2]));
    for full_load in [true, false] {
        handle.remove_binding(&digests[0]);
        handle.load_from_storage_to_cache(full_load, false).unwrap();
        tk.must_query(&format!("explain {}", queries[0])).check_contain("index:idx_b(b)");
        check_from_binding(&mut tk, &queries[0], "1");
        assert!(handle.get_binding(&digests[0]).is_some());
        for i in 1..queries.len() {
            check_from_binding(&mut tk, &queries[i], "0");
            assert!(handle.get_binding(&digests[i]).is_none());
        }
    }
}

/// Go `TestBindingLastUpdateTime`.
#[test]
fn test_binding_last_update_time() {
    let mut tk = TestKit::new();
    tk.must_exec("create table t0(a int, key(a))");
    tk.must_exec("create global binding for select * from t0 using select * from t0 use index(a)");
    tk.must_exec("admin reload bindings");
    let update_time = matching_binding(&freshly_loaded(&mut tk), "select * from test . t0").unwrap().update_time.clone();
    for sql in
        ["show status like 'last_plan_binding_update_time'", "show session status like 'last_plan_binding_update_time'"]
    {
        assert_eq!(tk.must_query(sql).rows()[0][1], update_time, "{sql}");
    }
    tk.must_query("show global status like 'last_plan_binding_update_time'").check_empty();
}

/// Go `TestBindingLastUpdateTimeWithInvalidBind`.
#[test]
fn test_binding_last_update_time_with_invalid_bind() {
    let mut tk = TestKit::new();
    assert_eq!(
        tk.must_query("show status like 'last_plan_binding_update_time'").rows()[0][1],
        "0000-00-00 00:00:00"
    );
    tk.must_exec(
        "insert into mysql.bind_info (original_sql, bind_sql, default_db, status, create_time, update_time, charset, \
         collation, source, sql_digest, plan_digest) values('select * from `test` . `t`', 'invalid_binding', 'test', \
         'enabled', '2000-01-01 09:00:00', '2000-01-01 09:00:00', '', '','manual', '', '')",
    );
    tk.must_exec("admin reload bindings");
    tk.must_query("show global bindings").check_empty();
}

/// Go `TestSetBindingStatus`.
#[test]
fn test_set_binding_status() {
    let mut tk = TestKit::new();
    let query = "select * from t where a > 10";
    tk.must_exec("create table t(a int, index idx_a(a))");
    tk.must_query("show global bindings").check_empty();
    tk.must_exec(&format!(
        "create global binding for {query} using select /*+ USE_INDEX(t, idx_a) */ * from t where a > 10"
    ));
    assert_eq!(statuses(&mut tk), ["enabled"]);
    check_from_binding(&mut tk, query, "1");

    tk.must_exec(&format!("set binding disabled for {query}"));
    assert_eq!(statuses(&mut tk), ["disabled"]);
    check_from_binding(&mut tk, query, "0");

    tk.must_exec(&format!("set binding enabled for {query}"));
    assert_eq!(statuses(&mut tk), ["enabled"]);

    tk.must_exec(&format!("set binding disabled for {query}"));
    tk.must_exec(&format!("create global binding for {query} using {query}"));
    assert_eq!(statuses(&mut tk), ["enabled"]);
    check_from_binding(&mut tk, query, "1");

    tk.must_exec(&format!("set binding disabled for {query} using {query}"));
    assert_eq!(statuses(&mut tk), ["disabled"]);
    check_from_binding(&mut tk, query, "0");

    tk.must_exec(&format!("set binding enabled for {query} using {query}"));
    assert_eq!(statuses(&mut tk), ["enabled"]);

    tk.must_exec(&format!("set binding disabled for {query} using {query}"));
    tk.must_exec(&format!("drop global binding for {query} using {query}"));
    assert!(statuses(&mut tk).is_empty());
}

/// Go `TestSetBindingStatusWithoutBindingInCache`: the statement works on
/// storage, so a binding another server made is changed too.
#[test]
fn test_set_binding_status_without_binding_in_cache() {
    let mut tk = TestKit::new();
    tk.must_exec("create table t(a int, index idx_a(a))");
    let digest = tidb_parser::normalize_digest_for_binding("select * from `test` . `t` where `a` > ?").1;
    let insert = |bind_sql: &str, status: &str| {
        format!(
            "insert into mysql.bind_info (original_sql, bind_sql, default_db, status, create_time, update_time, \
             charset, collation, source, sql_digest, plan_digest) values('select * from `test` . `t` where `a` > ?', \
             '{bind_sql}', 'test', '{status}', '2000-01-02 09:00:00', '2000-01-02 09:00:00', '', '','manual', '{}', '')",
            digest.as_str()
        )
    };
    tk.must_query("show global bindings").check_empty();
    for (bind_sql, status, new_status) in [
        ("SELECT /*+ USE_INDEX(`t` `idx_a`)*/ * FROM `test`.`t` WHERE `a` > 10", "enabled", "disabled"),
        ("SELECT * FROM `test`.`t` WHERE `a` > 10", "disabled", "enabled"),
    ] {
        util_clean_binding_env(&mut tk);
        tk.must_exec(&insert(bind_sql, status));
        tk.must_exec(&format!("set binding {new_status} for select * from t where a > 10"));
        tk.must_exec("admin reload bindings");
        assert_eq!(statuses(&mut tk), [new_status]);
    }
}

/// Go `TestLoadBindingTimeLag`: an incremental load reaches back 10 seconds
/// before the newest binding it knows. Go's test-only session value sets the
/// created row's time back; the row is set back here before the load.
#[test]
fn test_load_binding_time_lag() {
    let mut tk = TestKit::new();
    let handle = binding_handle(&mut tk);
    tk.must_exec("create table t (a int)");
    tk.must_exec("create global binding using select * from t");
    for (condition, lag, listed) in [("a < 1", 5, 2), ("a > 1", 15, 2)] {
        tk.must_exec(&format!("create global binding using select * from t where {condition}"));
        let digest = tk.must_query("show global bindings").rows()[0][9].clone();
        tk.must_exec(&format!(
            "update mysql.bind_info a, (select max(update_time) m from mysql.bind_info where sql_digest != '{digest}') b \
             set a.update_time = b.m - interval {lag} second where sql_digest = '{digest}'"
        ));
        // A handle that does not know the binding yet.
        let fresh = BindingHandle::new(Arc::clone(handle.s_pool()));
        tk.must_exec(&format!("update mysql.bind_info set status = 'deleted' where sql_digest = '{digest}'"));
        fresh.load_from_storage_to_cache(true, false).unwrap();
        tk.must_exec(&format!("update mysql.bind_info set status = 'enabled' where sql_digest = '{digest}'"));
        fresh.load_from_storage_to_cache(false, false).unwrap();
        assert_eq!(fresh.get_all_bindings().len(), listed, "{lag} seconds behind");
    }
}

/// Go `TestGlobalBinding`, over the shapes of its `testSQLs`.
#[test]
fn test_global_binding() {
    let mut tk = TestKit::new();
    let handle = binding_handle(&mut tk);
    for (create, overlay, query, origin, bind, drop) in [
        (
            "binding for select * from t where i>100 using select * from t use index(index_t) where i>100",
            "binding for select * from t where i>99 using select * from t use index(index_t) where i>99",
            "select * from t where i          >      30.0",
            "select * from `test` . `t` where `i` > ?",
            "SELECT * FROM `test`.`t` USE INDEX (`index_t`) WHERE `i` > 99",
            "binding for select * from t where i>100",
        ),
        (
            "binding for select * from t union all select * from t using select * from t use index(index_t) union all select * from t use index()",
            "",
            "select * from t union all         select * from t",
            "select * from `test` . `t` union all select * from `test` . `t`",
            "SELECT * FROM `test`.`t` USE INDEX (`index_t`) UNION ALL SELECT * FROM `test`.`t` USE INDEX ()",
            "binding for select * from t union all select * from t",
        ),
    ] {
        util_clean_binding_env(&mut tk);
        for sql in [
            "drop table if exists t",
            "drop table if exists t1",
            "create table t(i int, s varchar(20))",
            "create table t1(i int, s varchar(20))",
            "create index index_t on t(i,s)",
        ] {
            tk.must_exec(sql);
        }
        tk.must_exec(&format!("create global {create}"));
        if !overlay.is_empty() {
            tk.must_exec(&format!("create global {overlay}"));
        }
        let expected = |binding: Option<Arc<Binding>>| {
            let binding = binding.expect(query);
            assert_eq!(
                (&*binding.original_sql, &*binding.bind_sql, &*binding.db, binding.status),
                (origin, bind, "test", "enabled")
            );
        };
        expected(matching_binding(&handle, query));
        let shown = tk.must_query("show global bindings");
        assert_eq!(shown.len(), 1, "{query}");
        assert_eq!(shown.rows()[0][..4], [origin, bind, "test", "enabled"]);
        let fresh = freshly_loaded(&mut tk);
        assert_eq!(fresh.get_all_bindings().len(), 1, "{query}");
        expected(matching_binding(&fresh, query));

        tk.must_exec(&format!("drop global {drop}"));
        assert_eq!(tk.affected_rows(), 1, "{query}");
        assert!(matching_binding(&handle, query).is_none());
        assert!(freshly_loaded(&mut tk).get_all_bindings().is_empty());
        tk.must_query("show global bindings").check_empty();
        tk.must_exec("delete from mysql.bind_info where source != 'builtin'");
    }
}

/// Go `TestOutdatedInfoSchema`.
#[test]
fn test_outdated_info_schema() {
    let mut tk = TestKit::new();
    let create = "create global binding for select * from t using select * from t use index(idx)";
    tk.must_exec("create table t(a int, b int, index idx(a))");
    tk.must_exec(create);
    binding_handle(&mut tk).load_from_storage_to_cache(false, false).unwrap();
    util_clean_binding_env(&mut tk);
    tk.must_exec(create);
}

/// Go `TestReloadBindings`.
#[test]
fn test_reload_bindings() {
    let mut tk = TestKit::new();
    tk.must_exec("create table t(a int, b int, index idx(a))");
    tk.must_exec("create global binding for select * from t using select * from t use index(idx)");
    assert_eq!(tk.must_query("show global bindings").len(), 1);
    assert_eq!(tk.must_query("select * from mysql.bind_info where source != 'builtin'").len(), 1);
    tk.must_exec("drop global binding for select * from t");
    tk.must_query("show global bindings").check_empty();
}

/// Go `TestGCBindRecord`.
#[test]
fn test_gc_bind_record() {
    set_lease(std::time::Duration::ZERO);
    let mut tk = TestKit::new();
    let handle = binding_handle(&mut tk);
    let stored = "select status from mysql.bind_info where original_sql = 'select * from `test` . `t` where `a` = ?'";
    tk.must_exec("create table t(a int, b int, key(a))");
    tk.must_exec("create global binding for select * from t where a = 1 using select * from t use index(a) where a = 1");
    for _ in 0..2 {
        let shown = tk.must_query("show global bindings");
        assert_eq!(shown.len(), 1);
        assert_eq!(shown.rows()[0][0], "select * from `test` . `t` where `a` = ?");
        assert_eq!(shown.rows()[0][3], "enabled");
        tk.must_query(stored).check(["enabled"]);
        handle.gc_binding().unwrap();
    }
    tk.must_exec("drop global binding for select * from t where a = 1");
    tk.must_query("show global bindings").check_empty();
    tk.must_query(stored).check(["deleted"]);
    handle.gc_binding().unwrap();
    tk.must_query("show global bindings").check_empty();
    tk.must_query(stored).check_empty();
}

/// Go `TestShowGlobalBindings`: the newest binding first. A session binding's
/// time has milliseconds, so two made within one have no order.
#[test]
fn test_show_global_bindings() {
    let mut tk = TestKit::new();
    for sql in
        ["create database SPM", "use SPM", "create table t(a int, b int, key(a))", "create table t0(a int, b int, key(a))"]
    {
        tk.must_exec(sql);
    }
    tk.must_query("show global bindings").check_empty();
    for sql in [
        "create global binding using select * from `spm` . `t` USE INDEX (`a`)",
        "create global binding using select * from `spm` . `t0` USE INDEX (`a`)",
        "create global binding using select /*+ use_index(`t` `a`)*/ * from `spm` . `t`",
        "create global binding using select /*+ use_index(`t0` `a`)*/ * from `spm` . `t0`",
        "admin reload bindings",
    ] {
        tk.must_exec(sql);
    }
    tk.must_query("show global bindings").check_at(&[0], ["select * from `spm` . `t0`", "select * from `spm` . `t`"]);
    tk.must_query("show session bindings").check_empty();
    for (column, table) in [("a", "t"), ("a", "t0"), ("b", "t"), ("b", "t0")] {
        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(1));
        tk.must_exec(&format!(
            "create session binding for select {column} from {table} using select {column} from {table}"
        ));
    }
    tk.must_query("show session bindings").check_at(
        &[0],
        [
            "select `b` from `spm` . `t0`",
            "select `b` from `spm` . `t`",
            "select `a` from `spm` . `t0`",
            "select `a` from `spm` . `t`",
        ],
    );
}

/// Go `TestBindUsageInfo`, without its waits: a second between two uses
/// changes nothing here.
#[test]
fn test_bind_usage_info() {
    tidb_bindinfo::binding_utils::set_update_binding_usage_info_batch_size(2);
    tidb_bindinfo::binding_utils::set_max_write_interval(std::time::Duration::from_micros(100));
    let mut tk = TestKit::new();
    let handle = binding_handle(&mut tk);
    tk.must_exec("set @@tidb_opt_enable_fuzzy_binding=1");
    for i in 1..=5 {
        tk.must_exec(&format!("create table t{i}(a int, b int, c int, key idx_b(b), key idx_c(c))"));
    }
    let execute = ["execute stmt1", "execute stmt2", "execute stmt3"];
    let select = "select * from t1, t2, t3, t4, t5";
    for sql in [
        "prepare stmt1 from 'delete from t1 where b = 1 and c > 1'",
        "prepare stmt2 from 'delete t1, t2 from t1 inner join t2 on t1.b = t2.b'",
        "prepare stmt3 from 'update t1 set a = 1 where b = 1 and c > 1'",
        "execute stmt1",
        "create global binding for delete from t1 where b = 1 and c > 1 using delete /*+ use_index(t1,idx_c) */ from t1 where b = 1 and c > 1",
        "create global binding for delete t1, t2 from t1 inner join t2 on t1.b = t2.b using delete /*+ inl_join(t1) */ t1, t2 from t1 inner join t2 on t1.b = t2.b",
        "create global binding for update t1 set a = 1 where b = 1 and c > 1 using update /*+ use_index(t1,idx_c) */ t1 set a = 1 where b = 1 and c > 1",
        "create global binding using select /*+ leading(t1, t2, t3, t4, t5) */ * from *.t1, *.t2, *.t3, *.t4, *.t5",
        select,
        "execute stmt1",
    ] {
        tk.must_exec(sql);
    }
    let checklist = [
        "5ce1df6eadf8b24222668b1bd2e995b72d4c88e6fe9340d8b13e834703e28c32",
        "5d3975ef2160c1e0517353798dac90a9914095d82c025e7cd97bd55aeb804798",
        "9d3995845aef70ba086d347f38a4e14c9705e966f7c5793b9fa92194bca2bbef",
        "aa3c510b94b9d680f729252ca88415794c8a4f52172c5f9e06c27bee57d08329",
    ];
    let ours = format!("original_sql != '{BUILTIN_PSEUDO_SQL_4_BIND_LOCK}'");
    let used = format!("select sql_digest from mysql.bind_info where {ours} and last_used_date is not null");
    let reset = format!("update mysql.bind_info set last_used_date = null where {ours}");
    tk.must_query(&format!("select sql_digest, last_used_date from mysql.bind_info where {ours} order by sql_digest"))
        .check(checklist.map(|digest| format!("{digest} <nil>")));
    let write = || {
        std::thread::sleep(std::time::Duration::from_millis(2));
        handle.update_binding_usage_info_to_storage().unwrap();
    };
    write();
    // The cross-database SELECT and the first DELETE.
    assert_eq!(tk.must_query(&used).len(), 2);
    for _ in 0..2 {
        for sql in execute.into_iter().chain([select]) {
            tk.must_exec(sql);
        }
        tk.must_exec(&reset);
        write();
        for digest in checklist {
            let binding = handle.get_binding(digest).expect(digest);
            assert!(binding.last_saved_at() >= binding.last_used_at(), "{digest}");
        }
        assert_eq!(tk.must_query(&used).len(), 4);
    }
    tk.must_exec(&reset);
    write();
    tk.must_query(&used).check_empty();
    for sql in execute {
        tk.must_exec(sql);
    }
    write();
    assert_eq!(tk.must_query(&used).len(), 3);
    tk.must_exec(&reset);
    tk.must_exec("set @@global.tidb_enable_binding_usage=0");
    for sql in execute.into_iter().chain([select]) {
        tk.must_exec(sql);
    }
    write();
    tk.must_query(&used).check_empty();
}

/// Go's plan hooks read `sctx.GetLatestInfoSchema()`: a pooled session plans
/// over a table created after its own last statement.
#[test]
fn plan_exploration_reads_the_latest_schema() {
    let mut tk = TestKit::new();
    let handle = binding_handle(&mut tk);
    let mut answer = None;
    handle
        .s_pool()
        .with_session(&mut |sctx| {
            sctx.sql_executor().execute_internal(&tidb_sqlexec::BackgroundContext, "select 1", &[]).unwrap();
            tk.must_exec("create table later(a int, key(a))");
            let stmt = tidb_parser::parse("select a from test.later").unwrap();
            let found = sctx.table_info_by_name("test", "later").is_some();
            answer = Some((found, sctx.calculate_plan_digest(&stmt).map(|digest| digest.len())));
            true
        })
        .unwrap();
    let (found, digest) = answer.unwrap();
    assert!(found);
    assert_eq!(digest.unwrap(), 64);
}
