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

//! Privilege checks and SHOW GRANTS as `privilege/privileges.test` records
//! them on this branch's Go.

use crate::tests_support::{authenticated_session, row_text, session_as, session_with_privileges};
use crate::Session;

fn setup() -> (tidb_privilege::PrivilegeRegistry, Session) {
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let root = authenticated_session(&registry, "root", "%");
    (registry, root)
}

fn error_of(session: &mut Session, sql: &str) -> (u16, String) {
    let error = session
        .run(sql)
        .err()
        .unwrap_or_else(|| panic!("{sql} was accepted"));
    let mysql = error.to_mysql_error();
    (mysql.code, mysql.message)
}

/// Go master `showGrants` (#70774) escapes the account and each role as
/// identifiers (`formatAccountName`), as it does schema and table names; a
/// bare SHOW GRANTS is titled "Grants for User".
#[test]
fn show_grants_quotes_accounts_as_go_does() {
    let (registry, mut root) = setup();
    root.run("create user u1, r1").unwrap();
    root.run("grant select on test.* to u1").unwrap();
    root.run("grant r1 to u1").unwrap();
    let (columns, rows) = crate::tests_support::query_text(&mut root, "show grants for u1");
    assert_eq!(columns, vec!["Grants for u1@%"]);
    assert_eq!(
        rows,
        vec![
            vec!["GRANT USAGE ON *.* TO `u1`@`%`"],
            vec!["GRANT SELECT ON `test`.* TO `u1`@`%`"],
            vec!["GRANT `r1`@`%` TO `u1`@`%`"],
        ]
    );
    let mut u1 = session_as(&registry, root.shared_catalog(), "u1", "%");
    let (columns, _) = crate::tests_support::query_text(&mut u1, "show grants");
    assert_eq!(columns, vec!["Grants for User"]);
    root.run("create user r2").unwrap();
    let mut u1 = session_as(&registry, root.shared_catalog(), "u1", "%");
    assert_eq!(
        error_of(&mut u1, "show grants for current_user() using r2"),
        (3530, "`r2`@`%` is not granted to u1@%".to_owned())
    );
}

/// Go `buildAdmin` needs SUPER for every ADMIN statement past its early
/// returns, refused as `ErrPrivilegeCheckFail`; FLUSH PLAN CACHE is one of
/// those early returns.
#[test]
fn admin_statements_need_super() {
    let (registry, mut root) = setup();
    root.run("create user plain").unwrap();
    root.run("create table test.admin_t(a int, key idx_a(a))")
        .unwrap();
    let mut plain = session_as(&registry, root.shared_catalog(), "plain", "%");
    for sql in [
        "admin check table test.admin_t",
        "admin checksum table test.admin_t",
        "admin show ddl jobs",
        "admin cancel ddl jobs 10",
        "admin show slow recent 3",
        "admin set bdr role primary",
    ] {
        assert_eq!(
            error_of(&mut plain, sql),
            (8121, "privilege check for 'Super' fail".to_owned()),
            "{sql}"
        );
    }
    plain.run("admin flush session plan_cache").unwrap();
}

/// Go's `ErrSpecificAccessDenied` (1227) visits: PLACEMENT_ADMIN for a
/// placement policy, FILE for SELECT ... INTO OUTFILE, PROCESS for
/// CLUSTER_INFO.
#[test]
fn specific_privileges_are_refused_by_name() {
    let (registry, mut root) = setup();
    root.run("create user plain").unwrap();
    root.run("create table test.t (c int)").unwrap();
    let mut plain = session_as(&registry, root.shared_catalog(), "plain", "%");
    for (sql, needed) in [
        (
            "create placement policy x primary_region='cn-east-1' regions='cn-east-1'",
            "SUPER or PLACEMENT_ADMIN",
        ),
        (
            "drop placement policy if exists x",
            "SUPER or PLACEMENT_ADMIN",
        ),
        (
            "select 1 into outfile '/tmp/doesntmatter-no-permissions'",
            "FILE",
        ),
        ("select * from information_schema.cluster_info", "PROCESS"),
        // Go master (ff28966df44) `buildDDL`'s masking-policy visits.
        (
            "create masking policy p on test.t(c) as c",
            "SUPER or CREATE MASKING POLICY",
        ),
        (
            "create or replace masking policy p on test.t(c) as c",
            "SUPER or CREATE MASKING POLICY",
        ),
    ] {
        assert_eq!(
            error_of(&mut plain, sql),
            (
                1227,
                format!(
                    "Access denied; you need (at least one of) the {needed} privilege(s) for this operation"
                )
            ),
            "{sql}"
        );
    }
    root.run("grant placement_admin on *.* to plain").unwrap();
    let mut plain = session_as(&registry, root.shared_catalog(), "plain", "%");
    plain
        .run("create placement policy x primary_region='cn-east-1' regions='cn-east-1'")
        .unwrap();
}

/// Go `buildSelect`: a locking read also needs DELETE, UPDATE or LOCK
/// TABLES on each table it locks.
#[test]
fn a_locking_read_needs_a_write_or_lock_privilege() {
    let (registry, mut root) = setup();
    root.run("create user foo").unwrap();
    root.run("create table test.t (x int)").unwrap();
    root.run("create table test.t1 (x int)").unwrap();
    root.run("grant select on test.* to foo").unwrap();
    let mut foo = session_as(&registry, root.shared_catalog(), "foo", "%");
    foo.run("use test").unwrap();
    assert_eq!(
        error_of(&mut foo, "select * from t for update"),
        (
            1142,
            "SELECT with locking clause command denied to user 'foo'@'%' for table 't'".to_owned()
        )
    );
    root.run("grant update on test.t to foo").unwrap();
    let mut foo = session_as(&registry, root.shared_catalog(), "foo", "%");
    foo.run("use test").unwrap();
    assert_eq!(
        row_text(foo.run("select * from t for update")),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        error_of(&mut foo, "select * from t, t1 where t.x = t1.x for update"),
        (
            1142,
            "SELECT with locking clause command denied to user 'foo'@'%' for table 't1'".to_owned()
        )
    );
}

/// `executor/explain.test`: under EXPLAIN Go's `BuildDataSourceFromView`
/// wants SHOW VIEW on every view it expands and SELECT on a view nested in
/// another, refusing either with `ErrViewNoExplain` (1345); the statement
/// itself still runs on SELECT alone.
#[test]
fn explain_over_a_view_needs_show_view_and_select_on_nested_views() {
    let (registry, mut root) = setup();
    root.run("create database ev").unwrap();
    root.run("create table ev.t (id int)").unwrap();
    root.run("create view ev.v as select * from ev.t").unwrap();
    root.run("create view ev.v1 as select * from ev.t").unwrap();
    root.run("create view ev.v2 as select * from ev.v1")
        .unwrap();
    root.run("create user explainer").unwrap();
    root.run("grant select on ev.v to explainer").unwrap();
    root.run("grant select, show view on ev.v2 to explainer")
        .unwrap();
    root.run("grant show view on ev.v1 to explainer").unwrap();
    let mut user = session_as(&registry, root.shared_catalog(), "explainer", "%");
    user.run("select * from ev.v").unwrap();
    let denied = (
        1345,
        "EXPLAIN/SHOW can not be issued; lacking privileges for underlying table".to_owned(),
    );
    assert_eq!(
        error_of(&mut user, "explain format='plan_tree' select * from ev.v"),
        denied
    );
    assert_eq!(
        error_of(&mut user, "explain format='plan_tree' select * from ev.v2"),
        denied
    );
    root.run("grant select on ev.v1 to explainer").unwrap();
    let mut user = session_as(&registry, root.shared_catalog(), "explainer", "%");
    user.run("explain format='plan_tree' select * from ev.v2")
        .unwrap();
}

/// Go's `StmtCtx.ViewDepth` counts every view a statement expands, nested or
/// not, so under EXPLAIN the second view of a join needs SELECT of the reader
/// too, and `BuildDataSourceFromView` refuses it with `ErrViewNoExplain` while
/// it plans -- before `CheckPrivilege` could report the statement's own
/// SELECT visit on that view (1142).
#[test]
fn explain_needs_select_on_every_view_after_the_first() {
    let (registry, mut root) = setup();
    root.run("create database ev").unwrap();
    root.run("create table ev.t (id int)").unwrap();
    root.run("create view ev.v as select * from ev.t").unwrap();
    root.run("create view ev.v1 as select * from ev.t").unwrap();
    root.run("create user explainer").unwrap();
    root.run("grant select, show view on ev.v to explainer").unwrap();
    root.run("grant show view on ev.v1 to explainer").unwrap();
    let mut user = session_as(&registry, root.shared_catalog(), "explainer", "%");
    assert_eq!(
        error_of(
            &mut user,
            "explain format='plan_tree' select * from ev.v join ev.v1"
        ),
        (
            1345,
            "EXPLAIN/SHOW can not be issued; lacking privileges for underlying table".to_owned(),
        )
    );
}

/// `privilege/privileges.test`: Go's `fetchShowColumns` wants a column
/// privilege on the table (refusing as a denied SELECT), SHOW CREATE TABLE
/// any privilege but CREATE TEMPORARY TABLES (refusing as a denied SHOW),
/// and `information_schema.COLUMNS.PRIVILEGES` lists only the column
/// privileges the user holds.
#[test]
fn show_columns_show_create_and_column_privileges_follow_the_grants() {
    let (registry, mut root) = setup();
    root.run("create database sp").unwrap();
    root.run("create table sp.t1 (a int)").unwrap();
    root.run("create view sp.v as select 1").unwrap();
    root.run("create user nobody, viewer").unwrap();
    root.run("grant show view on sp.v to viewer").unwrap();
    let mut nobody = session_as(&registry, root.shared_catalog(), "nobody", "%");
    assert_eq!(
        error_of(&mut nobody, "show create table sp.t1"),
        (
            1142,
            "SHOW command denied to user 'nobody'@'%' for table 't1'".to_owned()
        )
    );
    let mut viewer = session_as(&registry, root.shared_catalog(), "viewer", "%");
    assert_eq!(
        error_of(&mut viewer, "desc sp.v"),
        (
            1142,
            "SELECT command denied to user 'viewer'@'%' for table 'v'".to_owned()
        )
    );
    root.run("grant update, select on sp.v to viewer").unwrap();
    let mut viewer = session_as(&registry, root.shared_catalog(), "viewer", "%");
    viewer.run("desc sp.v").unwrap();
    assert_eq!(
        row_text(viewer.run(
            "select privileges from information_schema.columns where table_schema='sp' and table_name='v'"
        )),
        [["select,update"]]
    );
}

/// Go `requireInsertAndSelectPriv` names the table as written
/// (`tbl.Name.O`), and `RequestVerification` refuses INSERT on a memory
/// database before any grant is read -- even `ALL ON *.*` (captured from Go
/// on this branch).
#[test]
fn stats_lock_names_the_table_as_written_and_refuses_memory_databases() {
    let (registry, mut root) = setup();
    root.run("create user foo").unwrap();
    root.run("create table test.T1 (x int)").unwrap();
    root.run("grant select on test.* to foo").unwrap();
    let mut foo = session_as(&registry, root.shared_catalog(), "foo", "%");
    foo.run("use test").unwrap();
    assert_eq!(
        error_of(&mut foo, "lock stats T1"),
        (
            1142,
            "INSERT command denied to user 'foo'@'%' for table 'T1'".to_owned()
        )
    );
    root.run("grant all on *.* to foo").unwrap();
    let mut foo = session_as(&registry, root.shared_catalog(), "foo", "%");
    assert_eq!(
        error_of(&mut foo, "lock stats information_schema.TABLES"),
        (
            1142,
            "INSERT command denied to user 'foo'@'%' for table 'TABLES'".to_owned()
        )
    );
}

/// Go `executeFlush` for PRIVILEGES calls `NotifyUpdateAllUsersPrivilege`,
/// which reloads this node AND announces the change to every peer.
#[test]
fn flush_privileges_announces_the_reload_to_peers() {
    let mut session = Session::new();
    let announced = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = std::sync::Arc::clone(&announced);
    session.set_privilege_change_notifier(std::sync::Arc::new(move || {
        counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }));
    session.run("FLUSH PRIVILEGES").unwrap();
    assert_eq!(announced.load(std::sync::atomic::Ordering::SeqCst), 1);
}

/// Go `buildSet` checks every GLOBAL assignment's privilege before any
/// assignment runs, removed variables included: a denied SET changes
/// nothing (captured from Go on this branch).
#[test]
fn set_checks_every_global_privilege_before_applying_any() {
    let (registry, mut root) = setup();
    root.run("create user nosuper").unwrap();
    let mut user = session_as(&registry, root.shared_catalog(), "nosuper", "%");
    let denied = (
        1227,
        "Access denied; you need (at least one of) the SUPER or SYSTEM_VARIABLES_ADMIN privilege(s) for this operation"
            .to_owned(),
    );
    assert_eq!(
        error_of(
            &mut user,
            "set sql_mode = 'ANSI', global max_connections = 10"
        ),
        denied
    );
    assert_eq!(
        row_text(user.run("select @@sql_mode")),
        [["ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_AUTO_CREATE_USER,NO_ENGINE_SUBSTITUTION"]]
    );
    assert_eq!(
        error_of(&mut user, "set global tidb_enable_alter_placement = 1"),
        denied
    );
}

/// Go `buildUpdateLists` / `buildDelete` append each write target's
/// visitInfo as `DBName.L` and `TableName.L`. An UPDATE's visitInfo carries
/// no error, so a denial is `ErrPrivilegeCheckFail` (8121); DELETE's carries
/// `ErrTableaccessDenied` naming `TableName.L`, `t` however the statement
/// spelled it.
#[test]
fn write_privilege_errors_name_the_lowered_table() {
    let (registry, mut root) = setup();
    root.run("create user foo").unwrap();
    root.run("create table test.t (x int)").unwrap();
    root.run("grant select on test.* to foo").unwrap();
    let mut foo = session_as(&registry, root.shared_catalog(), "foo", "%");
    foo.run("use test").unwrap();
    assert_eq!(
        error_of(&mut foo, "update T set x = 1"),
        (8121, "privilege check for 'Update' fail".to_owned())
    );
    assert_eq!(
        error_of(&mut foo, "delete from T"),
        (
            1142,
            "DELETE command denied to user 'foo'@'%' for table 't'".to_owned()
        )
    );
}

/// Go `IsDynamicPrivilege` and the grant writers compare
/// `strings.ToUpper(name)`: `backup_adm\u{131}n` (dotless `\u{131}` uppercases
/// to `I`) is BACKUP_ADMIN.
#[test]
fn dynamic_privilege_names_fold_with_go_to_upper() {
    let (_registry, mut root) = setup();
    root.run("create user foo").unwrap();
    root.run("grant backup_adm\u{131}n on *.* to foo").unwrap();
    assert_eq!(
        row_text(root.run("show grants for foo")),
        vec![
            vec!["GRANT USAGE ON *.* TO `foo`@`%`".to_owned()],
            vec!["GRANT BACKUP_ADMIN ON *.* TO `foo`@`%`".to_owned()]
        ]
    );
}

/// Go `grantDynamicPriv` uppercases the written name with `strings.ToUpper`
/// before its level check, so 3619 names `BACKUP_ADMIN` for `backup_adm\u{131}n`
/// (dotless `\u{131}` uppercases to `I`), alone or beside a static privilege.
/// Captured from a Go TiDB.
#[test]
fn a_misplaced_dynamic_privilege_is_named_in_go_upper_case() {
    let (_registry, mut root) = setup();
    root.run("create user foo").unwrap();
    for sql in [
        "grant backup_adm\u{131}n on test.* to foo",
        "grant backup_adm\u{131}n, select on test.* to foo",
        "revoke backup_adm\u{131}n on test.* from foo",
    ] {
        assert_eq!(
            error_of(&mut root, sql),
            (
                3619,
                "Illegal privilege level specified for BACKUP_ADMIN".to_owned()
            ),
            "{sql}"
        );
    }
}

/// Go `GeneratePlanCacheStmtWithAST` builds the prepared statement
/// (`destBuilder.Build`) before `checkPreparedPriv`, for an UPDATE as for a
/// query, so an unknown column is reported ahead of the missing privilege.
/// Go tidb-server over the wire, user `u` with no grants: 1054, 1142, 1054.
#[test]
fn prepare_builds_the_statement_before_checking_its_privileges_like_go() {
    let (registry, mut root) = setup();
    root.run("create database pp").unwrap();
    root.run("create table pp.t(a int)").unwrap();
    root.run("create user u").unwrap();
    let mut u = session_as(&registry, root.shared_catalog(), "u", "%");
    assert_eq!(
        error_of(&mut u, "prepare s1 from 'select nosuch from pp.t'"),
        (1054, "Unknown column 'nosuch' in 'field list'".to_owned())
    );
    assert_eq!(
        error_of(&mut u, "prepare s2 from 'select a from pp.t'"),
        (1142, "SELECT command denied to user 'u'@'%' for table 't'".to_owned())
    );
    assert_eq!(
        error_of(&mut u, "prepare s3 from 'update pp.t set nosuch = 1'"),
        (1054, "Unknown column 'nosuch' in 'field list'".to_owned())
    );
}

/// Go `UserPrivileges.RequestVerification`: "PROCESS is the same with
/// SELECT for metrics_schema" on a metric table. A Go testkit capture, each
/// result drained: without PROCESS, SELECT and SHOW CREATE TABLE on
/// `metrics_schema.up` are refused with 1142; with it, the SELECT reaches
/// the metric query (no PD here) and SHOW CREATE TABLE passes. DESC asks for
/// any privilege (a multi-bit mask, which the rule leaves alone) and is
/// refused either way.
#[test]
fn process_admits_a_metrics_schema_table_like_go() {
    let mut tk = session_with_privileges();
    tk.run("create user u1@localhost").unwrap();
    tk.run("create user u2@localhost").unwrap();
    tk.run("grant process on *.* to u2@localhost").unwrap();
    let registry = tk.privileges.clone().unwrap();
    let mut answers = Vec::new();
    for user in ["u1", "u2"] {
        let mut tk1 = session_as(&registry, tk.catalog.clone(), user, "localhost");
        for sql in [
            "select * from metrics_schema.up",
            "select * from metrics_schema.uptime",
            "desc metrics_schema.up",
            "show create table metrics_schema.up",
        ] {
            let answer = match tk1.run(sql) {
                Ok(_) => "<nil>".to_owned(),
                Err(error) => {
                    let error = error.to_mysql_error();
                    format!("{} {}", error.code, error.message)
                }
            };
            answers.push(format!("{user} | {sql} | {answer}"));
        }
    }
    assert_eq!(
        answers,
        [
            "u1 | select * from metrics_schema.up | 1142 SELECT command denied to user 'u1'@'localhost' for table 'up'",
            "u1 | select * from metrics_schema.uptime | 1142 SELECT command denied to user 'u1'@'localhost' for table 'uptime'",
            "u1 | desc metrics_schema.up | 1142 SELECT command denied to user 'u1'@'localhost' for table 'up'",
            "u1 | show create table metrics_schema.up | 1142 SHOW command denied to user 'u1'@'localhost' for table 'up'",
            "u2 | select * from metrics_schema.up | 1105 query metric error: pd unavailable",
            "u2 | select * from metrics_schema.uptime | 1105 query metric error: pd unavailable",
            "u2 | desc metrics_schema.up | 1142 SELECT command denied to user 'u2'@'localhost' for table 'up'",
            "u2 | show create table metrics_schema.up | <nil>",
        ]
    );
}

/// Go master `TestCheckTablePrivilege`'s "delete join privileges" (#71253):
/// only an unqualified SINGLE-table DELETE may skip the SELECT check; a join
/// reads its tables through ON/USING even without a WHERE clause.
#[test]
fn delete_join_requires_select_on_every_joined_table() {
    let (registry, mut root) = setup();
    for sql in [
        "create database delete_priv_a",
        "create database delete_priv_b",
        "create table delete_priv_a.t(id int)",
        "create table delete_priv_b.t(id int)",
        "insert into delete_priv_a.t values (1)",
        "insert into delete_priv_b.t values (1)",
        "create user 'delete_join'@'localhost'",
        "grant select,delete on delete_priv_a.* to 'delete_join'@'localhost'",
    ] {
        root.run(sql).unwrap();
    }
    for query in [
        "delete a from delete_priv_a.t a join delete_priv_b.t b where a.id=b.id",
        "delete a from delete_priv_a.t a join delete_priv_b.t b on a.id=b.id",
        "delete a from delete_priv_a.t a join delete_priv_b.t b using(id)",
        "delete a from (delete_priv_a.t a join delete_priv_b.t b on a.id=b.id)",
        "delete a from delete_priv_b.t b join delete_priv_a.t a on a.id=b.id",
    ] {
        let mut user = session_as(&registry, root.shared_catalog(), "delete_join", "localhost");
        user.run("begin").unwrap();
        assert_eq!(error_of(&mut user, query).0, 1142, "{query}");
        user.run("rollback").unwrap();
    }
    root.run("grant select on delete_priv_b.* to 'delete_join'@'localhost'").unwrap();
    let mut user_with_b = session_as(&registry, root.shared_catalog(), "delete_join", "localhost");
    user_with_b.run("begin").unwrap();
    assert_eq!(
        user_with_b.run("delete a from delete_priv_a.t a join delete_priv_b.t b on a.id=b.id").unwrap(),
        crate::StmtResult::Affected(1)
    );
    user_with_b.run("rollback").unwrap();
    root.run("revoke select on delete_priv_a.* from 'delete_join'@'localhost'").unwrap();
    // Keep DELETE-only access for unqualified single-table forms, without the
    // fast path.
    let mut user = session_as(&registry, root.shared_catalog(), "delete_join", "localhost");
    user.run("set tidb_opt_fix_control='52592:ON'").unwrap();
    for query in [
        "delete from delete_priv_a.t",
        "delete a from delete_priv_a.t a",
        "delete from a using delete_priv_a.t a",
        "delete a from (delete_priv_a.t a)",
        "delete from a using (delete_priv_a.t a)",
    ] {
        user.run("begin").unwrap();
        assert_eq!(user.run(query).unwrap(), crate::StmtResult::Affected(1), "{query}");
        user.run("rollback").unwrap();
    }
    assert_eq!(
        error_of(&mut user, "delete a from delete_priv_a.t a join delete_priv_a.t b on a.id=b.id").0,
        1142
    );
    let (_, rows) = crate::tests_support::query_text(&mut root, "select * from delete_priv_a.t");
    assert_eq!(rows, vec![vec!["1"]]);
}

/// Go `TestInstancePlanCachePrivilegeCheck`'s cached-plan cases
/// (032f17c27bc): a cached plan -- PointGet included, with or without a
/// parameter -- rechecks the user's privileges on every EXECUTE, so a
/// revoke (or an inactive role) refuses it with 1142 and a grant reuses
/// the cache again.
#[test]
fn cached_point_get_plans_recheck_privileges() {
    use crate::tests_support::{authenticated_session, err_code, row_text, session_as};
    for instance in [0, 1] {
        let registry = tidb_privilege::PrivilegeRegistry::default();
        let mut tk = authenticated_session(&registry, "root", "%");
        let run = |session: &mut Session, sql: &str| match session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}")) {
            output @ crate::StmtResult::Rows(_) => row_text(Ok(output)),
            _ => Vec::new(),
        };
        run(&mut tk, &format!("set global tidb_enable_instance_plan_cache={instance}"));
        for sql in [
            "create table t (a int, primary key(a))",
            "insert into t values(0)",
            "CREATE USER 'u1'",
            "grant select on test.t to 'u1'",
        ] {
            run(&mut tk, sql);
        }
        let mut u1 = session_as(&registry, tk.shared_catalog(), "u1", "%");
        let cached = |u1: &mut Session| run(u1, "select @@last_plan_from_cache")[0][0].clone();
        run(&mut u1, "prepare st from 'select a from test.t where a<1'");
        run(&mut u1, "execute st");
        run(&mut u1, "execute st");
        assert_eq!(cached(&mut u1), "1", "instance={instance}");
        run(&mut u1, "set @point_key=0");
        run(&mut u1, "prepare point_stmt from 'select * from test.t where a=?'");
        assert_eq!(run(&mut u1, "execute point_stmt using @point_key"), [["0"]]);
        assert_eq!(run(&mut u1, "execute point_stmt using @point_key"), [["0"]]);
        assert_eq!(cached(&mut u1), "1", "instance={instance}");
        run(&mut tk, "revoke select on test.t from 'u1'");
        assert_eq!(err_code(u1.run("execute point_stmt using @point_key")), 1142, "instance={instance}");
        assert!(u1.run("execute st").is_err(), "instance={instance}");

        run(&mut tk, "grant select on test.t to 'u1'");
        run(&mut u1, "execute st");
        assert_eq!(cached(&mut u1), "1", "instance={instance}");
        assert_eq!(run(&mut u1, "execute point_stmt using @point_key"), [["0"]]);
        assert_eq!(cached(&mut u1), "1", "instance={instance}");
        for sql in [
            "revoke select on test.t from 'u1'",
            "create role 'point_reader'",
            "grant select on test.t to 'point_reader'",
            "grant 'point_reader' to 'u1'",
        ] {
            run(&mut tk, sql);
        }
        run(&mut u1, "set role all");
        assert_eq!(run(&mut u1, "execute point_stmt using @point_key"), [["0"]]);
        run(&mut u1, "set role none");
        assert_eq!(err_code(u1.run("execute point_stmt using @point_key")), 1142, "instance={instance}");
        run(&mut u1, "set role all");
        assert_eq!(run(&mut u1, "execute point_stmt using @point_key"), [["0"]]);
        // The literal point plan is checked too before its executor is reused.
        run(&mut u1, "prepare literal_point from 'select * from test.t where a=0'");
        assert_eq!(run(&mut u1, "execute literal_point"), [["0"]]);
        run(&mut tk, "revoke select on test.t from 'point_reader'");
        assert_eq!(err_code(u1.run("execute literal_point")), 1142, "instance={instance}");
        run(&mut tk, "set global tidb_enable_instance_plan_cache=0");
    }
}

/// The statement privilege checks are kept across statements while their
/// inputs are unchanged, read the registry live (a later GRANT is seen
/// through kept checks), and are rebuilt when an input changes (SET ROLE).
#[test]
fn statement_privilege_checks_are_reused_until_an_input_changes() {
    let (registry, mut root) = setup();
    for sql in [
        "create table t (a int)",
        "create user u1",
        "create role r1",
        "grant select on test.t to r1",
        "grant r1 to u1",
    ] {
        root.run(sql).unwrap();
    }
    let mut u1 = session_as(&registry, root.shared_catalog(), "u1", "%");
    let select = |checks: &tidb_executor::stmt_ctx_build::StatementPrivilegeChecks| {
        (checks.session.as_ref().expect("an enforcing session"))("test", "t", "", tidb_mysql::SelectPriv)
    };
    let first = u1.statement_privilege_checks();
    let again = u1.statement_privilege_checks();
    assert!(std::sync::Arc::ptr_eq(first.session.as_ref().unwrap(), again.session.as_ref().unwrap()));
    assert!(!select(&again), "r1 is not active");
    root.run("grant insert on test.t to u1").unwrap();
    assert!((again.session.as_ref().unwrap())("test", "t", "", tidb_mysql::InsertPriv), "kept checks read grants live");
    u1.run("set role all").unwrap();
    let with_role = u1.statement_privilege_checks();
    assert!(!std::sync::Arc::ptr_eq(first.session.as_ref().unwrap(), with_role.session.as_ref().unwrap()));
    assert!(select(&with_role), "the active role grants SELECT");
    u1.run("set role none").unwrap();
    assert!(!select(&u1.statement_privilege_checks()));
}

/// The plan privilege check is kept across statements while its inputs are
/// unchanged, and rebuilt when one changes (SET ROLE, a local temporary
/// table); a kept check answers with the session's current grants.
#[test]
fn the_plan_privilege_check_is_reused_until_an_input_changes() {
    let (registry, mut root) = setup();
    for sql in [
        "create table t (a int)",
        "create user u1",
        "create role r1",
        "grant select on test.t to r1",
        "grant r1 to u1",
        "grant create temporary tables on test.* to u1",
    ] {
        root.run(sql).unwrap();
    }
    let mut u1 = session_as(&registry, root.shared_catalog(), "u1", "%");
    let first = u1.plan_privilege_check_any();
    let again = u1.plan_privilege_check_any();
    assert!(std::sync::Arc::ptr_eq(&first, &again));
    assert!(u1.run("select * from test.t").is_err(), "r1 is not active");
    u1.run("set role all").unwrap();
    let with_role = u1.plan_privilege_check_any();
    assert!(!std::sync::Arc::ptr_eq(&first, &with_role));
    u1.run("select * from test.t").unwrap();
    u1.run("create temporary table test.tmp (a int)").unwrap();
    let with_temporary = u1.plan_privilege_check_any();
    assert!(!std::sync::Arc::ptr_eq(&with_role, &with_temporary));
    u1.run("set role none").unwrap();
    assert!(u1.run("select * from test.t").is_err(), "the role is no longer active");
}

fn denied(command: &str, user: &str, table: &str) -> (u16, String) {
    (1142, format!("{command} command denied to user '{user}'@'%' for table '{table}'"))
}

/// Go `TestExchangePartitionChecksTargetTablePrivileges` (90ecf49213):
/// EXCHANGE PARTITION replaces the data of both tables, so it needs ALTER,
/// INSERT, CREATE and DROP on both, each in its own schema.
#[test]
fn exchange_partition_checks_target_table_privileges() {
    let (registry, mut root) = setup();
    for sql in [
        "create database exchange_src",
        "create database exchange_dst",
        "create table exchange_src.pt (a int primary key) partition by range (a) \
         (partition p0 values less than (100), partition p1 values less than (200))",
        "create table exchange_dst.nt (a int primary key)",
        "create user exchange_low",
        "grant alter, drop on exchange_src.* to exchange_low",
    ] {
        root.run(sql).unwrap();
    }
    let sql = "alter table exchange_src.pt exchange partition p0 with table exchange_dst.nt";
    let mut low = session_as(&registry, root.shared_catalog(), "exchange_low", "%");
    for (command, table, grant) in [
        ("CREATE", "nt", "grant create, insert on exchange_dst.* to exchange_low"),
        ("INSERT", "pt", "grant insert, create on exchange_src.* to exchange_low"),
        ("ALTER", "nt", "grant alter on exchange_dst.* to exchange_low"),
        ("DROP", "nt", "grant drop on exchange_dst.* to exchange_low"),
    ] {
        assert_eq!(error_of(&mut low, sql), denied(command, "exchange_low", table));
        root.run(grant).unwrap();
    }
    low.run(sql).unwrap();
}

/// Go `buildDDL`'s `AlterTableRenameTable`: CREATE and INSERT are checked on
/// the new name in its own schema, and none of EXCHANGE PARTITION's further
/// privileges are.
#[test]
fn alter_table_rename_checks_the_new_schema() {
    let (registry, mut root) = setup();
    for sql in [
        "create database rename_src",
        "create database rename_dst",
        "create table rename_src.t (a int)",
        "create user rename_low",
        "grant alter, drop, create, insert on rename_src.* to rename_low",
    ] {
        root.run(sql).unwrap();
    }
    let mut low = session_as(&registry, root.shared_catalog(), "rename_low", "%");
    let sql = "alter table rename_src.t rename to rename_dst.t2";
    assert_eq!(error_of(&mut low, sql), denied("CREATE", "rename_low", "t2"));
    root.run("grant create on rename_dst.* to rename_low").unwrap();
    assert_eq!(error_of(&mut low, sql), denied("INSERT", "rename_low", "t2"));
    root.run("grant insert on rename_dst.* to rename_low").unwrap();
    low.run(sql).unwrap();
    // The other way: rights in the old schema are not asked of the new one.
    root.run("revoke create, insert on rename_src.* from rename_low").unwrap();
    root.run("create table rename_src.t3 (a int)").unwrap();
    low.run("alter table rename_src.t3 rename to rename_dst.t3").unwrap();
}

/// Go `TestRenameTablesChecksAllPairsPrivileges` (883ce9ac4c).
#[test]
fn rename_tables_checks_all_pairs_privileges() {
    let (registry, mut root) = setup();
    for sql in [
        "create database rename_priv_atk",
        "create database rename_priv_vic",
        "create user rename_low",
        "grant all privileges on rename_priv_atk.* to rename_low",
        "create table rename_priv_atk.pair0a (id int)",
        "create table rename_priv_atk.pair0b (id int)",
        "create table rename_priv_vic.secret (id int)",
    ] {
        root.run(sql).unwrap();
    }
    let mut low = session_as(&registry, root.shared_catalog(), "rename_low", "%");
    let mut tables = || {
        ["rename_priv_atk", "rename_priv_vic"]
            .map(|db| crate::tests_support::query_text(&mut root, &format!("show tables from {db}")).1.concat())
    };
    let before = [vec!["pair0a".to_owned(), "pair0b".to_owned()], vec!["secret".to_owned()]];
    assert_eq!(
        error_of(
            &mut low,
            "rename table rename_priv_atk.pair0a to rename_priv_atk.pair0a_tmp, \
             rename_priv_vic.secret to rename_priv_atk.secret_stolen",
        ),
        denied("ALTER", "rename_low", "secret")
    );
    assert_eq!(tables(), before);
    assert_eq!(
        error_of(
            &mut low,
            "rename table rename_priv_atk.pair0a to rename_priv_atk.pair0a_tmp, \
             rename_priv_atk.pair0b to rename_priv_vic.pair0b_tmp",
        ),
        denied("CREATE", "rename_low", "pair0b_tmp")
    );
    assert_eq!(tables(), before);
    low.run(
        "rename table rename_priv_atk.pair0a to rename_priv_atk.pair0a_tmp, \
         rename_priv_atk.pair0b to rename_priv_atk.pair0b_tmp",
    )
    .unwrap();
    assert_eq!(tables(), [vec!["pair0a_tmp".to_owned(), "pair0b_tmp".to_owned()], vec!["secret".to_owned()]]);
}

/// Go `checkRenameTableGrammar` (883ce9ac4c) checks the names of every pair.
#[test]
fn rename_tables_checks_every_pair_name() {
    let (_registry, mut root) = setup();
    root.run("create table test.a (id int)").unwrap();
    root.run("create table test.b (id int)").unwrap();
    assert_eq!(
        error_of(&mut root, "rename table test.a to test.c, test.b to test.`d `"),
        (1103, "Incorrect table name 'd '".to_owned())
    );
}

/// Go `TestInsertValuesSubqueryChecksSelectPrivilege` (16d765369e).
#[test]
fn insert_values_subquery_checks_select_privilege() {
    let (registry, mut root) = setup();
    for sql in [
        "create database insert_subq_secret",
        "create table insert_subq_secret.victim (id int primary key, secret varchar(32))",
        "insert into insert_subq_secret.victim values (1, 'topsecret')",
        "create database insert_subq_atk",
        "create table insert_subq_atk.exfil (id int, v varchar(64))",
        "create user insert_subq_low",
        "grant select, insert, update, delete on insert_subq_atk.* to insert_subq_low",
    ] {
        root.run(sql).unwrap();
    }
    let mut low = session_as(&registry, root.shared_catalog(), "insert_subq_low", "%");
    let secret = "(select secret from insert_subq_secret.victim where id = 1)";
    for sql in [
        format!("insert into insert_subq_atk.exfil values (1, {secret})"),
        format!("insert into insert_subq_atk.exfil set id = 1, v = {secret}"),
        format!("replace into insert_subq_atk.exfil values (1, concat({secret}, ''))"),
        format!("insert into insert_subq_atk.exfil values (1, 'a') on duplicate key update v = {secret}"),
        "insert into insert_subq_atk.exfil select id, secret from insert_subq_secret.victim".to_owned(),
    ] {
        assert_eq!(error_of(&mut low, &sql), denied("SELECT", "insert_subq_low", "victim"), "{sql}");
    }
    root.run("grant select on insert_subq_secret.* to insert_subq_low").unwrap();
    low.run(&format!("insert into insert_subq_atk.exfil values (2, {secret})")).unwrap();
    assert_eq!(row_text(root.run("select v from insert_subq_atk.exfil where id = 2")), [["topsecret"]]);
}

/// Go `fetchShowIndex` and `fetchShowCreateDatabase` refuse an account
/// without a privilege on the table or a view of the schema. A schema that
/// does not exist is refused the same way, so its absence is not told.
#[test]
fn show_index_and_show_create_database_need_a_privilege() {
    let (registry, mut root) = setup();
    for sql in [
        "create database hidden_db",
        "create table hidden_db.t (a int primary key, secret_name int, key idx_secret (secret_name))",
        "create user show_low",
    ] {
        root.run(sql).unwrap();
    }
    let mut low = session_as(&registry, root.shared_catalog(), "show_low", "%");
    for sql in ["show index from hidden_db.t", "show keys from t from hidden_db"] {
        assert_eq!(error_of(&mut low, sql), denied("SELECT", "show_low", "t"), "{sql}");
    }
    for database in ["hidden_db", "no_such_db"] {
        assert_eq!(
            error_of(&mut low, &format!("show create database {database}")),
            (1044, format!("Access denied for user 'show_low'@'%' to database '{database}'"))
        );
    }
    root.run("grant insert on hidden_db.t to show_low").unwrap();
    assert_eq!(row_text(low.run("show index from hidden_db.t")).len(), 2);
    assert_eq!(row_text(low.run("show create database hidden_db")).len(), 1);
}

/// Go `alterUserHasPrivilegedOptions`, whose cases are
/// `TestAlterUserHasPrivilegedOptions`'s: a statement that sets anything
/// besides the caller's own password needs CREATE USER, resource limits and
/// the resource group included.
#[test]
fn alter_own_user_with_privileged_options_needs_create_user() {
    let (registry, mut root) = setup();
    root.run("create user u").unwrap();
    root.run("create resource group rg1 ru_per_sec = 100").unwrap();
    let mut own = session_as(&registry, root.shared_catalog(), "u", "%");
    for option in [
        "require ssl",
        "require none",
        "with max_user_connections 10",
        "password expire",
        "account lock",
        "failed_login_attempts 3",
        "password history 5",
        "comment 'c'",
        "attribute '{\"k\": \"v\"}'",
        "resource group rg1",
    ] {
        let sql = format!("alter user u identified by 'x' {option}");
        assert_eq!(
            error_of(&mut own, &sql),
            (1227, "Access denied; you need (at least one of) the CREATE USER privilege(s) for this operation".to_owned()),
            "{sql}"
        );
    }
    own.run("alter user u identified by 'x'").unwrap();
}

/// The warnings that folding a constant raises belong to the statement that
/// folds it. A statement that only plans a body -- PREPARE, CREATE VIEW, the
/// typing of a view's columns -- reports none of them (captured on Go), and
/// none may reach another session: they quote the constant.
#[test]
fn planning_warnings_stay_out_of_other_sessions() {
    let (registry, mut root) = setup();
    for sql in [
        "create table test.leak_t (s varchar(20))",
        "insert into test.leak_t values ('1')",
        "create view test.leak_v as select date('SECRET') y from test.leak_t",
        "create user leak_other",
        "grant select on test.leak_t to leak_other",
    ] {
        root.run(sql).unwrap();
    }
    let mut other = session_as(&registry, root.shared_catalog(), "leak_other", "%");
    for sql in [
        "select column_type from information_schema.columns where table_schema = 'test' and table_name = 'leak_v'",
        "show columns from test.leak_v",
        "describe test.leak_v",
        "prepare leak_p from 'select date(''SECRET''), s from test.leak_t'",
        "prepare leak_p from 'select date(''SECRET''), nosuch from test.leak_t'",
        "create view test.leak_v as select date('SECRET') y from test.leak_t",
        "create or replace view test.leak_v as select date('SECRET') y from test.leak_t",
        "create view test.leak_v2 as select date('SECRET'), nosuch from test.leak_t",
    ] {
        let _ = root.run(sql);
        let own = crate::tests_support::warnings_of(&root);
        assert!(!own.iter().any(|(_, message)| message.contains("SECRET")), "{sql}: {own:?}");
        assert_eq!(row_text(other.run("select s from test.leak_t")), [["1"]]);
        assert_eq!(crate::tests_support::warnings_of(&other), [], "after {sql}");
    }
    // The statement that evaluates the constant reports its own.
    root.run("select date('SECRET') from test.leak_t").unwrap();
    assert_eq!(
        crate::tests_support::warnings_of(&root),
        [(1292, "Incorrect datetime value: 'SECRET'".to_owned())]
    );
}

/// Go `buildSelect` asks a locking read's privilege on every table its FROM
/// names, a view included.
#[test]
fn select_for_update_through_a_view_needs_a_lock_privilege() {
    let (registry, mut root) = setup();
    for sql in [
        "create database lock_secret",
        "create table lock_secret.t (a int primary key, b int)",
        "insert into lock_secret.t values (1, 1)",
        "create database lock_mine",
        "create view lock_mine.vd as select * from lock_secret.t",
        "create user lock_low",
        "grant select on lock_mine.* to lock_low",
    ] {
        root.run(sql).unwrap();
    }
    let mut low = session_as(&registry, root.shared_catalog(), "lock_low", "%");
    low.run("select * from lock_mine.vd where a = 1").unwrap();
    for sql in [
        "select * from lock_mine.vd where a = 1 for update",
        "select * from lock_mine.vd for update of vd",
        "select * from lock_mine.vd v for update of v",
        "select * from (select 1) x, lock_mine.vd for update",
    ] {
        assert_eq!(error_of(&mut low, sql), denied("SELECT with locking clause", "lock_low", "vd"), "{sql}");
    }
    // A right on the table below the view does not stand in for it.
    root.run("grant update on lock_secret.* to lock_low").unwrap();
    assert_eq!(
        error_of(&mut low, "select * from lock_mine.vd for update"),
        denied("SELECT with locking clause", "lock_low", "vd")
    );
    root.run("grant update on lock_mine.* to lock_low").unwrap();
    low.run("select * from lock_mine.vd where a = 1 for update").unwrap();
}

/// Go `RecommendIndexExec` plans the workload and runs its own SQL as the
/// session's user: the advisor answers nothing that user may not read, and
/// writes nothing they may not write.
#[test]
fn recommend_index_checks_the_user_s_privileges() {
    let (registry, mut root) = setup();
    for sql in [
        "create database ria_secret",
        "create table ria_secret.big (a int, b int)",
        "create database ria_mine",
        "create table ria_mine.t (a int, b int)",
        "create user ria_v1",
        "grant select, insert on ria_mine.* to ria_v1",
        "create user ria_v2",
        "grant select on ria_mine.* to ria_v2",
        "grant select on mysql.tidb_kernel_options to ria_v2",
    ] {
        root.run(sql).unwrap();
    }
    let run = |table: &str| format!("recommend index run for 'select a from {table} where b=1'");
    let mut v1 = session_as(&registry, root.shared_catalog(), "ria_v1", "%");
    let options = "execute SELECT name, value FROM mysql.tidb_kernel_options WHERE module = 'index_advisor' AND name in \
        ('max_num_index','max_index_columns','max_num_query','timeout') failed: \
        [planner:1142]SELECT command denied to user 'ria_v1'@'%' for table 'tidb_kernel_options'";
    for sql in [run("ria_mine.t"), run("ria_secret.big"), run("ria_secret.nosuch"), "recommend index show option".to_owned()] {
        assert_eq!(error_of(&mut v1, &sql), (1105, options.to_owned()), "{sql}");
    }
    let mut v2 = session_as(&registry, root.shared_catalog(), "ria_v2", "%");
    for low in [&mut v1, &mut v2] {
        let (code, message) = error_of(low, "recommend index set max_num_index=7");
        assert_eq!(code, 1105);
        assert!(message.contains("[planner:1142]INSERT command denied to user"), "{message}");
    }
    assert_eq!(row_text(root.run("select count(*) from mysql.tidb_kernel_options")), [["0"]]);
    assert_eq!(row_text(v2.run(&run("ria_mine.t"))).len(), 1);
    assert_eq!(error_of(&mut v2, &run("ria_secret.big")), denied("SELECT", "ria_v2", "big"));
    assert_eq!(row_text(root.run("select count(*) from mysql.index_advisor_results")), [["0"]]);
    root.run("recommend index set max_num_index=7").unwrap();
}

/// Go `TestAnalyzeTable`'s DROP STATS half (`privileges_test.go`): each
/// table asks for INSERT and SELECT, as ANALYZE does.
#[test]
fn drop_stats_checks_every_table() {
    let (registry, mut root) = setup();
    for sql in [
        "create database atest",
        "create table atest.t1 (a int)",
        "create user anobody",
        "grant select on atest.* to anobody",
    ] {
        root.run(sql).unwrap();
    }
    let mut user = session_as(&registry, root.shared_catalog(), "anobody", "%");
    assert_eq!(error_of(&mut user, "drop stats atest.t1"), denied("INSERT", "anobody", "t1"));
    root.run("grant insert on atest.* to anobody").unwrap();
    let mut user = session_as(&registry, root.shared_catalog(), "anobody", "%");
    assert_eq!(error_of(&mut user, "drop stats atest.t1, mysql.user"), denied("INSERT", "anobody", "user"));
}
