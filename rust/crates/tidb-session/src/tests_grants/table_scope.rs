//! Go's `visitInfo` on ordinary reads and writes: `SELECT`, `INSERT`,
//! `REPLACE`, `INSERT ... ON DUPLICATE KEY UPDATE`, `UPDATE`, `DELETE`, and
//! the table DDL kinds.
//!
//! Go collects one entry per table while planning
//! (`logical_plan_builder.go`'s `buildDataSource` around line 4972,
//! `planbuilder.go`'s `buildInsert` around line 4176,
//! `buildNewAssignments` around line 6490, `buildDelete` around line 6640)
//! and checks them in `optimizer.go`'s `CheckPrivilege`. Every test here
//! pins both the denial and its POSITIVE control -- the same statement run
//! once the grant exists.

use crate::tests_support::*;
use crate::*;

/// One table `t` in schema `test`, an unprivileged `bob`, and an
/// unrestricted bootstrap session to grant through.
///
/// `bob` gets exactly one grant before he connects: `CREATE TEMPORARY
/// TABLES ON test.*`. That is not scaffolding, it is what Go requires --
/// `USE test` is `ErrDBaccessDenied` (1044) for an account with no evidence
/// at all on the schema, so an account that cannot see `test` could never
/// reach the 1142 denials these tests are about. The privilege is chosen
/// because it is the one privilege that makes a schema visible
/// (`DBIsVisible` accepts ANY nonzero `mysql.db` row) while being demanded by
/// no statement here AND being the single bit `SHOW TABLES` masks OUT, so it
/// leaks no table name either. All three facts measured against Go:
/// with only this grant, `USE test` succeeds, `SELECT * FROM t` is still
/// `1142 SELECT command denied`, and `SHOW TABLES` is empty.
fn scoped() -> (tidb_privilege::PrivilegeRegistry, Session, Session) {
    let privs = tidb_privilege::PrivilegeRegistry::default();
    let mut boot = bootstrap_session(&privs);
    boot.run("CREATE USER 'bob'@'%'").unwrap();
    boot.run("GRANT CREATE TEMPORARY TABLES ON test.* TO 'bob'@'%'")
        .unwrap();
    boot.run("CREATE TABLE t (a INT PRIMARY KEY, b INT)")
        .unwrap();
    boot.run("CREATE TABLE u (a INT PRIMARY KEY, b INT)")
        .unwrap();
    boot.run("INSERT INTO t VALUES (1, 10)").unwrap();
    let mut bob = session_as(&privs, boot.shared_catalog(), "bob", "%");
    bob.run("USE test").unwrap();
    (privs, boot, bob)
}

fn denied(session: &mut Session, sql: &str) -> (u16, String) {
    match session.run(sql) {
        Err(error) => {
            let rendered = error.to_mysql_error();
            (rendered.code, rendered.message)
        }
        Ok(output) => panic!("{sql} must be denied, got {output:?}"),
    }
}

/// Go `ErrTableaccessDenied` (1142): `"%s command denied to user
/// '%s'@'%s' for table '%s'"`, with the table name lowercased
/// (`tableInfo.Name.L`).
fn table_denied(command: &str, table: &str) -> (u16, String) {
    (
        1142,
        format!("{command} command denied to user 'bob'@'%' for table '{table}'"),
    )
}

#[test]
fn joined_update_privileges_follow_resolved_assignment_targets() {
    let (_, mut boot, mut bob) = scoped();
    boot.run("CREATE TABLE v (id INT PRIMARY KEY, x INT)")
        .unwrap();
    boot.run("INSERT INTO v VALUES (1, 20)").unwrap();
    boot.run("GRANT SELECT ON test.* TO 'bob'@'%'").unwrap();
    for sql in [
        "UPDATE t JOIN v ON t.a=v.id SET x=21",
        "UPDATE t AS l JOIN v AS r ON l.a=r.id SET x=21",
        "UPDATE t JOIN v ON t.a=v.id SET x=21 WHERE 0",
        "EXPLAIN UPDATE t JOIN v ON t.a=v.id SET x=21",
        "EXPLAIN ANALYZE UPDATE t JOIN v ON t.a=v.id SET x=21",
    ] {
        assert_eq!(denied(&mut bob, sql).0, 8121, "{sql}");
    }
    assert_eq!(row_text(boot.run("SELECT x FROM v")), vec![vec!["20"]]);
    boot.run("GRANT UPDATE ON test.t TO 'bob'@'%'").unwrap();
    assert_eq!(
        denied(&mut bob, "UPDATE t JOIN v ON t.a=v.id SET b=11,x=21").0,
        8121
    );
    assert_eq!(row_text(boot.run("SELECT b FROM t")), vec![vec!["10"]]);
    // A read-only join participant needs SELECT, but never UPDATE.
    boot.run("GRANT UPDATE ON test.v TO 'bob'@'%'").unwrap();
    boot.run("REVOKE UPDATE ON test.t FROM 'bob'@'%'").unwrap();
    bob.run("UPDATE t AS l JOIN v AS r ON l.a=r.id SET x=22")
        .unwrap();
    assert_eq!(row_text(boot.run("SELECT x FROM v")), vec![vec!["22"]]);
}

#[test]
fn prepared_joined_update_rechecks_resolved_target_privileges() {
    let (_, mut boot, mut bob) = scoped();
    boot.run("CREATE TABLE v (id INT PRIMARY KEY, x INT)")
        .unwrap();
    boot.run("INSERT INTO v VALUES (1, 20)").unwrap();
    boot.run("GRANT SELECT, UPDATE ON test.* TO 'bob'@'%'")
        .unwrap();
    bob.run("PREPARE s FROM 'UPDATE t JOIN v ON t.a=v.id SET x=?'")
        .unwrap();
    bob.run("SET @x=21").unwrap();
    bob.run("EXECUTE s USING @x").unwrap();
    boot.run("REVOKE UPDATE ON test.* FROM 'bob'@'%'").unwrap();
    bob.run("SET @x=22").unwrap();
    assert_eq!(denied(&mut bob, "EXECUTE s USING @x").0, 8121);
    assert_eq!(row_text(boot.run("SELECT x FROM v")), vec![vec!["21"]]);
}

#[test]
fn prepared_joined_update_resolves_targets_again_after_ddl() {
    let (_, mut boot, mut bob) = scoped();
    boot.run("CREATE TABLE v (id INT PRIMARY KEY, x INT)")
        .unwrap();
    boot.run("INSERT INTO v VALUES (1, 20)").unwrap();
    boot.run("GRANT SELECT ON test.* TO 'bob'@'%'").unwrap();
    boot.run("GRANT UPDATE ON test.t TO 'bob'@'%'").unwrap();
    let sql = "UPDATE t JOIN v ON t.a=v.id SET b=?";
    let binary = crate::tests_support::prepare_binary(&mut bob, sql);
    bob.run("PREPARE s FROM 'UPDATE t JOIN v ON t.a=v.id SET b=?'")
        .unwrap();
    bob.run("SET @b=30").unwrap();
    boot.run("ALTER TABLE t RENAME COLUMN b TO old_b").unwrap();
    boot.run("ALTER TABLE v RENAME COLUMN x TO b").unwrap();
    assert_eq!(denied(&mut bob, "EXECUTE s USING @b").0, 8121);
    match bob
        .node_conn()
        .execute_general(&binary, &[tidb_param::PreparedValue::SignedLongLong(30)])
    {
        Err(error) => assert_eq!(error.code, 8121),
        Ok(_) => panic!("binary EXECUTE must check the newly resolved write table"),
    }
    assert_eq!(row_text(boot.run("SELECT b FROM v")), vec![vec!["20"]]);
    boot.run("GRANT UPDATE ON test.v TO 'bob'@'%'").unwrap();
    bob.run("EXECUTE s USING @b").unwrap();
    assert_eq!(row_text(boot.run("SELECT b FROM v")), vec![vec!["30"]]);
}

#[test]
fn joined_update_privileges_preserve_planner_name_errors() {
    let (_, mut boot, mut bob) = scoped();
    boot.run("GRANT SELECT ON test.* TO 'bob'@'%'").unwrap();
    assert_eq!(
        denied(&mut bob, "UPDATE t JOIN u ON t.a=u.a SET b=1").0,
        1052
    );
    assert_eq!(
        denied(&mut bob, "UPDATE t JOIN u ON t.a=u.a SET missing=1").0,
        1054
    );
    assert_eq!(
        denied(
            &mut bob,
            "UPDATE t JOIN (SELECT a AS id,b AS x FROM u) d ON t.a=d.id SET x=1"
        )
        .0,
        1288
    );
    assert_eq!(
        denied(
            &mut bob,
            "UPDATE t JOIN (SELECT a AS id,b AS x FROM u) d ON t.a=d.id SET b=1"
        )
        .0,
        8121
    );
}

#[test]
fn prepared_joined_update_privileges_allow_parameterized_derived_sources() {
    let (_, mut boot, mut bob) = scoped();
    boot.run("GRANT SELECT, UPDATE ON test.t TO 'bob'@'%'")
        .unwrap();
    let prepared = crate::tests_support::prepare_binary(
        &mut bob,
        "UPDATE t JOIN (SELECT ? AS id) d ON t.a=d.id SET b=?",
    );
    crate::tests_support::execute_binary(&mut bob, &prepared, &[1, 30]);
    assert_eq!(row_text(boot.run("SELECT b FROM t")), vec![vec!["30"]]);
}

#[test]
fn explain_uses_the_same_privileges_as_its_target() {
    let (_, mut boot, mut bob) = scoped();
    assert_eq!(
        denied(&mut bob, "EXPLAIN SELECT * FROM t"),
        table_denied("SELECT", "t")
    );
    boot.run("GRANT SELECT ON test.t TO 'bob'@'%'").unwrap();
    assert_eq!(
        denied(&mut bob, "EXPLAIN ANALYZE UPDATE t SET b=20").0,
        8121
    );
    assert_eq!(row_text(boot.run("SELECT b FROM t")), vec![vec!["10"]]);
}

#[test]
fn joined_update_privileges_resolve_the_session_temporary_overlay() {
    let (_, mut boot, mut bob) = scoped();
    boot.run("GRANT ALL ON test.* TO 'bob'@'%'").unwrap();
    bob.run("CREATE TEMPORARY TABLE v (id INT PRIMARY KEY, x INT)")
        .unwrap();
    bob.run("INSERT INTO v VALUES (1, 20)").unwrap();
    bob.run("UPDATE t JOIN v ON t.a=v.id SET x=30").unwrap();
    assert_eq!(row_text(bob.run("SELECT x FROM v")), vec![vec!["30"]]);
}

/// A `SELECT` demands `SELECT` on every table it reads, and the grant that
/// opens it may sit at any scope.
#[test]
fn select_demands_select_on_every_table_it_reads() {
    let (_, mut boot, mut bob) = scoped();

    assert_eq!(
        denied(&mut bob, "SELECT * FROM t"),
        table_denied("SELECT", "t")
    );
    // A join names both tables, and the FIRST missing one is reported.
    assert_eq!(
        denied(&mut bob, "SELECT * FROM t JOIN u ON t.a = u.a"),
        table_denied("SELECT", "t")
    );
    // A subquery is a data source like any other.
    assert_eq!(
        denied(&mut bob, "SELECT (SELECT COUNT(*) FROM t)"),
        table_denied("SELECT", "t")
    );

    // A statement that reads NO table needs nothing, which is why
    // `SELECT 1` works on a fresh connection.
    assert!(bob.run("SELECT 1").is_ok());

    // POSITIVE CONTROL, one scope at a time: a table-scope grant opens
    // exactly its own table.
    boot.run("GRANT SELECT ON test.t TO 'bob'@'%'").unwrap();
    assert!(bob.run("SELECT * FROM t").is_ok());
    assert_eq!(
        denied(&mut bob, "SELECT * FROM t JOIN u ON t.a = u.a"),
        table_denied("SELECT", "u")
    );
    boot.run("GRANT SELECT ON test.* TO 'bob'@'%'").unwrap();
    assert!(bob.run("SELECT * FROM t JOIN u ON t.a = u.a").is_ok());
}

/// Go `pkg/ddl/sequence_test.go:77-93`: CREATE SEQUENCE appends a
/// table-scoped `CreatePriv` visit-info entry for the sequence name. A caller
/// with only an unrelated schema-visible grant is denied with 1142, while the
/// same statement succeeds once `CREATE` is granted on the schema.
#[test]
fn create_sequence_requires_create_privilege() {
    let (_, mut boot, mut bob) = scoped();

    assert_eq!(
        denied(&mut bob, "CREATE SEQUENCE my_seq"),
        table_denied("CREATE", "my_seq")
    );
    boot.run("GRANT CREATE ON test.* TO 'bob'@'%'").unwrap();
    assert!(bob.run("CREATE SEQUENCE my_seq").is_ok());
}

/// A CTE is referenced through the table grammar but is not a table, so it
/// demands nothing -- the one shape a naive `TableRef` sweep would refuse
/// that Go allows.
#[test]
fn a_cte_reference_is_not_a_table() {
    let (_, mut boot, mut bob) = scoped();
    boot.run("GRANT SELECT ON test.t TO 'bob'@'%'").unwrap();
    assert!(bob
        .run("WITH c AS (SELECT a FROM t) SELECT * FROM c")
        .is_ok());
}

/// `information_schema` is answered by Go's fixed rules before any grant is
/// read (`privileges.go` around line 201), so every session may read it.
#[test]
fn information_schema_needs_no_grant() {
    let (_, _boot, mut bob) = scoped();
    assert!(bob
        .run("SELECT TABLE_NAME FROM information_schema.TABLES")
        .is_ok());
}

/// `buildInsert` (`planbuilder.go` around line 4176): `INSERT` on the
/// target, and additionally `DELETE` for `REPLACE` or `UPDATE` for
/// `ON DUPLICATE KEY UPDATE`.
#[test]
fn insert_replace_and_on_duplicate_demand_their_own_privileges() {
    let (_, mut boot, mut bob) = scoped();

    assert_eq!(
        denied(&mut bob, "INSERT INTO t VALUES (2, 20)"),
        table_denied("INSERT", "t")
    );
    boot.run("GRANT INSERT ON test.t TO 'bob'@'%'").unwrap();
    assert!(bob.run("INSERT INTO t VALUES (2, 20)").is_ok());

    // REPLACE can remove a row, so it needs DELETE too.
    assert_eq!(
        denied(&mut bob, "REPLACE INTO t VALUES (2, 21)"),
        table_denied("DELETE", "t")
    );
    // ON DUPLICATE KEY UPDATE can rewrite one, so it needs UPDATE.
    assert_eq!(
        denied(
            &mut bob,
            "INSERT INTO t VALUES (2, 22) ON DUPLICATE KEY UPDATE b = 22"
        ),
        table_denied("UPDATE", "t")
    );

    // POSITIVE CONTROL for both.
    boot.run("GRANT DELETE, UPDATE ON test.t TO 'bob'@'%'")
        .unwrap();
    assert!(bob.run("REPLACE INTO t VALUES (2, 21)").is_ok());
    assert!(bob
        .run("INSERT INTO t VALUES (2, 22) ON DUPLICATE KEY UPDATE b = 22")
        .is_ok());
}

/// `INSERT ... SELECT` reads its source, so the source needs `SELECT` even
/// when the target's `INSERT` is already held.
#[test]
fn insert_select_demands_select_on_the_source() {
    let (_, mut boot, mut bob) = scoped();
    boot.run("GRANT INSERT ON test.u TO 'bob'@'%'").unwrap();
    assert_eq!(
        denied(&mut bob, "INSERT INTO u SELECT * FROM t"),
        table_denied("SELECT", "t")
    );
    boot.run("GRANT SELECT ON test.t TO 'bob'@'%'").unwrap();
    assert!(bob.run("INSERT INTO u SELECT * FROM t").is_ok());
}

/// An `UPDATE` reads before it writes, so Go demands `SELECT` first (1142)
/// and then `UPDATE` on the assignment's table -- the latter with no
/// statement-specific error, which is why it reports 8121.
#[test]
fn update_demands_select_then_update() {
    let (_, mut boot, mut bob) = scoped();

    assert_eq!(
        denied(&mut bob, "UPDATE t SET b = 11 WHERE a = 1"),
        table_denied("SELECT", "t")
    );
    boot.run("GRANT SELECT ON test.t TO 'bob'@'%'").unwrap();
    assert_eq!(
        denied(&mut bob, "UPDATE t SET b = 11 WHERE a = 1"),
        (8121, "privilege check for 'Update' fail".to_owned())
    );
    boot.run("GRANT UPDATE ON test.t TO 'bob'@'%'").unwrap();
    assert!(bob.run("UPDATE t SET b = 11 WHERE a = 1").is_ok());
}

/// `buildDelete` (`logical_plan_builder.go` around line 6640): `SELECT` on
/// every source, then `DELETE` on the target, this one WITH the 1142.
#[test]
fn delete_demands_select_then_delete() {
    let (_, mut boot, mut bob) = scoped();

    assert_eq!(
        denied(&mut bob, "DELETE FROM t WHERE a = 1"),
        table_denied("SELECT", "t")
    );
    boot.run("GRANT SELECT ON test.t TO 'bob'@'%'").unwrap();
    assert_eq!(
        denied(&mut bob, "DELETE FROM t WHERE a = 1"),
        table_denied("DELETE", "t")
    );
    boot.run("GRANT DELETE ON test.t TO 'bob'@'%'").unwrap();
    assert!(bob.run("DELETE FROM t WHERE a = 1").is_ok());
}

/// `planbuilder.go`'s DDL arm: `CREATE`/`DROP`/`ALTER` on the table, and
/// `INDEX` for either index statement.
#[test]
fn table_ddl_demands_its_own_privilege() {
    let (_, mut boot, mut bob) = scoped();

    assert_eq!(
        denied(&mut bob, "CREATE TABLE made (a INT)"),
        table_denied("CREATE", "made")
    );
    assert_eq!(denied(&mut bob, "DROP TABLE t"), table_denied("DROP", "t"));
    assert_eq!(
        denied(&mut bob, "ALTER TABLE t ADD COLUMN c INT"),
        table_denied("ALTER", "t")
    );
    assert_eq!(
        denied(&mut bob, "CREATE INDEX idx ON t (b)"),
        table_denied("INDEX", "t")
    );

    // POSITIVE CONTROL: each grant opens exactly its own statement.
    boot.run("GRANT CREATE, ALTER, INDEX, DROP ON test.* TO 'bob'@'%'")
        .unwrap();
    assert!(bob.run("CREATE TABLE made (a INT)").is_ok());
    assert!(bob.run("ALTER TABLE t ADD COLUMN c INT").is_ok());
    assert!(bob.run("CREATE INDEX idx ON t (b)").is_ok());
    assert!(bob.run("DROP TABLE made").is_ok());
}

/// `CREATE/DROP DATABASE` carry database-scoped visitInfo and therefore use
/// Go's 1044 denial, before the early schema arm can mutate the catalog.
#[test]
fn database_ddl_demands_create_and_drop_before_catalog_mutation() {
    let (_, mut boot, mut bob) = scoped();

    assert_eq!(
        denied(&mut bob, "CREATE DATABASE blocked"),
        (
            1044,
            "Access denied for user 'bob'@'%' to database 'blocked'".to_owned(),
        )
    );
    assert_eq!(
        denied(&mut bob, "DROP DATABASE test"),
        (
            1044,
            "Access denied for user 'bob'@'%' to database 'test'".to_owned(),
        )
    );

    boot.run("GRANT CREATE, DROP ON *.* TO 'bob'@'%'").unwrap();
    assert!(bob.run("CREATE DATABASE allowed").is_ok());
    assert!(bob.run("DROP DATABASE allowed").is_ok());
}

/// A session with no authenticated identity -- the in-process driver, and
/// the server's own bootstrap -- stays unrestricted, which is the rule
/// every other check here follows and what keeps the embedded driver
/// working.
#[test]
fn a_session_with_no_identity_is_unrestricted() {
    let privs = tidb_privilege::PrivilegeRegistry::default();
    let mut boot = bootstrap_session(&privs);
    boot.run("CREATE TABLE t (a INT)").unwrap();
    boot.run("INSERT INTO t VALUES (1)").unwrap();
    assert!(boot.run("SELECT * FROM t").is_ok());
    assert!(boot.run("UPDATE t SET a = 2").is_ok());
    assert!(boot.run("DELETE FROM t").is_ok());
    assert!(boot.run("DROP TABLE t").is_ok());
}

/// A prepared statement's requests are derived once at PREPARE and kept on
/// the statement (Go's `PlanCacheStmt.VisitInfos`, which `checkPreparedPriv`
/// consults on every EXECUTE); the GRANTS are still read live, so a REVOKE
/// between two executes is enforced.
#[test]
fn a_prepared_execute_keeps_its_requests_and_checks_live_grants() {
    let (_, mut boot, mut bob) = scoped();
    boot.run("GRANT SELECT ON test.t TO 'bob'@'%'").unwrap();
    bob.run("PREPARE s FROM 'SELECT b FROM t WHERE a = ?'")
        .unwrap();
    bob.run("SET @a = 1").unwrap();

    bob.run("EXECUTE s USING @a").unwrap();
    bob.run("EXECUTE s USING @a").unwrap();

    boot.run("REVOKE SELECT ON test.t FROM 'bob'@'%'").unwrap();
    assert_eq!(
        denied(&mut bob, "EXECUTE s USING @a"),
        table_denied("SELECT", "t"),
        "the kept requests are checked against the grants as they stand now"
    );
}

/// Go pins the database current at PREPARE into the retained statement
/// (`Preprocess` -> `handleTableName`, kept as `PlanCacheStmt.StmtDB`), so a
/// `USE` between PREPARE and EXECUTE changes neither the table the statement
/// reads nor the one its privilege check names: both are `test.t`, the
/// granted one, and never `other.t`.
#[test]
fn a_prepared_statement_keeps_the_database_current_at_prepare() {
    let (_, mut boot, mut bob) = scoped();
    boot.run("CREATE DATABASE other").unwrap();
    boot.run("CREATE TABLE other.t (a INT PRIMARY KEY, b INT)")
        .unwrap();
    boot.run("GRANT SELECT ON test.t TO 'bob'@'%'").unwrap();
    boot.run("GRANT CREATE TEMPORARY TABLES ON other.* TO 'bob'@'%'")
        .unwrap();
    bob.run("PREPARE s FROM 'SELECT b FROM t WHERE a = ?'")
        .unwrap();
    bob.run("SET @a = 1").unwrap();
    bob.run("USE other").unwrap();

    assert_eq!(
        row_text(bob.run("EXECUTE s USING @a")),
        vec![vec!["10".to_owned()]],
        "EXECUTE reads test.t, the table current at PREPARE"
    );

    // Go `checkPreparedPriv`: PREPARE itself is refused.
    assert_eq!(
        denied(&mut bob, "PREPARE u FROM 'SELECT b FROM t WHERE a = ?'"),
        table_denied("SELECT", "t"),
        "a statement prepared under `other` names other.t, which bob may not read"
    );
}

#[test]
fn dml_owner_delete_resolution_excludes_nested_query_aliases() {
    let (_, mut boot, mut bob) = scoped();
    boot.run("GRANT SELECT ON test.* TO 'bob'@'%'").unwrap();
    let sql = "DELETE shadow FROM (SELECT * FROM t AS shadow) d JOIN u ON d.a=u.a WHERE d.a=1";
    assert_eq!(denied(&mut bob, sql).0, 1109);
    assert_eq!(denied(&mut bob, &format!("EXPLAIN {sql}")).0, 1109);
    assert_eq!(
        denied(&mut bob, &format!("PREPARE bad_owner FROM '{sql}'")).0,
        1109
    );
}

#[test]
fn dml_owner_unqualified_delete_needs_only_delete_privilege() {
    let (_, mut boot, mut bob) = scoped();
    boot.run("GRANT DELETE ON test.t TO 'bob'@'%'").unwrap();
    bob.run("DELETE FROM t").unwrap();
    boot.run("INSERT INTO t VALUES (2,20)").unwrap();
    bob.run("PREPARE owner_delete FROM 'DELETE FROM t'")
        .unwrap();
    bob.run("EXECUTE owner_delete").unwrap();
    boot.run("INSERT INTO t VALUES (3,30)").unwrap();
    assert_eq!(
        denied(&mut bob, "DELETE FROM t WHERE a=3"),
        table_denied("SELECT", "t")
    );
    boot.run("REVOKE DELETE ON test.t FROM 'bob'@'%'").unwrap();
    assert_eq!(
        denied(&mut bob, "EXECUTE owner_delete"),
        table_denied("DELETE", "t")
    );
}

// Go preprocessWith exposes only preceding CTEs (and a recursive self),
// restoring visibility when a nested query exits.
#[test]
fn cte_scope_batch_nested_name_cannot_hide_outer_privilege() {
    let (_, _boot, mut bob) = scoped();
    assert_eq!(
        denied(
            &mut bob,
            "SELECT t.a FROM t JOIN (WITH t AS (SELECT 1 AS a) SELECT a FROM t) d ON t.a=d.a"
        ),
        table_denied("SELECT", "t")
    );
}

#[test]
fn cte_scope_batch_nonrecursive_self_reads_base_table() {
    let (_, mut boot, mut bob) = scoped();
    let sql = "WITH t AS (SELECT a FROM t) SELECT a FROM t";
    assert_eq!(denied(&mut bob, sql), table_denied("SELECT", "t"));
    boot.run("GRANT SELECT ON test.t TO 'bob'@'%'").unwrap();
    assert_eq!(row_text(bob.run(sql)), [["1"]]);
}

#[test]
fn cte_scope_batch_later_name_cannot_hide_earlier_source() {
    let (_, _boot, mut bob) = scoped();
    assert_eq!(
        denied(
            &mut bob,
            "WITH c AS (SELECT a FROM t), t AS (SELECT 2 AS a) SELECT a FROM c"
        ),
        table_denied("SELECT", "t")
    );
}

#[test]
fn ddl_visit_batch_destructive_and_sequence_privileges() {
    let (_, mut boot, mut bob) = scoped();
    boot.run("CREATE SEQUENCE seq_visit").unwrap();
    for (sql, verb, table) in [
        ("TRUNCATE TABLE t", "DROP", "t"),
        ("RENAME TABLE t TO renamed_visit", "ALTER", "t"),
        (
            "ALTER SEQUENCE seq_visit INCREMENT BY 2",
            "ALTER",
            "seq_visit",
        ),
        ("DROP SEQUENCE seq_visit", "DROP", "seq_visit"),
    ] {
        assert_eq!(denied(&mut bob, sql), table_denied(verb, table), "{sql}");
    }
    assert_eq!(row_text(boot.run("SELECT b FROM t")), vec![vec!["10"]]);
    boot.run("GRANT ALTER, DROP, CREATE, INSERT ON test.* TO 'bob'@'%'")
        .unwrap();
    bob.run("ALTER SEQUENCE seq_visit INCREMENT BY 2").unwrap();
    bob.run("DROP SEQUENCE seq_visit").unwrap();
    bob.run("TRUNCATE TABLE t").unwrap();
    bob.run("RENAME TABLE t TO renamed_visit").unwrap();
    assert!(row_text(boot.run("SELECT * FROM renamed_visit")).is_empty());
}

#[test]
fn ddl_visit_batch_rename_checks_each_grant_before_mutation() {
    for sql in [
        "RENAME TABLE t TO renamed_visit",
        "ALTER TABLE t RENAME TO renamed_visit",
    ] {
        let (_, mut boot, mut bob) = scoped();
        for (verb, table) in [
            ("ALTER", "t"),
            ("DROP", "t"),
            ("CREATE", "renamed_visit"),
            ("INSERT", "renamed_visit"),
        ] {
            assert_eq!(denied(&mut bob, sql), table_denied(verb, table), "{sql}");
            assert_eq!(row_text(boot.run("SELECT b FROM t")), vec![vec!["10"]]);
            boot.run(&format!("GRANT {verb} ON test.* TO 'bob'@'%'"))
                .unwrap();
        }
        bob.run(sql).unwrap();
        assert_eq!(
            row_text(boot.run("SELECT b FROM renamed_visit")),
            vec![vec!["10"]]
        );
    }
}

#[test]
fn ddl_visit_batch_like_and_foreign_key_sources() {
    let (_, mut boot, mut bob) = scoped();
    boot.run("GRANT CREATE, ALTER ON test.* TO 'bob'@'%'")
        .unwrap();
    assert_eq!(
        denied(&mut bob, "CREATE TABLE copied_visit LIKE t"),
        table_denied("CREATE", "t")
    );
    boot.run("GRANT SELECT ON test.t TO 'bob'@'%'").unwrap();
    bob.run("CREATE TABLE copied_visit LIKE t").unwrap();
    for sql in [
        "CREATE TABLE child_visit (a INT, FOREIGN KEY(a) REFERENCES t(a))",
        "ALTER TABLE u ADD CONSTRAINT fk_visit FOREIGN KEY(a) REFERENCES t(a)",
    ] {
        assert_eq!(denied(&mut bob, sql), table_denied("REFERENCES", "t"));
    }
    boot.run("GRANT REFERENCES ON test.t TO 'bob'@'%'").unwrap();
    bob.run("CREATE TABLE child_visit (a INT, FOREIGN KEY(a) REFERENCES t(a))")
        .unwrap();
    bob.run("ALTER TABLE u ADD CONSTRAINT fk_visit FOREIGN KEY(a) REFERENCES t(a)")
        .unwrap();
}

#[test]
fn ddl_visit_batch_database_alter_requires_schema_privilege() {
    let (_, mut boot, mut bob) = scoped();
    for sql in [
        "ALTER DATABASE test CHARACTER SET utf8mb4",
        "ALTER DATABASE CHARACTER SET utf8mb4",
    ] {
        assert_eq!(
            denied(&mut bob, sql),
            (
                1044,
                "Access denied for user 'bob'@'%' to database 'test'".into()
            )
        );
    }
    boot.run("GRANT ALTER ON test.* TO 'bob'@'%'").unwrap();
    // Admission succeeds and Go's AlterSchema runs.
    bob.run("ALTER DATABASE CHARACTER SET utf8mb4").unwrap();
}

#[test]
fn ddl_visit_batch_partition_and_fk_visits_follow_go_order() {
    use tidb_mysql::{
        AlterPriv as Alter, CreatePriv as Create, DropPriv as Drop, InsertPriv as Insert,
        ReferencesPriv as References,
    };
    let mut session = Session::new();
    // Go's preprocessor resolves an ALTER TABLE's target (`tableByName`)
    // before the planner collects the visits, so the targets exist.
    for sql in [
        "CREATE DATABASE other",
        "CREATE TABLE t (a INT PRIMARY KEY)",
        "CREATE TABLE u (a INT)",
        "CREATE TABLE other.u (a INT)",
    ] {
        session.run(sql).unwrap();
    }
    let cases = [
        // Go `buildDDL` (`planbuilder.go:5324`) visits the exchanged table
        // under the ALTER table's schema (`dbName`), not `spec.NewTable`'s.
        (
            "ALTER TABLE test.t EXCHANGE PARTITION p0 WITH TABLE other.u",
            vec![
                ("test", "t", Alter),
                ("test", "t", Drop),
                ("other", "u", Create),
                ("other", "u", Insert),
                ("test", "t", Insert),
                ("test", "t", Create),
                ("other", "u", Alter),
                ("other", "u", Drop),
            ],
        ),
        (
            "ALTER TABLE t DROP PARTITION p0",
            vec![("test", "t", Alter), ("test", "t", Drop)],
        ),
        (
            "ALTER TABLE t TRUNCATE PARTITION p0",
            vec![("test", "t", Alter), ("test", "t", Drop)],
        ),
        (
            "ALTER TABLE u ADD COLUMN c INT, ADD CONSTRAINT f FOREIGN KEY(a) REFERENCES other.t(a)",
            vec![("test", "u", Alter), ("other", "t", References)],
        ),
        (
            "CREATE TABLE u (a INT, FOREIGN KEY(a) REFERENCES other.t(a))",
            vec![("other", "t", References), ("test", "u", Create)],
        ),
    ];
    let cases = cases.into_iter().chain([
        (
            "CREATE TABLE other.u (a INT, FOREIGN KEY(a) REFERENCES t(a))",
            vec![("other", "t", References), ("other", "u", Create)],
        ),
        (
            "ALTER TABLE other.u ADD CONSTRAINT f FOREIGN KEY(a) REFERENCES t(a)",
            vec![("other", "u", Alter), ("other", "t", References)],
        ),
    ]);
    for (sql, expected) in cases {
        let stmt = tidb_parser::parse(sql).unwrap();
        let actual = session.collect_table_privileges(&stmt, false).unwrap();
        assert_eq!(
            actual
                .iter()
                .map(|r| (r.database.as_str(), r.table.as_str(), r.privilege))
                .collect::<Vec<_>>(),
            expected,
            "{sql}"
        );
    }
}

#[test]
fn ddl_visit_batch_local_temporary_admission_keeps_source_visits() {
    let (_, mut boot, mut bob) = scoped();
    bob.run("CREATE TEMPORARY TABLE tmp_visit (a INT)").unwrap();
    bob.run("INSERT INTO tmp_visit VALUES (1)").unwrap();
    bob.run("TRUNCATE TABLE tmp_visit").unwrap();
    assert!(row_text(bob.run("SELECT * FROM tmp_visit")).is_empty());
    // CREATE checks the database even when an existing temporary name shadows
    // a permanent one; a temporary LIKE source needs no SELECT privilege.
    assert_eq!(
        denied(&mut bob, "CREATE TABLE tmp_visit (a INT)"),
        table_denied("CREATE", "tmp_visit")
    );
    boot.run("GRANT CREATE ON test.* TO 'bob'@'%'").unwrap();
    crate::tests_support::assert_err(
        bob.run("CREATE TABLE tmp_copy_visit LIKE tmp_visit"),
        8006,
        "`create table like` is unsupported on temporary tables.",
    );
    bob.run("DROP TEMPORARY TABLE tmp_visit").unwrap();
}

#[test]
fn ddl_visit_batch_denial_keeps_transaction_and_grouped_schema() {
    let (_, mut boot, mut bob) = scoped();
    boot.run("GRANT SELECT, INSERT, ALTER ON test.* TO 'bob'@'%'")
        .unwrap();
    bob.run("BEGIN").unwrap();
    bob.run("INSERT INTO t VALUES (2,20)").unwrap();
    assert_eq!(
        denied(&mut bob, "TRUNCATE TABLE t"),
        table_denied("DROP", "t")
    );
    bob.run("ROLLBACK").unwrap();
    assert_eq!(row_text(boot.run("SELECT b FROM t")), vec![vec!["10"]]);
    assert_eq!(
        denied(
            &mut bob,
            "ALTER TABLE u ADD COLUMN pending INT, ADD CONSTRAINT f FOREIGN KEY(a) REFERENCES t(a)"
        ),
        table_denied("REFERENCES", "t")
    );
    assert!(!show_create(&mut boot, "u").contains("pending"));
}

#[test]
fn view_owner_batch_checks_body_select_before_create_privilege() {
    let (_, mut boot, mut bob) = scoped();
    assert_eq!(
        denied(&mut bob, "CREATE VIEW v AS SELECT a FROM t"),
        table_denied("SELECT", "t")
    );
    boot.run("GRANT SELECT ON test.t TO 'bob'@'%'").unwrap();
    assert_eq!(
        denied(&mut bob, "CREATE VIEW v AS SELECT a FROM t"),
        table_denied("CREATE VIEW", "v")
    );
    boot.run("GRANT CREATE VIEW ON test.* TO 'bob'@'%'")
        .unwrap();
    bob.run("CREATE VIEW v AS SELECT a FROM t").unwrap();
}

#[test]
fn view_owner_batch_replace_requires_drop_privilege() {
    let (_, mut boot, mut bob) = scoped();
    boot.run("GRANT CREATE VIEW ON test.* TO 'bob'@'%'")
        .unwrap();
    bob.run("CREATE VIEW v AS SELECT 1 AS a").unwrap();
    assert_eq!(
        denied(&mut bob, "CREATE OR REPLACE VIEW v AS SELECT 2 AS a"),
        table_denied("DROP", "v")
    );
    assert_eq!(row_text(boot.run("SELECT a FROM v")), vec![vec!["1"]]);
    boot.run("GRANT DROP ON test.v TO 'bob'@'%'").unwrap();
    bob.run("CREATE OR REPLACE VIEW v AS SELECT 2 AS a")
        .unwrap();
    assert_eq!(row_text(boot.run("SELECT a FROM v")), vec![vec!["2"]]);
}

/// Go `BuildDataSourceFromView` checks a `SQL SECURITY DEFINER` view's body
/// against the DEFINER while planning, `ErrViewInvalid` (1356) when the
/// definer cannot read it -- before the invoker's own missing `SELECT` on the
/// view is reported (1142). Corpus: `privilege/privileges` `TestSelectViewSecurity`.
#[test]
fn a_definer_view_is_invalid_when_its_definer_lost_the_base_table() {
    let (privs, mut boot, mut bob) = scoped();
    boot.run("CREATE TABLE viewsecurity (c INT)").unwrap();
    boot.run("CREATE USER 'selectusr'@'localhost'").unwrap();
    boot.run("GRANT CREATE VIEW ON test.* TO 'selectusr'@'localhost'")
        .unwrap();
    boot.run("GRANT SELECT ON test.viewsecurity TO 'selectusr'@'localhost'")
        .unwrap();
    let mut definer = session_as(&privs, boot.shared_catalog(), "selectusr", "localhost");
    definer.run("SELECT * FROM test.viewsecurity").unwrap();
    definer
        .run(
            "CREATE ALGORITHM = UNDEFINED SQL SECURITY DEFINER VIEW test.selectviewsecurity \
             AS SELECT * FROM test.viewsecurity",
        )
        .unwrap();
    boot.run("SELECT * FROM test.selectviewsecurity").unwrap();
    // While the definer can read the base table, the invoker is asked only
    // for the view.
    boot.run("GRANT SELECT ON test.selectviewsecurity TO 'bob'@'%'")
        .unwrap();
    bob.run("SELECT * FROM test.selectviewsecurity").unwrap();
    boot.run("REVOKE SELECT ON test.viewsecurity FROM 'selectusr'@'localhost'")
        .unwrap();
    for session in [&mut definer, &mut bob] {
        assert_eq!(
            denied(session, "SELECT * FROM test.selectviewsecurity").0,
            1356
        );
    }
}

/// Go `planbuilder.go:5496`: a `CREATE VIEW` whose DEFINER is not the
/// session's own `user@host` (`v.Definer.String() != User.String()`) needs
/// SUPER -- the host counts, not only the user name.
#[test]
fn a_view_definer_on_another_host_of_the_same_user_needs_super() {
    let (privs, mut boot, _) = scoped();
    boot.run("CREATE TABLE definer_base (c INT)").unwrap();
    boot.run("CREATE USER 'viewdef'@'localhost'").unwrap();
    boot.run("GRANT CREATE VIEW, SELECT ON test.* TO 'viewdef'@'localhost'")
        .unwrap();
    let mut user = session_as(&privs, boot.shared_catalog(), "viewdef", "localhost");
    assert_eq!(
        denied(
            &mut user,
            "CREATE DEFINER = 'viewdef'@'%' VIEW test.v_other_host AS SELECT c FROM test.definer_base",
        )
        .0,
        1227
    );
    user.run(
        "CREATE DEFINER = 'viewdef'@'localhost' VIEW test.v_same_host AS SELECT c FROM test.definer_base",
    )
    .unwrap();
}

/// A store timestamp after every write so far.
fn current_ts(session: &mut Session) -> String {
    session.run("BEGIN").unwrap();
    let crate::StmtResult::Rows(rows) = session.run("SELECT @@tidb_current_ts").unwrap() else {
        panic!("expected rows");
    };
    session.run("COMMIT").unwrap();
    String::from_utf8(rows[0][0].sql_bytes().unwrap()).unwrap()
}

/// Go `ExecuteStmt` runs `validateStatementReadOnlyInStaleness`
/// (`session.go:2822`) before `Compile`: inside a read-only staleness
/// transaction a write the account may not run is refused as a write, not
/// with the privilege error `Compile` would give.
#[test]
fn a_write_in_a_staleness_transaction_is_refused_before_privileges() {
    let (_, mut boot, mut bob) = scoped();
    let ts = current_ts(&mut boot);
    bob.run(&format!("START TRANSACTION READ ONLY AS OF TIMESTAMP {ts}"))
        .unwrap();
    assert_eq!(
        denied(&mut bob, "INSERT INTO t VALUES (2, 20)"),
        (
            1105,
            "only support read-only statement during read-only staleness transactions".to_owned()
        )
    );
}

/// Go refuses a write under `tidb_snapshot` in `ExecStmt`
/// (`adapter.go:1152`), after `Compile`: a DDL the account may not run gets
/// the privilege error first.
#[test]
fn a_ddl_under_tidb_snapshot_reports_privileges_first() {
    let (_, mut boot, mut bob) = scoped();
    // Go's tests write the GC safe point `SET @@tidb_snapshot` validates
    // against (`gcutil.ValidateSnapshot`).
    boot.run("INSERT INTO mysql.tidb VALUES ('tikv_gc_safe_point', '20060102-15:04:05.000 -0700', '')")
        .unwrap();
    let ts = current_ts(&mut boot);
    bob.run(&format!("SET @@tidb_snapshot = '{ts}'")).unwrap();
    assert_eq!(
        denied(&mut bob, "CREATE TABLE snapshot_ddl (a INT)"),
        table_denied("CREATE", "snapshot_ddl")
    );
}

/// `TestFieldList`: a connection with no schema selected may still name one in
/// `DESC db.t`, and an account without a column privilege is refused with 1142
/// rather than `ErrNoDB`.
#[test]
fn desc_of_a_qualified_table_without_a_current_database_checks_privileges() {
    let (privs, mut boot, _) = scoped();
    boot.run("CREATE USER 'tableaccess'@'localhost'").unwrap();
    boot.run("CREATE TABLE fieldlistt1 (a INT)").unwrap();
    let mut user = session_as(&privs, boot.shared_catalog(), "tableaccess", "localhost");
    assert_eq!(
        denied(&mut user, "DESC test.fieldlistt1"),
        (
            1142,
            "SELECT command denied to user 'tableaccess'@'localhost' for table 'fieldlistt1'"
                .to_owned()
        )
    );
}

/// An `SQL SECURITY INVOKER` view asks nothing of a definer: its body's
/// privileges are the invoker's own (Go keeps the body's visit info for the
/// invoker), so `SELECT` on the view alone is not enough.
#[test]
fn an_invoker_view_needs_the_invokers_own_privileges_on_its_body() {
    let (_, mut boot, mut bob) = scoped();
    boot.run("CREATE SQL SECURITY INVOKER VIEW iv AS SELECT a FROM t")
        .unwrap();
    boot.run("GRANT SELECT ON test.iv TO 'bob'@'%'").unwrap();
    assert_eq!(denied(&mut bob, "SELECT * FROM iv"), table_denied("SELECT", "t"));
    boot.run("GRANT SELECT ON test.t TO 'bob'@'%'").unwrap();
    bob.run("SELECT * FROM iv").unwrap();
}

/// Go `preprocessor.tableByName`: a missing table is reported as missing only
/// to an account that would hold some privilege on it; any other account is
/// denied, so existence cannot be probed (`TestTableNotExistNoPermissions`).
#[test]
fn a_missing_table_is_denied_not_reported_to_an_account_without_privileges() {
    let (privs, mut boot, _) = scoped();
    boot.run("CREATE USER 'nobody'@'%'").unwrap();
    let mut nobody = session_as(&privs, boot.shared_catalog(), "nobody", "%");
    assert_eq!(
        denied(&mut nobody, "SELECT * FROM test.nosuchtable"),
        (
            1142,
            "SELECT command denied to user 'nobody'@'%' for table 'nosuchtable'".to_owned()
        )
    );
    // Wherever the statement names it, beside a table that exists too.
    let elsewhere = [
        ("SELECT * FROM test.t, test.nosuchtable", "SELECT"),
        ("SELECT * FROM test.t WHERE EXISTS (SELECT 1 FROM test.nosuchtable)", "SELECT"),
        ("WITH c AS (SELECT * FROM test.nosuchtable) SELECT * FROM c", "SELECT"),
        ("INSERT INTO test.nosuchtable VALUES (1)", "INSERT"),
        ("INSERT INTO test.t SELECT * FROM test.nosuchtable", "SELECT"),
        ("UPDATE test.nosuchtable SET a = 1", "UPDATE"),
        ("DELETE FROM test.nosuchtable", "DELETE"),
    ];
    for (sql, verb) in elsewhere {
        let message = format!("{verb} command denied to user 'nobody'@'%' for table 'nosuchtable'");
        assert_eq!(denied(&mut nobody, sql), (1142, message), "{sql}");
    }
    boot.run("GRANT SELECT, INSERT, UPDATE, DELETE ON test.* TO 'nobody'@'%'").unwrap();
    assert_eq!(denied(&mut nobody, "SELECT * FROM test.nosuchtable").0, 1146);
    for (sql, _) in elsewhere {
        assert_eq!(denied(&mut nobody, sql).0, 1146, "{sql}");
    }
}

/// Writes read their sources through the same plan-time visit info: an
/// `INSERT .. SELECT` over a DEFINER view whose definer lost the base table is
/// `ErrViewInvalid` (1356) raised while planning, before the invoker's own
/// privileges are looked at.
#[test]
fn an_insert_select_over_an_invalid_definer_view_is_1356() {
    let (privs, mut boot, mut bob) = scoped();
    boot.run("CREATE TABLE base1 (c INT)").unwrap();
    boot.run("CREATE TABLE sink (c INT)").unwrap();
    boot.run("CREATE USER 'owner'@'localhost'").unwrap();
    boot.run("GRANT CREATE VIEW ON test.* TO 'owner'@'localhost'")
        .unwrap();
    boot.run("GRANT SELECT ON test.base1 TO 'owner'@'localhost'")
        .unwrap();
    let mut owner = session_as(&privs, boot.shared_catalog(), "owner", "localhost");
    owner
        .run("CREATE SQL SECURITY DEFINER VIEW test.dv AS SELECT * FROM test.base1")
        .unwrap();
    boot.run("GRANT SELECT ON test.dv TO 'bob'@'%'").unwrap();
    boot.run("GRANT INSERT ON test.sink TO 'bob'@'%'").unwrap();
    bob.run("INSERT INTO sink SELECT * FROM dv").unwrap();
    boot.run("REVOKE SELECT ON test.base1 FROM 'owner'@'localhost'")
        .unwrap();
    assert_eq!(denied(&mut bob, "INSERT INTO sink SELECT * FROM dv").0, 1356);
    assert_eq!(
        denied(&mut bob, "UPDATE sink JOIN dv ON sink.c = dv.c SET sink.c = 1").0,
        1356
    );
}

/// `scoped()` plus Go testkit probe A01's tables: bob reads `t` and `t2`,
/// inserts into `t3`, inserts into and updates `t4`, and holds nothing on
/// `secret`, which has two rows.
fn plan_order_scoped() -> (Session, Session) {
    let (_, mut boot, bob) = scoped();
    for sql in [
        "CREATE TABLE t2 (a INT PRIMARY KEY, b INT)",
        "CREATE TABLE t3 (a INT PRIMARY KEY, b INT)",
        "CREATE TABLE t4 (a INT PRIMARY KEY, b INT)",
        "CREATE TABLE secret (a INT PRIMARY KEY, b INT)",
        "INSERT INTO t2 VALUES (1, 1), (2, 2)",
        "INSERT INTO secret VALUES (1, 1), (2, 2)",
        "GRANT SELECT ON test.t TO 'bob'@'%'",
        "GRANT SELECT ON test.t2 TO 'bob'@'%'",
        "GRANT INSERT ON test.t3 TO 'bob'@'%'",
        "GRANT INSERT, UPDATE ON test.t4 TO 'bob'@'%'",
    ] {
        boot.run(sql).unwrap();
    }
    (boot, bob)
}

fn unknown_column(clause: &str) -> (u16, String) {
    (1054, format!("Unknown column 'nosuch' in '{clause}'"))
}

/// Go `planner.optimize` checks the `visitInfo` of the `PlanBuilder` that
/// built the statement once `buildLogicalPlan` returned: a statement whose
/// build fails reports the build's error, and only a statement that builds is
/// refused for its privileges. Captured from a Go testkit probe (user without
/// any privilege on `secret`).
#[test]
fn a_statement_that_cannot_be_built_reports_the_build_error_before_its_privileges() {
    let (_boot, mut bob) = plan_order_scoped();
    for (sql, expected) in [
        ("SELECT nosuch FROM secret", unknown_column("field list")),
        ("EXPLAIN SELECT nosuch FROM secret", unknown_column("field list")),
        ("UPDATE t2 SET b = nosuch", unknown_column("field list")),
        ("UPDATE t2 SET b = 1 WHERE nosuch = 1", unknown_column("where clause")),
        ("UPDATE secret SET b = nosuch WHERE a = 1", unknown_column("field list")),
        ("UPDATE t2, t SET t2.b = nosuch WHERE t2.a = t.a", unknown_column("field list")),
        ("EXPLAIN UPDATE t2 SET b = nosuch", unknown_column("field list")),
        ("DELETE FROM t2 WHERE nosuch = 1", unknown_column("where clause")),
        ("DELETE FROM secret WHERE nosuch = 1", unknown_column("where clause")),
        (
            "DELETE t2 FROM t2, t WHERE t2.a = t.a AND nosuch = 1",
            unknown_column("where clause"),
        ),
        ("EXPLAIN DELETE FROM t2 WHERE nosuch = 1", unknown_column("where clause")),
        ("INSERT INTO t2 VALUES (nosuch, 1)", unknown_column("field list")),
        ("INSERT INTO t3 SELECT nosuch FROM secret", unknown_column("field list")),
        (
            "INSERT INTO t3 VALUES (1, 1) ON DUPLICATE KEY UPDATE b = nosuch",
            unknown_column("field list"),
        ),
    ] {
        assert_eq!(denied(&mut bob, sql), expected, "{sql}");
    }
}

/// Go `checkSubQueryPrivilege` (7ebd126223): an uncorrelated subquery that
/// would run while the statement is built is refused first, so its own error
/// (here 1242, more than one row) never shows. Go testkit probe.
#[test]
fn a_subquery_is_refused_before_the_build_runs_it() {
    let (_boot, mut bob) = plan_order_scoped();
    for sql in [
        "SELECT (SELECT a FROM secret) FROM t",
        "SELECT * FROM t WHERE a = (SELECT a FROM secret)",
        "EXPLAIN SELECT (SELECT a FROM secret) FROM t",
        "UPDATE t2 SET b = (SELECT a FROM secret)",
        "DELETE FROM t2 WHERE a = (SELECT a FROM secret)",
        "INSERT INTO t3 VALUES ((SELECT a FROM secret), 1)",
        "PREPARE s FROM 'SELECT (SELECT a FROM secret) FROM t'",
        "PREPARE s FROM 'UPDATE t2 SET b = (SELECT a FROM secret)'",
        "PREPARE s FROM 'INSERT INTO t3 VALUES ((SELECT a FROM secret), 1)'",
        "PREPARE s FROM 'SELECT a FROM secret'",
        "PREPARE s FROM 'UPDATE secret SET b = 1'",
        "SET @a = (SELECT a FROM secret)",
        "PREPARE s FROM 'SET @a = (SELECT a FROM secret)'",
        "DO (SELECT a FROM secret)",
        "SELECT (SELECT max(a) FROM t), (SELECT a FROM secret) FROM t",
    ] {
        assert_eq!(denied(&mut bob, sql), table_denied("SELECT", "secret"), "{sql}");
    }
}

/// The privileges that statement's build visits are what is checked:
/// a point plan the account may not read is declined
/// (`checkFastPlanPrivilege`) and the ordinary build's `CheckPrivilege`
/// reports it; an ON DUPLICATE subquery's tables are checked; and a
/// `SELECT ... INTO OUTFILE` checks its query before FILE. Go testkit probe.
#[test]
fn a_built_statement_is_refused_for_the_privileges_its_build_visited() {
    let (_boot, mut bob) = plan_order_scoped();
    for (sql, expected) in [
        ("SELECT * FROM secret WHERE a = 1", table_denied("SELECT", "secret")),
        ("SELECT * FROM secret WHERE a IN (1, 2)", table_denied("SELECT", "secret")),
        ("SELECT (SELECT a FROM secret WHERE a = 1) FROM t", table_denied("SELECT", "secret")),
        ("DELETE FROM t2 WHERE a = 1", table_denied("DELETE", "t2")),
        ("DELETE FROM secret", table_denied("DELETE", "secret")),
        (
            "SELECT * FROM t WHERE b = 1 FOR UPDATE",
            table_denied("SELECT with locking clause", "t"),
        ),
        (
            "EXPLAIN INSERT INTO t4 VALUES (1, 1) ON DUPLICATE KEY UPDATE b = (SELECT a FROM secret WHERE a = 1)",
            table_denied("SELECT", "secret"),
        ),
        ("UPDATE t2 SET b = 1 WHERE a = 1", (8121, "privilege check for 'Update' fail".to_owned())),
        (
            "INSERT INTO t4 VALUES (1, 1) ON DUPLICATE KEY UPDATE b = (SELECT a FROM secret WHERE a = 1)",
            table_denied("SELECT", "secret"),
        ),
        (
            "SELECT * FROM secret INTO OUTFILE '/nonexistent-a01-dir/out'",
            table_denied("SELECT", "secret"),
        ),
        (
            "SELECT * FROM t INTO OUTFILE '/nonexistent-a01-dir/out'",
            (
                1227,
                "Access denied; you need (at least one of) the FILE privilege(s) for this operation"
                    .to_owned(),
            ),
        ),
    ] {
        assert_eq!(denied(&mut bob, sql), expected, "{sql}");
    }
    // A point plan checks only `SelectPriv` (`checkFastPlanPrivilege`), so a
    // locking point read needs no locking privilege, in a transaction or not.
    bob.run("SELECT * FROM t WHERE a = 1 FOR UPDATE").unwrap();
    bob.run("BEGIN").unwrap();
    bob.run("SELECT * FROM t WHERE a = 1 FOR UPDATE").unwrap();
    bob.run("ROLLBACK").unwrap();
}

/// Go master's `getInsertColExpr` (16d765369e) has a pointer receiver, so what
/// rewriting a VALUES (or SET) item appends to `visitInfo` -- a subquery's
/// tables -- reaches `CheckPrivilege`: an INSERT whose value reads a table the
/// account cannot read is refused, and writes nothing.
#[test]
fn an_insert_value_subquery_is_checked_for_privileges() {
    let (mut boot, mut bob) = plan_order_scoped();
    for sql in [
        "INSERT INTO t3 VALUES ((SELECT a FROM secret WHERE a = 2), 1)",
        "INSERT INTO t3 SET a = (SELECT a FROM secret WHERE a = 1) + 10, b = 1",
    ] {
        let error = bob.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(
            (error.code, error.message.as_str()),
            (1142, "SELECT command denied to user 'bob'@'%' for table 'secret'"),
            "{sql}"
        );
    }
    assert!(query_text(&mut boot, "SELECT a, b FROM t3").1.is_empty());
    bob.run("INSERT INTO t3 VALUES ((SELECT a FROM t2 WHERE a = 2), 1)").unwrap();
    assert_eq!(query_text(&mut boot, "SELECT a, b FROM t3").1, vec![vec!["2", "1"]]);
}

/// Go `GeneratePlanCacheStmtWithAST` checks `checkPreparedPriv` over the
/// visit infos its one `destBuilder.Build` left, for `PREPARE` and the binary
/// protocol's prepare alike: a build error precedes every denial, and a
/// denial is the first visit the build pushed. Each outcome is the one a Go
/// testkit gave (`testdata/prepare_dml_privileges_go.txt`).
#[test]
fn prepare_checks_the_visits_of_its_one_dml_build_like_go() {
    let privs = tidb_privilege::PrivilegeRegistry::default();
    let mut boot = bootstrap_session(&privs);
    boot.run("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT)")
        .unwrap();
    boot.run("CREATE TABLE s (id INT PRIMARY KEY, a INT)").unwrap();
    boot.run("INSERT INTO t VALUES (1,1,1),(2,2,2)").unwrap();
    boot.run("INSERT INTO s VALUES (1,1),(2,2)").unwrap();
    for (user, grant) in [
        ("u_sel", "GRANT SELECT ON test.t TO u_sel"),
        ("u_ins", "GRANT INSERT ON test.t TO u_ins"),
        ("u_upd", "GRANT UPDATE ON test.t TO u_upd"),
        ("u_del", "GRANT DELETE ON test.t TO u_del"),
        ("u_t", "GRANT ALL ON test.t TO u_t"),
        (
            "u_ts",
            "GRANT SELECT, INSERT, UPDATE, DELETE ON test.* TO u_ts",
        ),
    ] {
        boot.run(&format!("CREATE USER {user}")).unwrap();
        boot.run(grant).unwrap();
    }
    let mut sessions = std::collections::HashMap::new();
    let mut differences = Vec::new();
    for line in include_str!("../../testdata/prepare_dml_privileges_go.txt").lines() {
        let (statement, want) = line.split_once(" => ").unwrap();
        let mut parts = statement.splitn(3, " | ");
        let (user, mode, sql) = (
            parts.next().unwrap(),
            parts.next().unwrap(),
            parts.next().unwrap(),
        );
        let session = sessions
            .entry(user)
            .or_insert_with(|| session_as(&privs, boot.shared_catalog(), user, "%"));
        let outcome = match mode {
            "text" => session
                .run(&format!("PREPARE p FROM '{sql}'"))
                .map(|_| ())
                .map_err(|error| {
                    let error = error.to_mysql_error();
                    (error.code, error.message)
                }),
            _ => session
                .node_conn()
                .prepare_general(sql)
                .map(|_| ())
                .map_err(|error| (error.code, error.message)),
        };
        let got = match outcome {
            Ok(()) => "OK".to_owned(),
            Err((code, message)) => {
                let class_end = want.find(']').map_or(0, |end| end + 1);
                let class = want.get(4..class_end).unwrap_or_default();
                if class.ends_with(&format!(":{}]", code)) {
                    format!("ERR {class}{message}")
                } else {
                    format!("ERR {code} {message}")
                }
            }
        };
        if got != want {
            differences.push(format!("{statement}: {got}"));
        }
    }
    assert!(
        differences.is_empty(),
        "{} differences: {}",
        differences.len(),
        differences.join(" ;; ")
    );
}
