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

//! `FOREIGN KEY`: one test per rule `tidb_executor::foreign_key` transcreates.
//!
//! The corpus topics (`foreign_key*`, `savepoint_foreign_key_source` in
//! `rust/difftests/corpus/table/`) prove the SYMPTOM -- that a script of real
//! TiDB output replays -- and these prove the RULE, one at a time, so a
//! regression names itself instead of showing up as a line number in a
//! golden file.
//!
//! The original cases were captured from real TiDB through
//! `rust/difftests/gorun`. Later source-linked regressions identify their Go owner.

#![cfg(test)]

use crate::tests_support::{error_code, row_text, rows};
use crate::*;

/// A parent holding `(1)` and a child that references it, with `action`
/// spliced into the child's constraint.
fn pair(action: &str) -> Session {
    let mut session = Session::new();
    session.run("CREATE TABLE p (id INT PRIMARY KEY)").unwrap();
    session
        .run(&format!(
            "CREATE TABLE c (id INT, pid INT, FOREIGN KEY (pid) REFERENCES p(id) {action})"
        ))
        .unwrap();
    session.run("INSERT INTO p VALUES (1), (2)").unwrap();
    session.run("INSERT INTO c VALUES (10, 1)").unwrap();
    session
}

/// The child side: a referencing value must name an existing parent row.
#[test]
fn a_child_row_must_reference_an_existing_parent_row() {
    let mut session = pair("");
    assert_eq!(
        error_code(&mut session, "INSERT INTO c VALUES (20, 99)"),
        Some(1452)
    );
    assert_eq!(error_code(&mut session, "INSERT INTO c VALUES (20, 2)"), None);
    // An UPDATE of the child re-checks exactly as an INSERT does.
    assert_eq!(
        error_code(&mut session, "UPDATE c SET pid = 99 WHERE id = 20"),
        Some(1452)
    );
    assert_eq!(rows(&mut session, "SELECT pid FROM c ORDER BY id").len(), 2);
}

/// MATCH SIMPLE, MySQL/TiDB's only implemented mode: ANY null component
/// skips the check entirely, composite keys included.
#[test]
fn a_null_referencing_column_skips_the_check_even_in_a_composite_key() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE cp (x INT, y INT, PRIMARY KEY (x, y))")
        .unwrap();
    session
        .run("CREATE TABLE cc (a INT, b INT, FOREIGN KEY (a, b) REFERENCES cp(x, y))")
        .unwrap();
    session.run("INSERT INTO cp VALUES (1, 1)").unwrap();
    assert_eq!(error_code(&mut session, "INSERT INTO cc VALUES (1, NULL)"), None);
    assert_eq!(error_code(&mut session, "INSERT INTO cc VALUES (NULL, 2)"), None);
    assert_eq!(error_code(&mut session, "INSERT INTO cc VALUES (1, 1)"), None);
    // Both components non-null and no parent row: the one rejected case.
    assert_eq!(
        error_code(&mut session, "INSERT INTO cc VALUES (1, 2)"),
        Some(1452)
    );
}

/// The parent side, default action: a referenced row cannot be deleted, and
/// an unreferenced one can.
#[test]
fn a_referenced_parent_row_cannot_be_deleted_without_an_action() {
    let mut session = pair("");
    assert_eq!(error_code(&mut session, "DELETE FROM p WHERE id = 1"), Some(1451));
    assert_eq!(
        rows(&mut session, "SELECT id FROM p ORDER BY id"),
        vec![vec!["1"], vec!["2"]]
    );
    assert_eq!(error_code(&mut session, "DELETE FROM p WHERE id = 2"), None);
}

/// `NO ACTION` and `SET DEFAULT` are not deferred and not defaulting: InnoDB
/// never implemented `SET DEFAULT`, so both behave exactly as `RESTRICT`.
#[test]
fn no_action_and_set_default_both_restrict() {
    for action in [
        "ON DELETE NO ACTION",
        "ON DELETE SET DEFAULT",
        "ON DELETE RESTRICT",
    ] {
        let mut session = pair(action);
        assert_eq!(
            error_code(&mut session, "DELETE FROM p WHERE id = 1"),
            Some(1451),
            "{action} should restrict"
        );
        assert_eq!(
            rows(&mut session, "SELECT pid FROM c"),
            vec![vec!["1"]],
            "{action} should leave the child untouched"
        );
    }
}

/// The parent side only triggers on a value that ACTUALLY changes: touching
/// an unreferenced column, or assigning a referenced one its own value,
/// never checks a dependent.
#[test]
fn only_a_changed_referenced_value_triggers_the_parent_side() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE p (id INT PRIMARY KEY, nm VARCHAR(10))")
        .unwrap();
    session
        .run("CREATE TABLE c (id INT, pid INT, FOREIGN KEY (pid) REFERENCES p(id))")
        .unwrap();
    session.run("INSERT INTO p VALUES (1, 'a')").unwrap();
    session.run("INSERT INTO c VALUES (10, 1)").unwrap();
    assert_eq!(
        error_code(&mut session, "UPDATE p SET nm = 'z' WHERE id = 1"),
        None
    );
    assert_eq!(error_code(&mut session, "UPDATE p SET id = 1 WHERE id = 1"), None);
    assert_eq!(
        error_code(&mut session, "UPDATE p SET id = 99 WHERE id = 1"),
        Some(1451)
    );
    assert_eq!(
        rows(&mut session, "SELECT id, nm FROM p"),
        vec![vec!["1", "z"]]
    );
}

/// `ON DELETE CASCADE` recurses through as many foreign-key hops as exist,
/// which is what makes deleting one `p` row empty `g` as well as `c`.
#[test]
fn on_delete_cascade_reaches_through_more_than_one_hop() {
    let mut session = Session::new();
    session.run("CREATE TABLE p (id INT PRIMARY KEY)").unwrap();
    session
        .run(
            "CREATE TABLE c (id INT PRIMARY KEY, pid INT, \
             FOREIGN KEY (pid) REFERENCES p(id) ON DELETE CASCADE)",
        )
        .unwrap();
    session
        .run(
            "CREATE TABLE g (id INT, cid INT, \
             FOREIGN KEY (cid) REFERENCES c(id) ON DELETE CASCADE)",
        )
        .unwrap();
    session.run("INSERT INTO p VALUES (1), (2)").unwrap();
    session
        .run("INSERT INTO c VALUES (10, 1), (11, 1), (12, 2)")
        .unwrap();
    session.run("INSERT INTO g VALUES (100, 10)").unwrap();
    session.run("DELETE FROM p WHERE id = 1").unwrap();
    assert_eq!(rows(&mut session, "SELECT id FROM p"), vec![vec!["2"]]);
    assert_eq!(rows(&mut session, "SELECT id FROM c"), vec![vec!["12"]]);
    assert!(rows(&mut session, "SELECT id FROM g").is_empty());
}

/// `ON UPDATE CASCADE` repoints the dependents at the new value, and does so
/// through the same hops.
#[test]
fn on_update_cascade_repoints_dependents_through_more_than_one_hop() {
    let mut session = Session::new();
    session.run("CREATE TABLE p (id INT PRIMARY KEY)").unwrap();
    session
        .run(
            "CREATE TABLE c (id INT PRIMARY KEY, pid INT, \
             FOREIGN KEY (pid) REFERENCES p(id) ON UPDATE CASCADE)",
        )
        .unwrap();
    session
        .run(
            "CREATE TABLE g (id INT, cid INT, \
             FOREIGN KEY (cid) REFERENCES c(id) ON UPDATE CASCADE)",
        )
        .unwrap();
    session.run("INSERT INTO p VALUES (1)").unwrap();
    session.run("INSERT INTO c VALUES (10, 1)").unwrap();
    session.run("INSERT INTO g VALUES (100, 10)").unwrap();
    session.run("UPDATE p SET id = 99 WHERE id = 1").unwrap();
    assert_eq!(rows(&mut session, "SELECT id FROM p"), vec![vec!["99"]]);
    assert_eq!(
        rows(&mut session, "SELECT id, pid FROM c"),
        vec![vec!["10", "99"]]
    );
    // The second hop's referenced value did not change, so `g` is untouched
    // -- the cascade repoints, it does not renumber.
    assert_eq!(
        rows(&mut session, "SELECT id, cid FROM g"),
        vec![vec!["100", "10"]]
    );
}

/// `SET NULL` nulls the referencing columns rather than removing the row.
#[test]
fn set_null_nulls_the_referencing_columns() {
    let mut session = pair("ON DELETE SET NULL");
    session.run("INSERT INTO c VALUES (11, 2)").unwrap();
    session.run("DELETE FROM p WHERE id = 1").unwrap();
    assert_eq!(
        rows(&mut session, "SELECT id, pid FROM c ORDER BY id"),
        vec![vec!["10", "NULL"], vec!["11", "2"]]
    );
}

/// `INSERT IGNORE` downgrades a violation to a per-row skip: the good rows
/// land, the violating ones do not, and the statement succeeds.
#[test]
fn insert_ignore_skips_only_the_violating_rows() {
    let mut session = Session::new();
    session.run("CREATE TABLE p (i INT PRIMARY KEY)").unwrap();
    session
        .run("CREATE TABLE c (i INT, FOREIGN KEY (i) REFERENCES p(i))")
        .unwrap();
    session.run("INSERT INTO p VALUES (1), (3)").unwrap();
    session
        .run("INSERT IGNORE INTO c VALUES (1), (NULL), (1), (2), (3), (4)")
        .unwrap();
    assert_eq!(
        rows(&mut session, "SELECT i FROM c ORDER BY i"),
        vec![vec!["NULL"], vec!["1"], vec!["1"], vec!["3"]]
    );
}

/// `UPDATE IGNORE` applies the same per-row foreign-key rule: the violating
/// replacement is skipped, reported as a warning, and leaves the child row as
/// it was.
#[test]
fn update_ignore_skips_a_child_foreign_key_violation() {
    let mut session = Session::new();
    session.run("CREATE TABLE p (id INT PRIMARY KEY)").unwrap();
    session
        .run("CREATE TABLE c (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES p(id))")
        .unwrap();
    session.run("INSERT INTO p VALUES (1)").unwrap();
    session.run("INSERT INTO c VALUES (10, 1)").unwrap();

    assert_eq!(
        session
            .run("UPDATE IGNORE c SET pid = 2 WHERE id = 10")
            .unwrap(),
        StmtResult::Affected(0)
    );
    assert_eq!(session.warnings().len(), 1);
    assert_eq!(session.warnings()[0].code(), 1452);
    assert_eq!(
        rows(&mut session, "SELECT id,pid FROM c"),
        vec![vec!["10", "1"]]
    );
}

/// `DELETE IGNORE` downgrades the parent side the same way: a restricted row
/// is left in place and the rest of the statement still runs.
#[test]
fn delete_ignore_skips_only_the_restricted_rows() {
    let mut session = pair("");
    // `p` holds 1 (referenced) and 2 (not).
    assert_eq!(error_code(&mut session, "DELETE FROM p"), Some(1451));
    assert_eq!(error_code(&mut session, "DELETE IGNORE FROM p"), None);
    assert_eq!(rows(&mut session, "SELECT id FROM p"), vec![vec!["1"]]);
}

/// `foreign_key_checks = 0` disables the DML checks, and is NOT retroactive:
/// a row written while it was off survives turning it back on.
#[test]
fn foreign_key_checks_off_bypasses_the_checks_and_is_not_retroactive() {
    let mut session = pair("");
    assert_eq!(
        error_code(&mut session, "INSERT INTO c VALUES (20, 99)"),
        Some(1452)
    );
    session.run("SET foreign_key_checks = 0").unwrap();
    assert_eq!(error_code(&mut session, "INSERT INTO c VALUES (20, 99)"), None);
    assert_eq!(error_code(&mut session, "DELETE FROM p WHERE id = 1"), None);
    session.run("SET foreign_key_checks = 1").unwrap();
    assert_eq!(
        rows(&mut session, "SELECT id, pid FROM c ORDER BY id"),
        vec![vec!["10", "1"], vec!["20", "99"]]
    );
    // And the checks are back on for the NEXT statement.
    assert_eq!(
        error_code(&mut session, "INSERT INTO c VALUES (30, 98)"),
        Some(1452)
    );
}

/// `foreign_key_checks` is a strictly typed boolean, so a non-boolean value
/// is rejected and leaves the setting where it was.
#[test]
fn foreign_key_checks_rejects_a_non_boolean_value() {
    let mut session = Session::new();
    session.run("SET foreign_key_checks = 0").unwrap();
    assert!(session.run("SET foreign_key_checks = 3").is_err());
    assert_eq!(
        rows(&mut session, "SELECT @@foreign_key_checks"),
        vec![vec!["0"]]
    );
    session.run("SET foreign_key_checks = DEFAULT").unwrap();
    assert_eq!(
        rows(&mut session, "SELECT @@foreign_key_checks"),
        vec![vec!["1"]]
    );
}

/// `DROP TABLE` is refused while a table OUTSIDE the statement still
/// references the parent with Go's dedicated 3730 diagnostic, all-or-nothing
/// over the whole statement -- and dropping the pair together succeeds
/// whichever order they are listed in.
#[test]
fn drop_table_is_refused_while_a_foreign_key_still_points_at_it() {
    let mut session = pair("");
    let error = session
        .run("DROP TABLE p")
        .expect_err("a referenced parent cannot be dropped");
    let mysql_error = error.to_mysql_error();
    assert_eq!(mysql_error.code, 3730);
    assert_eq!(
        mysql_error.message,
        "Cannot drop table 'p' referenced by a foreign key constraint 'fk_1' on table 'c'."
    );
    assert!(session.run("SELECT id FROM p").is_ok());
    assert_eq!(error_code(&mut session, "DROP TABLE p, c"), None);
}

/// `TRUNCATE TABLE` uses the DDL owner error (1701), not the row-level
/// parent-mutation error (1451), and leaves both tables untouched. A
/// self-reference is safe because truncation removes the parent and child
/// rows together; turning the session switch off also bypasses the check.
#[test]
fn truncate_table_is_refused_while_a_foreign_key_still_points_at_it() {
    let mut session = pair("");
    let error = session
        .run("TRUNCATE TABLE p")
        .expect_err("a referenced parent cannot be truncated");
    let mysql_error = error.to_mysql_error();
    assert_eq!(mysql_error.code, 1701);
    assert_eq!(
        mysql_error.message,
        "Cannot truncate a table referenced in a foreign key constraint (`test`.`c` CONSTRAINT `fk_1`)"
    );
    assert_eq!(
        rows(&mut session, "SELECT id FROM p ORDER BY id"),
        vec![vec!["1"], vec!["2"]]
    );

    session.run("SET foreign_key_checks = 0").unwrap();
    assert_eq!(error_code(&mut session, "TRUNCATE TABLE p"), None);
    assert!(rows(&mut session, "SELECT id FROM p").is_empty());
    // The child row remains when checks are disabled, matching Go's owner
    // gate: no DDL-time referral validation is performed in this mode.
    assert_eq!(rows(&mut session, "SELECT id FROM c"), vec![vec!["10"]]);

    let mut self_reference = Session::new();
    self_reference
        .run("CREATE TABLE tree (id INT PRIMARY KEY, parent INT)")
        .unwrap();
    self_reference
        .run("ALTER TABLE tree ADD FOREIGN KEY (parent) REFERENCES tree(id)")
        .unwrap();
    self_reference
        .run("INSERT INTO tree VALUES (1, NULL)")
        .unwrap();
    assert_eq!(error_code(&mut self_reference, "TRUNCATE TABLE tree"), None);
}

/// With the checks off, `DROP TABLE` of a referenced parent is allowed --
/// the same switch governs the DDL check and the DML one.
#[test]
fn foreign_key_checks_off_allows_dropping_a_referenced_parent() {
    let mut session = pair("");
    session.run("SET foreign_key_checks = 0").unwrap();
    assert_eq!(error_code(&mut session, "DROP TABLE p"), None);
}

/// `DROP DATABASE` uses Go's cross-schema 3730 owner error and does not
/// remove anything until every outside-schema referral is gone. Children in
/// the database being dropped together are not a referral blocker.
#[test]
fn drop_database_is_refused_by_an_outside_schema_foreign_key() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (id INT PRIMARY KEY, b INT, INDEX (b))")
        .unwrap();
    session
        .run("CREATE TABLE t2 (id INT PRIMARY KEY, b INT, FOREIGN KEY fk_b (b) REFERENCES t1(id))")
        .unwrap();
    session.run("CREATE DATABASE test2").unwrap();
    session
        .run("CREATE TABLE test2.t3 (id INT PRIMARY KEY, b INT, FOREIGN KEY fk_b (b) REFERENCES test.t2(id))")
        .unwrap();

    let error = session
        .run("DROP DATABASE test")
        .expect_err("the outside-schema child must block the drop");
    let mysql_error = error.to_mysql_error();
    assert_eq!(mysql_error.code, 3730);
    assert_eq!(
        mysql_error.message,
        "Cannot drop table 't2' referenced by a foreign key constraint 'fk_b' on table 't3'."
    );
    assert!(session.run("SELECT id FROM t2").is_ok());

    session.run("DROP TABLE test2.t3").unwrap();
    assert_eq!(error_code(&mut session, "DROP DATABASE test"), None);
}

#[test]
fn foreign_key_checks_off_allows_dropping_database_with_external_reference() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE parent (id INT PRIMARY KEY)")
        .unwrap();
    session.run("CREATE DATABASE child_db").unwrap();
    session
        .run("CREATE TABLE child_db.child (id INT PRIMARY KEY, parent_id INT, FOREIGN KEY fk_parent (parent_id) REFERENCES test.parent(id))")
        .unwrap();

    session.run("SET FOREIGN_KEY_CHECKS=0").unwrap();
    assert_eq!(error_code(&mut session, "DROP DATABASE test"), None);
    assert!(session.run("SELECT id FROM child_db.child").is_ok());
}

/// `CREATE TABLE` resolves the `REFERENCES` clause while the checks are on,
/// so a child cannot name a parent that does not exist -- and can when they
/// are off, which is how a dump restores tables in any order.
#[test]
fn a_reference_to_a_missing_table_is_a_create_time_error_unless_checks_are_off() {
    let mut session = Session::new();
    assert!(session
        .run("CREATE TABLE c (id INT, pid INT, FOREIGN KEY (pid) REFERENCES nope(id))")
        .is_err());
    session.run("SET foreign_key_checks = 0").unwrap();
    session
        .run("CREATE TABLE c (id INT, pid INT, FOREIGN KEY (pid) REFERENCES nope(id))")
        .unwrap();
}

/// A `REFERENCES` clause whose column count does not match the referencing
/// key is `ErrWrongFkDef` (1239), before any row is looked at.
#[test]
fn a_mismatched_reference_arity_is_rejected() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE p (x INT, y INT, PRIMARY KEY (x, y))")
        .unwrap();
    assert_eq!(
        error_code(
            &mut session,
            "CREATE TABLE c (a INT, FOREIGN KEY (a) REFERENCES p(x, y))"
        ),
        Some(1239)
    );
}

/// A cascade inside a transaction is taken back with the transaction, so a
/// `ROLLBACK TO` restores parent and child together.
#[test]
fn a_cascade_is_taken_back_by_rollback_to_savepoint() {
    let mut session = pair("ON DELETE CASCADE");
    session.run("BEGIN").unwrap();
    session.run("SAVEPOINT sp").unwrap();
    session.run("DELETE FROM p WHERE id = 1").unwrap();
    assert!(rows(&mut session, "SELECT id FROM c").is_empty());
    session.run("ROLLBACK TO sp").unwrap();
    assert_eq!(
        rows(&mut session, "SELECT id, pid FROM c"),
        vec![vec!["10", "1"]]
    );
    assert_eq!(
        rows(&mut session, "SELECT id FROM p ORDER BY id"),
        vec![vec!["1"], vec!["2"]]
    );
    session.run("ROLLBACK").unwrap();
}

/// `SHOW CREATE TABLE` round-trips the constraint, byte for byte against
/// real TiDB -- including the implicit `KEY` TiDB adds for the referencing
/// columns, and its absence when an existing key already covers them.
#[test]
fn show_create_table_prints_the_constraint_and_its_implicit_index() {
    let mut session = Session::new();
    session.run("CREATE TABLE p (id INT PRIMARY KEY)").unwrap();
    session
        .run(
            "CREATE TABLE c (id INT, pid INT, \
             FOREIGN KEY (pid) REFERENCES p(id) ON DELETE CASCADE)",
        )
        .unwrap();
    assert_eq!(
        rows(&mut session, "SHOW CREATE TABLE c")[0][1],
        "CREATE TABLE `c` (\n  \
         `id` int DEFAULT NULL,\n  \
         `pid` int DEFAULT NULL,\n  \
         KEY `fk_1` (`pid`),\n  \
         CONSTRAINT `fk_1` FOREIGN KEY (`pid`) REFERENCES `p` (`id`) ON DELETE CASCADE\n\
         ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
    );
    // A key whose PREFIX is the referencing columns already covers the
    // constraint, so no implicit index is added; one that merely contains
    // them does not.
    session
        .run("CREATE TABLE e (pid INT, k INT, KEY kk (pid, k), FOREIGN KEY (pid) REFERENCES p(id))")
        .unwrap();
    assert!(!rows(&mut session, "SHOW CREATE TABLE e")[0][1].contains("KEY `fk_1`"));
    session
        .run("CREATE TABLE f (pid INT, k INT, KEY kk (k, pid), FOREIGN KEY (pid) REFERENCES p(id))")
        .unwrap();
    assert!(rows(&mut session, "SHOW CREATE TABLE f")[0][1].contains("KEY `fk_1` (`pid`)"));
    // The clustered primary key covers it too.
    session
        .run("CREATE TABLE g (pid INT PRIMARY KEY, FOREIGN KEY (pid) REFERENCES p(id))")
        .unwrap();
    assert!(!rows(&mut session, "SHOW CREATE TABLE g")[0][1].contains("KEY `fk_1`"));
}

/// A constraint names the other side by TABLE name and its own side by COLUMN
/// name, so dropping a constrained column would leave it naming something
/// that is gone. That operation is REFUSED on a participating table rather
/// than corrupting it. Whole-table renames are handled separately and rewrite
/// the stored table reference, matching Go.
///
/// This test USED TO assert that `ADD COLUMN` and a repositioning `MODIFY`
/// were refused too, which encoded the old blanket refusal as if it were the
/// rule. It is not: captured from real TiDB, `alter table c add column extra
/// int`, `alter table c modify column pid int first` and `alter table p add
/// column extra int` all SUCCEED, and the constraint survives all three,
/// because the constraint resolves its names at every use. They are listed
/// below as the statements that must keep working.
#[test]
fn a_layout_change_or_rename_is_refused_on_either_side_of_a_constraint() {
    for statement in ["ALTER TABLE c DROP COLUMN pid", "ALTER TABLE p DROP COLUMN id"] {
        let mut session = pair("");
        assert!(
            session.run(statement).is_err(),
            "{statement} should be refused"
        );
    }
    for statement in [
        "ALTER TABLE c ADD COLUMN extra INT",
        "ALTER TABLE c MODIFY COLUMN pid INT FIRST",
        "ALTER TABLE p ADD COLUMN extra INT",
    ] {
        let mut session = pair("");
        session
            .run(statement)
            .unwrap_or_else(|e| panic!("{statement}: {e:?}"));
        // The constraint still holds afterwards, which is what makes the
        // acceptance safe rather than merely permissive.
        assert_eq!(
            error_code(&mut session, "INSERT INTO c (id, pid) VALUES (30, 99)"),
            Some(1452),
            "{statement}"
        );
    }
    // A column no constraint uses drops freely, and the key still holds.
    let mut session = pair("");
    session.run("ALTER TABLE c DROP COLUMN id").unwrap();
    assert_eq!(
        error_code(&mut session, "INSERT INTO c (pid) VALUES (99)"),
        Some(1452)
    );
    // An index change touches neither addressing scheme, so it still runs.
    let mut session = pair("");
    session.run("ALTER TABLE c ADD INDEX kid (id)").unwrap();
    // And a table with no foreign key at all is unaffected.
    session.run("CREATE TABLE plain (a INT)").unwrap();
    session.run("ALTER TABLE plain ADD COLUMN b INT").unwrap();
    session.run("RENAME TABLE plain TO plainer").unwrap();
}

/// Go rewrites foreign-key table references when either side is renamed,
/// including a self-reference moved across schemas.
#[test]
fn rename_table_rewrites_foreign_key_references() {
    let mut session = Session::new();
    session.run("CREATE DATABASE test2").unwrap();
    session.run("CREATE DATABASE test3").unwrap();

    session.run("SET foreign_key_checks=0").unwrap();
    session
        .run("CREATE TABLE t1 (id INT PRIMARY KEY, a INT, FOREIGN KEY fk(a) REFERENCES t1(id))")
        .unwrap();
    session.run("RENAME TABLE test.t1 TO test2.t2").unwrap();
    let self_ref = rows(&mut session, "SHOW CREATE TABLE test2.t2")[0][1].clone();
    assert!(self_ref.contains("REFERENCES `t2` (`id`)") && self_ref.contains("CONSTRAINT `fk`"));

    session.run("DROP TABLE test2.t2").unwrap();
    session.run("SET foreign_key_checks=1").unwrap();
    session
        .run("CREATE TABLE t1 (id INT PRIMARY KEY, a INT)")
        .unwrap();
    session
        .run("CREATE TABLE t2 (id INT PRIMARY KEY, b INT, FOREIGN KEY fk_b(b) REFERENCES test.t1(id))")
        .unwrap();
    session.run("RENAME TABLE test.t2 TO test2.tt2").unwrap();
    session
        .run("ALTER TABLE test2.tt2 RENAME TO test2.tt3")
        .unwrap();
    let child_ref = rows(&mut session, "SHOW CREATE TABLE test2.tt3")[0][1].clone();
    assert!(
        child_ref.contains("REFERENCES `test`.`t1` (`id`)")
            || child_ref.contains("REFERENCES `t1` (`id`)")
    );
    session.run("RENAME TABLE test.t1 TO test3.tt1").unwrap();
    let moved_parent_ref = rows(&mut session, "SHOW CREATE TABLE test2.tt3")[0][1].clone();
    assert!(moved_parent_ref.contains("REFERENCES `test3`.`tt1` (`id`)"));
}

/// Go carries FKInfo column names through `RENAME COLUMN` on either side of a
/// constraint, including a self-reference and multiple children.
#[test]
fn rename_column_rewrites_foreign_key_references() {
    let mut session = Session::new();
    session.run("SET foreign_key_checks=0").unwrap();
    session
        .run("CREATE TABLE t1 (id INT PRIMARY KEY, a INT, b INT, FOREIGN KEY fk(a) REFERENCES t1(id))")
        .unwrap();
    session
        .run("ALTER TABLE t1 RENAME COLUMN id TO kid")
        .unwrap();
    session.run("ALTER TABLE t1 RENAME COLUMN a TO aa").unwrap();
    session.run("SET foreign_key_checks=1").unwrap();
    let self_ref = rows(&mut session, "SHOW CREATE TABLE t1")[0][1].clone();
    assert!(
        self_ref.contains("FOREIGN KEY (`aa`)") && self_ref.contains("REFERENCES `t1` (`kid`)")
    );

    session.run("DROP TABLE t1").unwrap();
    session
        .run("CREATE TABLE t1 (id INT PRIMARY KEY, b INT, INDEX(b))")
        .unwrap();
    session
        .run("CREATE TABLE t2 (a INT, b INT, FOREIGN KEY fk_1(a) REFERENCES t1(b), FOREIGN KEY fk_2(b) REFERENCES t1(b))")
        .unwrap();
    session.run("ALTER TABLE t2 RENAME COLUMN a TO aa").unwrap();
    session.run("ALTER TABLE t1 RENAME COLUMN b TO bb").unwrap();
    session.run("ALTER TABLE t2 RENAME COLUMN b TO bb").unwrap();
    let child = rows(&mut session, "SHOW CREATE TABLE t2")[0][1].clone();
    assert!(child.contains("FOREIGN KEY (`aa`)") && child.contains("FOREIGN KEY (`bb`)"));
    assert_eq!(
        child.matches("REFERENCES `t1` (`bb`)").count(),
        2,
        "{child}"
    );
}

/// A parent whose REFERENCED column is a STORED GENERATED column, with a
/// child that cascades both ways -- the fixture of
/// `TestForeignKeyAndGeneratedColumn` in
/// `tests/integrationtest/t/executor/foreign_key.test`.
fn generated_parent() -> Session {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (a INT, b INT AS (a) STORED, INDEX(b))")
        .unwrap();
    session
        .run(
            "CREATE TABLE t2 (a INT, b INT, CONSTRAINT fk FOREIGN KEY (b) REFERENCES t1(b) \
             ON DELETE CASCADE ON UPDATE CASCADE)",
        )
        .unwrap();
    session.run("INSERT INTO t1 (a) VALUES (1),(2)").unwrap();
    session.run("INSERT INTO t2 (a) VALUES (1),(2)").unwrap();
    session.run("UPDATE t2 SET b=a").unwrap();
    session.run("INSERT INTO t2 VALUES (1,1),(2,2)").unwrap();
    session
}

/// THE STALE-KEY TRAP. An `UPDATE` assigns only the columns its `SET` list
/// names, so a STORED generated column still holds the value computed from
/// the OLD dependency when the referential operators run. If the cascade
/// reads that row, the referenced key looks UNCHANGED and `ON UPDATE CASCADE`
/// never fires -- the children keep pointing at a key the parent no longer
/// has, which is a wrong row set on the very next `SELECT`.
///
/// Recorded TiDB (`tests/integrationtest/r/executor/foreign_key.result`,
/// `TestForeignKeyAndGeneratedColumn`): after `update t1 set a=a+10 where
/// a=1`, `t1` is `2|2` and `11|11`, and `t2` is `1|11`, `1|11`, `2|2`, `2|2`.
#[test]
fn on_update_cascade_fires_when_the_referenced_column_is_generated() {
    let mut session = generated_parent();
    assert_eq!(
        rows(&mut session, "SELECT * FROM t2 ORDER BY a"),
        vec![
            vec!["1".to_owned(), "1".to_owned()],
            vec!["1".to_owned(), "1".to_owned()],
            vec!["2".to_owned(), "2".to_owned()],
            vec!["2".to_owned(), "2".to_owned()],
        ]
    );
    session.run("UPDATE t1 SET a=a+10 WHERE a=1").unwrap();
    assert_eq!(
        rows(&mut session, "SELECT * FROM t1 ORDER BY a"),
        vec![
            vec!["2".to_owned(), "2".to_owned()],
            vec!["11".to_owned(), "11".to_owned()],
        ]
    );
    assert_eq!(
        rows(&mut session, "SELECT * FROM t2 ORDER BY a"),
        vec![
            vec!["1".to_owned(), "11".to_owned()],
            vec!["1".to_owned(), "11".to_owned()],
            vec!["2".to_owned(), "2".to_owned()],
            vec!["2".to_owned(), "2".to_owned()],
        ]
    );
    // The indexes agree with the rows the cascade rewrote, on both sides.
    session.run("ADMIN CHECK TABLE t1").unwrap();
    session.run("ADMIN CHECK TABLE t2").unwrap();
}

/// The same fixture's `ON DELETE CASCADE` half, which withdraws a key by
/// deleting the row rather than by rewriting it. Recorded TiDB: after
/// `delete from t1 where a=2`, `t1` is `11|11` and `t2` is `1|11`, `1|11`.
#[test]
fn on_delete_cascade_follows_a_generated_referenced_column() {
    let mut session = generated_parent();
    session.run("UPDATE t1 SET a=a+10 WHERE a=1").unwrap();
    session.run("DELETE FROM t1 WHERE a=2").unwrap();
    assert_eq!(
        rows(&mut session, "SELECT * FROM t1 ORDER BY a"),
        vec![vec!["11".to_owned(), "11".to_owned()]]
    );
    assert_eq!(
        rows(&mut session, "SELECT * FROM t2 ORDER BY a"),
        vec![
            vec!["1".to_owned(), "11".to_owned()],
            vec!["1".to_owned(), "11".to_owned()],
        ]
    );
    session.run("ADMIN CHECK TABLE t1").unwrap();
    session.run("ADMIN CHECK TABLE t2").unwrap();
}

/// THE CONTROL. Recomputing the new row before the referential operators must
/// not make every `UPDATE` look like a change: an assignment that leaves the
/// referenced value where it was still withdraws nothing, so a `RESTRICT`
/// parent stays updatable and a `CASCADE` child stays put.
#[test]
fn an_update_that_does_not_move_the_referenced_key_still_cascades_nothing() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (a INT, b INT AS (a) STORED, name VARCHAR(10), INDEX(b))")
        .unwrap();
    session
        .run(
            "CREATE TABLE t2 (a INT, b INT, CONSTRAINT fk FOREIGN KEY (b) REFERENCES t1(b) \
             ON UPDATE CASCADE)",
        )
        .unwrap();
    session
        .run("INSERT INTO t1 (a,name) VALUES (1,'x'),(2,'y')")
        .unwrap();
    session.run("INSERT INTO t2 VALUES (1,1),(2,2)").unwrap();
    // Touching a column the constraint does not reference.
    session.run("UPDATE t1 SET name='z' WHERE a=1").unwrap();
    // Assigning the dependency its own value, which recomputes `b` to the
    // value it already held.
    session.run("UPDATE t1 SET a=1 WHERE a=1").unwrap();
    assert_eq!(
        rows(&mut session, "SELECT * FROM t2 ORDER BY a"),
        vec![
            vec!["1".to_owned(), "1".to_owned()],
            vec!["2".to_owned(), "2".to_owned()],
        ]
    );
    session.run("ADMIN CHECK TABLE t2").unwrap();
}

/// Go `ddl.checkIndexNeededInForeignKey` (1553): the index a constraint
/// relies on may not be dropped out from under it, on either side.
///
/// A TRIPWIRE, not a dead end. Each `Some(1553)` below is a statement TiDB
/// refuses and this tier used to ACCEPT, so if the guard is ever removed --
/// or narrowed to one side -- these flip to `None` and say so by name.
#[test]
fn an_index_a_foreign_key_needs_cannot_be_dropped() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (id INT KEY, b INT, INDEX idx1(b))")
        .unwrap();
    session
        .run(
            "CREATE TABLE t2 (id INT KEY, b INT, INDEX fk(b), \
             CONSTRAINT fk FOREIGN KEY (b) REFERENCES t1(b))",
        )
        .unwrap();
    // The PARENT's index over the referenced columns.
    assert_eq!(
        error_code(&mut session, "ALTER TABLE t1 DROP INDEX idx1"),
        Some(1553)
    );
    // The CHILD's index over the referencing columns.
    assert_eq!(
        error_code(&mut session, "ALTER TABLE t2 DROP INDEX fk"),
        Some(1553)
    );
    // Captured: `foreign_key_checks = 0` does NOT lift this. Go gates the
    // check on the GLOBAL `vardef.EnableForeignKey`, not on the session
    // switch that governs row-level checking, so the refusal stands.
    session.run("SET @@foreign_key_checks=0").unwrap();
    assert_eq!(
        error_code(&mut session, "ALTER TABLE t1 DROP INDEX idx1"),
        Some(1553)
    );
    session.run("SET @@foreign_key_checks=1").unwrap();
}

/// THE CONTROLS for [`an_index_a_foreign_key_needs_cannot_be_dropped`]: a
/// refusal this broad would break every ordinary `DROP INDEX`, so each of
/// these is a statement TiDB ACCEPTS and this tier must keep accepting.
#[test]
fn an_index_no_foreign_key_needs_still_drops() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (id INT KEY, b INT, INDEX idx1(b))")
        .unwrap();
    session
        .run(
            "CREATE TABLE t2 (id INT KEY, b INT, INDEX fk(b), \
             CONSTRAINT fk FOREIGN KEY (b) REFERENCES t1(b))",
        )
        .unwrap();
    // An index over other columns entirely, on a participating table.
    session
        .run("ALTER TABLE t1 ADD INDEX idx_spare(id, b)")
        .unwrap();
    assert_eq!(
        error_code(&mut session, "ALTER TABLE t1 DROP INDEX idx_spare"),
        None
    );
    session
        .run("ALTER TABLE t2 ADD INDEX idx_spare2(id)")
        .unwrap();
    assert_eq!(
        error_code(&mut session, "ALTER TABLE t2 DROP INDEX idx_spare2"),
        None
    );
    // A REDUNDANT index covering the same columns makes the drop legal: the
    // constraint keeps an index, just not this one.
    session.run("ALTER TABLE t1 ADD INDEX idx2(b)").unwrap();
    assert_eq!(error_code(&mut session, "ALTER TABLE t1 DROP INDEX idx1"), None);
    // And once the constraint itself is gone, both indexes go freely.
    // Dropping the child table withdraws the constraint the same way
    // `ALTER TABLE t2 DROP FOREIGN KEY fk` does -- that one is covered by
    // `dropping_a_foreign_key_keeps_the_index_it_relied_on`, which asserts
    // the index it leaves behind.
    session.run("DROP TABLE t2").unwrap();
    assert_eq!(error_code(&mut session, "ALTER TABLE t1 DROP INDEX idx2"), None);
}

/// The clustered-primary-key exemption is PARENT-side only.
///
/// Go returns early when the referenced column IS the row handle
/// (`tbInfo.PKIsHandle && len(cols) == 1`) -- there is no index to keep. The
/// CHILD's own index is a separate object and is still 1553, which is the
/// case a symmetric implementation would get wrong.
#[test]
fn the_clustered_handle_exemption_does_not_reach_the_child_index() {
    let mut session = Session::new();
    session.run("CREATE TABLE t1 (id INT PRIMARY KEY)").unwrap();
    session
        .run(
            "CREATE TABLE t2 (id INT KEY, b INT, INDEX fk(b), \
             CONSTRAINT fk FOREIGN KEY (b) REFERENCES t1(id))",
        )
        .unwrap();
    assert_eq!(
        error_code(&mut session, "ALTER TABLE t2 DROP INDEX fk"),
        Some(1553)
    );
}

/// Go applies the clustered-handle exemption through the CHILD branch too:
/// dropping an explicit secondary cover is legal when the single referencing
/// column is itself the child's integer primary handle.
#[test]
fn the_clustered_handle_exemption_allows_the_child_cover_drop() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE p (id INT PRIMARY KEY, b INT, INDEX idxb (b))")
        .unwrap();
    session
        .run(
            "CREATE TABLE c (a INT, b INT PRIMARY KEY, INDEX idxa (a), INDEX idxb (b), \
             CONSTRAINT fk FOREIGN KEY (b) REFERENCES p(id))",
        )
        .unwrap();
    session.run("ALTER TABLE c DROP INDEX idxb").unwrap();
    let indexes = rows(&mut session, "SHOW INDEX FROM c");
    assert!(indexes.iter().all(|row| row[2] != "idxb"));
    assert!(rows(&mut session, "SHOW CREATE TABLE c")[0][1].contains("CONSTRAINT `fk`"));
}

/// Go's 3733: a constraint may not name a VIRTUAL generated column, on
/// either side. A TRIPWIRE -- both statements were ACCEPTED here.
#[test]
fn a_foreign_key_cannot_name_a_virtual_generated_column() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (a INT, b INT AS (a+1) VIRTUAL, INDEX(b))")
        .unwrap();
    // The REFERENCED column is virtual.
    assert_eq!(
        error_code(
            &mut session,
            "CREATE TABLE t2 (a INT, b INT, CONSTRAINT fk FOREIGN KEY(b) REFERENCES t1(b))"
        ),
        Some(3733)
    );
    session.run("DROP TABLE t1").unwrap();
    session.run("CREATE TABLE t1 (a INT KEY)").unwrap();
    // The REFERENCING column is virtual.
    assert_eq!(
        error_code(
            &mut session,
            "CREATE TABLE t2 (a INT, c INT AS (a+1) VIRTUAL, \
             CONSTRAINT fk FOREIGN KEY(c) REFERENCES t1(a))"
        ),
        Some(3733)
    );
    // Captured: the CHILD-side rule is NOT gated on foreign_key_checks. Go
    // reaches it from `buildFKInfo`, which runs whether or not references are
    // being resolved, so the refusal stands with the switch at 0.
    session.run("SET @@foreign_key_checks=0").unwrap();
    assert_eq!(
        error_code(
            &mut session,
            "CREATE TABLE t3 (a INT, c INT AS (a+1) VIRTUAL, \
             CONSTRAINT fk FOREIGN KEY(c) REFERENCES t1(a))"
        ),
        Some(3733)
    );
    session.run("SET @@foreign_key_checks=1").unwrap();
}

/// Go's 3104: a STORED generated column may carry a constraint, but not
/// under an action that would WRITE it. A TRIPWIRE -- all three were
/// ACCEPTED here.
#[test]
fn a_referential_action_may_not_write_a_generated_column() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (a INT, b INT AS (a) STORED, INDEX(b))")
        .unwrap();
    for action in [
        "ON UPDATE CASCADE",
        "ON UPDATE SET NULL",
        "ON DELETE SET NULL",
    ] {
        assert_eq!(
            error_code(
                &mut session,
                &format!(
                    "CREATE TABLE t2 (a INT, b INT AS (a) STORED, \
                     CONSTRAINT fk FOREIGN KEY(b) REFERENCES t1(b) {action})"
                )
            ),
            Some(3104),
            "{action} on a stored generated referencing column"
        );
    }
}

/// THE CONTROLS for the two refusals above. Each is a statement TiDB
/// ACCEPTS, and each is one a slightly-too-broad rule would break: a
/// generated column near a constraint is not itself an error, and the 3104
/// rule turns on WHICH action, not on the column being generated.
#[test]
fn a_generated_column_near_a_foreign_key_is_not_itself_an_error() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (a INT, b INT AS (a) STORED, INDEX(b))")
        .unwrap();
    // A STORED referenced column, under the very actions 3733 would refuse
    // if the column were virtual.
    session
        .run(
            "CREATE TABLE t2 (a INT, b INT, CONSTRAINT fk FOREIGN KEY(b) REFERENCES t1(b) \
             ON DELETE CASCADE ON UPDATE CASCADE)",
        )
        .unwrap();
    session.run("DROP TABLE t2").unwrap();
    // ON DELETE CASCADE on a STORED referencing column: it removes the row
    // rather than writing the computed column, so it is not 3104.
    session
        .run(
            "CREATE TABLE t2 (a INT, b INT AS (a) STORED, \
             CONSTRAINT fk FOREIGN KEY(b) REFERENCES t1(b) ON DELETE CASCADE)",
        )
        .unwrap();
    session.run("DROP TABLE t2").unwrap();
    // A STORED referencing column with no action at all.
    session
        .run(
            "CREATE TABLE t2 (a INT, b INT AS (a) STORED, \
             CONSTRAINT fk FOREIGN KEY(b) REFERENCES t1(b))",
        )
        .unwrap();
    session.run("DROP TABLE t2").unwrap();
    // ON UPDATE CASCADE on an ORDINARY referencing column.
    session
        .run(
            "CREATE TABLE t2 (a INT, b INT, \
             CONSTRAINT fk FOREIGN KEY(b) REFERENCES t1(b) ON UPDATE CASCADE)",
        )
        .unwrap();
    session.run("DROP TABLE t2").unwrap();
    // A VIRTUAL column the constraint does not name, on either side.
    session.run("DROP TABLE t1").unwrap();
    session
        .run("CREATE TABLE t1 (a INT KEY, z INT AS (a+1) VIRTUAL)")
        .unwrap();
    session
        .run("CREATE TABLE t2 (a INT, b INT, CONSTRAINT fk FOREIGN KEY(b) REFERENCES t1(a))")
        .unwrap();
}

/// A parent `t1(id, a)` holding `(1,1)` and a child referencing `t1(a)`,
/// with `action` spliced in. Built with REPLACE throughout, the way Go's
/// `executor/foreign_key` script does.
fn replace_pair(action: &str) -> Session {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (id INT KEY, a INT, INDEX (a))")
        .unwrap();
    session
        .run(&format!(
            "CREATE TABLE t2 (id INT KEY, a INT, INDEX (a), \
             CONSTRAINT fk_1 FOREIGN KEY (a) REFERENCES t1(a) {action})"
        ))
        .unwrap();
    session.run("REPLACE INTO t1 VALUES (1, 1)").unwrap();
    session.run("REPLACE INTO t2 VALUES (1, 1)").unwrap();
    session
}

/// Go `InsertValues.removeRow` -> `onRemoveRowForFK`: the row a REPLACE
/// displaces is a PARENT-side withdrawal, and a dependent that restricts
/// fails the statement with 1451.
///
/// A TRIPWIRE: this REPLACE was ACCEPTED here, and silently orphaned the
/// child row.
#[test]
fn a_replace_that_displaces_a_referenced_parent_row_is_refused() {
    let mut session = replace_pair("");
    assert_eq!(
        error_code(&mut session, "REPLACE INTO t1 VALUES (1, 2)"),
        Some(1451)
    );
    // Refused means UNTOUCHED, not half-applied: the parent still holds the
    // referenced value and the child still points at it.
    assert_eq!(
        rows(&mut session, "SELECT id, a FROM t1"),
        vec![vec!["1", "1"]]
    );
    assert_eq!(
        rows(&mut session, "SELECT id, a FROM t2"),
        vec![vec!["1", "1"]]
    );
}

/// THE CONTROLS. Only a REPLACE that actually WITHDRAWS a referenced value
/// may be refused; the check runs on the displaced row, not on the fact that
/// the statement is a REPLACE against a referenced table.
#[test]
fn a_replace_that_withdraws_nothing_is_still_accepted() {
    let mut session = replace_pair("");
    // The identical row: nothing is deleted, so nothing is withdrawn.
    assert_eq!(error_code(&mut session, "REPLACE INTO t1 VALUES (1, 1)"), None);
    // A row that collides with nothing at all.
    assert_eq!(error_code(&mut session, "REPLACE INTO t1 VALUES (3, 3)"), None);
    // The CHILD side of a REPLACE is unaffected, and keeps its own 1452.
    assert_eq!(
        error_code(&mut session, "REPLACE INTO t2 VALUES (1, 9)"),
        Some(1452)
    );
    assert_eq!(error_code(&mut session, "REPLACE INTO t2 VALUES (1, 3)"), None);
    assert_eq!(
        rows(&mut session, "SELECT id, a FROM t1 ORDER BY id"),
        vec![vec!["1", "1"], vec!["3", "3"]]
    );
    // And `foreign_key_checks = 0` lifts the refusal, as it does for DELETE.
    session.run("SET @@foreign_key_checks=0").unwrap();
    assert_eq!(error_code(&mut session, "REPLACE INTO t1 VALUES (1, 2)"), None);
}

/// The same withdrawal under an action that FOLLOWS it: a REPLACE on the
/// parent cascades and set-nulls exactly as a DELETE does, which is what
/// proves the new call reached the shared referential operators rather than
/// a restrict-only shortcut.
#[test]
fn a_replace_on_the_parent_side_cascades_and_sets_null() {
    let mut session = replace_pair("ON DELETE CASCADE");
    session.run("REPLACE INTO t2 (id) VALUES (2)").unwrap();
    session.run("REPLACE INTO t1 VALUES (1, 2)").unwrap();
    assert_eq!(
        rows(&mut session, "SELECT id, a FROM t1"),
        vec![vec!["1", "2"]]
    );
    // The row that referenced the withdrawn `1` is gone; the NULL one, which
    // MATCH SIMPLE never checked, stays.
    assert_eq!(
        rows(&mut session, "SELECT id, a FROM t2"),
        vec![vec!["2", "NULL"]]
    );

    let mut session = replace_pair("ON DELETE SET NULL");
    session.run("REPLACE INTO t1 VALUES (1, 2)").unwrap();
    assert_eq!(
        rows(&mut session, "SELECT id, a FROM t1"),
        vec![vec!["1", "2"]]
    );
    assert_eq!(
        rows(&mut session, "SELECT id, a FROM t2"),
        vec![vec!["1", "NULL"]]
    );
}

/// The `SHOW CREATE TABLE` text, which is how these tests assert what an
/// ALTER left behind: the constraint and the index it relies on are separate
/// lines and outlive each other independently.
fn show_create(session: &mut Session, table: &str) -> String {
    rows(session, &format!("SHOW CREATE TABLE {table}"))
        .pop()
        .and_then(|mut row| row.pop())
        .unwrap_or_default()
}

/// A parent holding `(1)` and `(2)`, and a restricting child that references
/// `(1)`, both already written.
fn swappable() -> Session {
    let mut session = Session::new();
    session.run("CREATE TABLE p (id INT PRIMARY KEY)").unwrap();
    session
        .run("CREATE TABLE c (id INT, pid INT, FOREIGN KEY (pid) REFERENCES p(id))")
        .unwrap();
    session.run("INSERT INTO p VALUES (1), (2)").unwrap();
    session.run("INSERT INTO c VALUES (10, 1)").unwrap();
    session
}

/// The statement this whole path exists for: a script that swaps a
/// constraint's referential action mid-run.
///
/// Before the swap the parent delete is 1451; after it the same delete
/// cascades. Nothing about the CHECKING changed -- the table simply holds a
/// different constraint, which is the thing that used to be impossible.
#[test]
fn dropping_a_constraint_and_adding_another_swaps_the_referential_action() {
    // With the constraint merely DROPPED the delete is allowed and the child
    // row is left dangling: the control that separates "the DROP worked" from
    // "the ADD replaced it".
    let mut without = swappable();
    without.run("ALTER TABLE c DROP FOREIGN KEY fk_1").unwrap();
    assert_eq!(error_code(&mut without, "DELETE FROM p WHERE id = 1"), None);
    assert_eq!(rows(&mut without, "SELECT * FROM c"), vec![vec!["10", "1"]]);

    let mut session = swappable();
    assert_eq!(error_code(&mut session, "DELETE FROM p WHERE id = 1"), Some(1451));
    session.run("ALTER TABLE c DROP FOREIGN KEY fk_1").unwrap();
    session
        .run(
            "ALTER TABLE c ADD CONSTRAINT fk_1 FOREIGN KEY (pid) \
             REFERENCES p(id) ON DELETE CASCADE",
        )
        .unwrap();
    assert_eq!(error_code(&mut session, "DELETE FROM p WHERE id = 1"), None);
    assert!(rows(&mut session, "SELECT * FROM c").is_empty());
}

/// Go `checkForeignKeyConstrain`: an `ADD FOREIGN KEY` reads the rows the
/// table already holds and refuses a constraint they do not satisfy.
///
/// The accepting controls are the point: the SAME statement over rows that DO
/// satisfy it succeeds, and a row whose referencing column is NULL is not
/// checked at all (MATCH SIMPLE). An implementation that skipped the check
/// entirely would still pass every other test in this file.
#[test]
fn adding_a_foreign_key_checks_the_rows_the_table_already_holds() {
    let orphaned = |pid: &str| {
        let mut session = Session::new();
        session.run("CREATE TABLE p (id INT PRIMARY KEY)").unwrap();
        session.run("INSERT INTO p VALUES (1)").unwrap();
        session.run("CREATE TABLE c (id INT, pid INT)").unwrap();
        session
            .run(&format!("INSERT INTO c VALUES (10, {pid})"))
            .unwrap();
        session
    };
    let mut session = orphaned("99");
    assert_eq!(
        error_code(
            &mut session,
            "ALTER TABLE c ADD FOREIGN KEY (pid) REFERENCES p(id)"
        ),
        Some(1452)
    );
    for present in ["1", "NULL"] {
        let mut session = orphaned(present);
        assert_eq!(
            error_code(
                &mut session,
                "ALTER TABLE c ADD FOREIGN KEY (pid) REFERENCES p(id)"
            ),
            None,
            "{present}"
        );
    }
}

/// `foreign_key_checks = 0` reaches the ROW check and nothing else.
///
/// Captured: the ADD that is 1452 with the switch on succeeds with it off and
/// leaves the orphan in place, and the constraint it declared is live
/// immediately -- the NEXT row is checked against it. The switch is not
/// retroactive, and it does not weaken the constraint it admitted.
#[test]
fn adding_a_foreign_key_with_the_checks_off_blesses_the_rows_it_did_not_check() {
    let mut session = Session::new();
    session.run("SET @@foreign_key_checks = 0").unwrap();
    session.run("CREATE TABLE p (id INT PRIMARY KEY)").unwrap();
    session.run("CREATE TABLE c (id INT, pid INT)").unwrap();
    session.run("INSERT INTO c VALUES (10, 77)").unwrap();
    session
        .run("ALTER TABLE c ADD FOREIGN KEY (pid) REFERENCES p(id)")
        .unwrap();
    session.run("SET @@foreign_key_checks = 1").unwrap();
    assert_eq!(
        rows(&mut session, "SELECT * FROM c"),
        vec![vec!["10", "77"]]
    );
    assert_eq!(
        error_code(&mut session, "INSERT INTO c VALUES (11, 88)"),
        Some(1452)
    );
}

/// ALTER-side owner validation requires a covering index on the referenced
/// columns and rejects a same-column self-reference, matching Go's 1822/1215
/// checks before metadata is staged.
#[test]
fn alter_add_foreign_key_checks_parent_index_and_self_reference() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE p (id INT PRIMARY KEY, b INT)")
        .unwrap();
    session
        .run("CREATE TABLE c (id INT PRIMARY KEY, b INT, INDEX (b))")
        .unwrap();

    let error = session
        .run("ALTER TABLE c ADD FOREIGN KEY (b) REFERENCES p(b)")
        .expect_err("the parent b column has no covering index");
    let mysql_error = error.to_mysql_error();
    assert_eq!(mysql_error.code, 1822);
    assert_eq!(
        mysql_error.message,
        "Failed to add the foreign key constraint. Missing index for constraint 'fk_1' in the referenced table 'p'"
    );
    assert!(rows(&mut session, "SHOW CREATE TABLE c")[0][1]
        .find("CONSTRAINT")
        .is_none());

    session.run("ALTER TABLE p ADD INDEX (b)").unwrap();
    session
        .run("ALTER TABLE c ADD FOREIGN KEY (b) REFERENCES p(b)")
        .unwrap();
    let error = session
        .run("ALTER TABLE c ADD FOREIGN KEY (b) REFERENCES c(b)")
        .expect_err("same-column self-reference is unsupported");
    let mysql_error = error.to_mysql_error();
    assert_eq!(mysql_error.code, 1215);
    assert_eq!(mysql_error.message, "Cannot add foreign key constraint");
}

/// Go `checkFKDupName` (1826), and Go `ErrForeignKeyNotExists`, which is
/// `ErrCantDropFieldOrKey` (1091) with the "check that column/key exists"
/// message rather than a foreign-key-specific code.
#[test]
fn a_constraint_name_is_unique_and_droppable_only_once() {
    let mut session = swappable();
    assert_eq!(
        error_code(
            &mut session,
            "ALTER TABLE c ADD CONSTRAINT fk_1 FOREIGN KEY (pid) REFERENCES p(id)"
        ),
        Some(1826)
    );
    assert_eq!(
        error_code(&mut session, "ALTER TABLE c DROP FOREIGN KEY nope"),
        Some(1091)
    );
    session.run("ALTER TABLE c DROP FOREIGN KEY fk_1").unwrap();
    assert_eq!(
        error_code(&mut session, "ALTER TABLE c DROP FOREIGN KEY fk_1"),
        Some(1091)
    );
}

/// The index and the constraint are separate objects with separate lifetimes.
///
/// A DROP takes the constraint and leaves the index, so re-adding a
/// constraint over the same columns finds one already covering them and adds
/// no second key. Captured, including the name the unnamed constraint takes:
/// the id the first one consumed is not given back.
#[test]
fn dropping_a_foreign_key_keeps_the_index_it_relied_on() {
    let mut session = swappable();
    session.run("ALTER TABLE c DROP FOREIGN KEY fk_1").unwrap();
    let dropped = show_create(&mut session, "c");
    assert!(dropped.contains("KEY `fk_1` (`pid`)"), "{dropped}");
    assert!(!dropped.contains("CONSTRAINT"), "{dropped}");

    session
        .run("ALTER TABLE c ADD FOREIGN KEY (pid) REFERENCES p(id)")
        .unwrap();
    let readded = show_create(&mut session, "c");
    assert!(
        readded.contains("CONSTRAINT `fk_2` FOREIGN KEY (`pid`) REFERENCES `p` (`id`)"),
        "{readded}"
    );
    // One key, not two: the index the dropped constraint left behind covers
    // the new one.
    assert_eq!(readded.matches("KEY `fk").count(), 1, "{readded}");
}

/// A rejected `ADD FOREIGN KEY` leaves no constraint and no index -- Go rolls
/// the staged pair back -- but it does CONSUME the constraint id, so the next
/// unnamed constraint is `fk_2`.
#[test]
fn a_rejected_add_leaves_nothing_behind_but_still_consumes_its_name() {
    let mut session = Session::new();
    session.run("CREATE TABLE p (id INT PRIMARY KEY)").unwrap();
    session.run("CREATE TABLE c (id INT, pid INT)").unwrap();
    session.run("INSERT INTO c VALUES (10, 99)").unwrap();
    assert_eq!(
        error_code(
            &mut session,
            "ALTER TABLE c ADD FOREIGN KEY (pid) REFERENCES p(id)"
        ),
        Some(1452)
    );
    let rejected = show_create(&mut session, "c");
    assert!(!rejected.contains("CONSTRAINT"), "{rejected}");
    assert!(!rejected.contains("KEY `fk_1`"), "{rejected}");

    session.run("DELETE FROM c").unwrap();
    session
        .run("ALTER TABLE c ADD FOREIGN KEY (pid) REFERENCES p(id)")
        .unwrap();
    let accepted = show_create(&mut session, "c");
    assert!(accepted.contains("CONSTRAINT `fk_2`"), "{accepted}");
    assert!(accepted.contains("KEY `fk_2` (`pid`)"), "{accepted}");
}

/// The generated-column rules are the CREATE path's, reached from ALTER: one
/// `build_foreign_key` serves both, so 3733 and 3104 fire identically here.
///
/// The accepting control is `ON DELETE CASCADE` on a STORED column, which
/// removes the row rather than writing the computed value.
#[test]
fn the_generated_column_rules_fire_from_the_alter_path_too() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (a INT, b INT, INDEX idx1 (b))")
        .unwrap();
    session
        .run("CREATE TABLE virt (a INT, c INT AS (a+1) VIRTUAL, INDEX idx3 (c))")
        .unwrap();
    assert_eq!(
        error_code(
            &mut session,
            "ALTER TABLE virt ADD CONSTRAINT fk FOREIGN KEY (c) REFERENCES t1(b)"
        ),
        Some(3733)
    );

    session
        .run("CREATE TABLE store (a INT, b INT AS (a) STORED, INDEX idx2 (b))")
        .unwrap();
    for action in ["ON UPDATE CASCADE", "ON DELETE SET NULL"] {
        assert_eq!(
            error_code(
                &mut session,
                &format!(
                    "ALTER TABLE store ADD CONSTRAINT fk FOREIGN KEY (b) \
                     REFERENCES t1(b) {action}"
                )
            ),
            Some(3104),
            "{action}"
        );
    }
    assert_eq!(
        error_code(
            &mut session,
            "ALTER TABLE store ADD CONSTRAINT fk FOREIGN KEY (b) \
             REFERENCES t1(b) ON DELETE CASCADE"
        ),
        None
    );
}

/// The error MESSAGE a statement fails with, or `None` when it succeeded.
/// The foreign-key MODIFY refusals below are distinguished by their arguments
/// as much as by their code, so the text is what is pinned.
fn message(session: &mut Session, sql: &str) -> Option<String> {
    match session.run(sql) {
        Ok(_) => None,
        Err(error) => Some(error.to_mysql_error().message),
    }
}

/// The recording's own cross-schema pair
/// (`executor/foreign_key.test` -> `TestForeignKeyOtherSchema`).
fn cross_schema_pair() -> Session {
    let mut session = Session::new();
    session.run("CREATE DATABASE d2").unwrap();
    session
        .run("CREATE TABLE d2.users (id INT NOT NULL PRIMARY KEY AUTO_INCREMENT, doc JSON)")
        .unwrap();
    session
        .run(
            "CREATE TABLE orders (id INT NOT NULL PRIMARY KEY AUTO_INCREMENT, \
             user_id INT NOT NULL, doc JSON, \
             FOREIGN KEY fk_user_id (user_id) REFERENCES d2.users(id))",
        )
        .unwrap();
    session
}

/// Go `pkg/executor/show.go`: `REFERENCES` carries the referenced SCHEMA only
/// when it differs from the schema of the table being printed.
///
/// Captured from real TiDB (`gorun`, the same statements as
/// `TestForeignKeyOtherSchema`): the cross-schema constraint prints
/// ``REFERENCES `d2`.`users` ``. Printing it unqualified was a `SHOW CREATE
/// TABLE` output that named a DIFFERENT table than the one it came from --
/// the last divergence in `executor/foreign_key`.
#[test]
fn show_create_table_qualifies_a_cross_schema_reference() {
    let mut session = cross_schema_pair();
    let text = &rows(&mut session, "SHOW CREATE TABLE orders")[0][1];
    assert!(
        text.contains(
            "CONSTRAINT `fk_user_id` FOREIGN KEY (`user_id`) REFERENCES `d2`.`users` (`id`)"
        ),
        "{text}"
    );
    // THE CONTROL: a same-schema constraint stays unqualified, which is the
    // half of Go's condition a blanket qualification would have broken.
    session
        .run("CREATE TABLE local_parent (id INT NOT NULL PRIMARY KEY)")
        .unwrap();
    session
        .run("CREATE TABLE local_child (pid INT, FOREIGN KEY fk_local (pid) REFERENCES local_parent(id))")
        .unwrap();
    let text = &rows(&mut session, "SHOW CREATE TABLE local_child")[0][1];
    assert!(text.contains("REFERENCES `local_parent` (`id`)"), "{text}");
}

/// Go `ddl.checkModifyColumnWithForeignKeyConstraint`'s EARLY RETURN: when
/// type, `Flen` and `Decimal` are all unchanged the constraint is not
/// consulted at all, so a pure NULLABILITY change goes through.
///
/// Captured: `alter table orders modify user_id int null` succeeds and
/// `SHOW CREATE TABLE` then prints `` `user_id` int DEFAULT NULL ``. This
/// statement is in the recording; this tier used to refuse it with a blanket
/// 1105 over every column change on a constrained table.
#[test]
fn a_nullability_only_modify_of_a_constrained_column_is_accepted() {
    let mut session = cross_schema_pair();
    assert_eq!(
        error_code(&mut session, "ALTER TABLE orders MODIFY user_id INT NULL"),
        None
    );
    let text = &rows(&mut session, "SHOW CREATE TABLE orders")[0][1];
    assert!(text.contains("`user_id` int DEFAULT NULL"), "{text}");
}

/// Go `isAcceptableForeignKeyColumnChange`'s integer arm: an integer's `Flen`
/// is a DISPLAY WIDTH and bounds nothing, so every integer width move is
/// accepted while the type itself holds still.
#[test]
fn an_integer_width_change_on_a_constrained_column_is_accepted() {
    let mut session = cross_schema_pair();
    assert_eq!(
        error_code(&mut session, "ALTER TABLE orders MODIFY user_id INT(5)"),
        None
    );
}

/// Go `dbterror.ErrFKIncompatibleColumns` (3780): a `MODIFY` that moves a
/// constrained column onto a type the OTHER side does not share.
///
/// Both directions, and the message's argument ORDER differs between them --
/// the declared side names this table's own column first, the referred side
/// names the CHILD's. Captured verbatim from `gorun`.
#[test]
fn a_type_change_that_breaks_a_constraint_is_3780() {
    let mut session = cross_schema_pair();
    assert_eq!(
        message(&mut session, "ALTER TABLE orders MODIFY user_id BIGINT").as_deref(),
        Some(
            "Referencing column 'user_id' and referenced column 'id' in foreign key \
             constraint 'fk_user_id' are incompatible."
        )
    );
    assert_eq!(
        error_code(
            &mut session,
            "ALTER TABLE orders MODIFY user_id VARCHAR(10)"
        ),
        Some(3780)
    );
    // The PARENT side asks the same question of every child that refers to
    // it, and reports the CHILD's column as the referencing one.
    assert_eq!(
        message(&mut session, "ALTER TABLE d2.users MODIFY id BIGINT").as_deref(),
        Some(
            "Referencing column 'user_id' and referenced column 'id' in foreign key \
             constraint 'fk_user_id' are incompatible."
        )
    );
}

/// Go `updateFKInfoWhenModifyColumn` +
/// `adjustForeignKeyChildTableInfoAfterModifyColumn`: a `CHANGE COLUMN` that
/// RENAMES carries the constraint onto the new name, on this table and on
/// every child of it.
///
/// Captured: after `alter table orders change user_id uid int`, TiDB prints
/// `` FOREIGN KEY (`uid`) `` and the parent-side refusal below names `uid`,
/// which is the proof the CHILD's `ref_cols` were rewritten too -- a rewrite
/// that only touched this table would still report the old name there.
#[test]
fn a_change_column_rename_carries_the_constraint_to_the_new_name() {
    let mut session = cross_schema_pair();
    assert_eq!(
        error_code(&mut session, "ALTER TABLE orders CHANGE user_id uid INT"),
        None
    );
    let text = &rows(&mut session, "SHOW CREATE TABLE orders")[0][1];
    assert!(
        text.contains("FOREIGN KEY (`uid`) REFERENCES `d2`.`users` (`id`)"),
        "{text}"
    );
    assert_eq!(
        message(&mut session, "ALTER TABLE d2.users MODIFY id BIGINT").as_deref(),
        Some(
            "Referencing column 'uid' and referenced column 'id' in foreign key \
             constraint 'fk_user_id' are incompatible."
        )
    );
    // The constraint still WORKS over the renamed column, which is the point
    // of rewriting rather than refusing.
    session
        .run("INSERT INTO d2.users VALUES (1, NULL)")
        .unwrap();
    assert_eq!(
        error_code(&mut session, "INSERT INTO orders VALUES (1, 1, NULL)"),
        None
    );
    assert_eq!(
        error_code(&mut session, "INSERT INTO orders VALUES (2, 99, NULL)"),
        Some(1452)
    );
}

/// Go `dbterror.ErrForeignKeyColumnCannotChange` (1832) and
/// `ErrForeignKeyColumnCannotChangeChild` (1833): the type still agrees, but
/// the WIDTH move is not one `isAcceptableForeignKeyColumnChange` allows.
///
/// The child-side spelling names the child as `schema.table`, LOWERCASED,
/// which is Go's `referredFK.ChildSchema.L + "." + referredFK.ChildTable.L`.
/// Both captured verbatim.
#[test]
fn a_narrowing_width_change_on_a_constrained_column_is_1832() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE p (a VARCHAR(20) NOT NULL PRIMARY KEY, z INT)")
        .unwrap();
    session
        .run("CREATE TABLE c (b VARCHAR(20), z INT, FOREIGN KEY fk (b) REFERENCES p(a))")
        .unwrap();
    assert_eq!(
        message(&mut session, "ALTER TABLE c MODIFY b VARCHAR(10)").as_deref(),
        Some("Cannot change column 'b': used in a foreign key constraint 'fk'")
    );
    // THE CONTROL: WIDENING a non-integer column is accepted, so the refusal
    // is about the direction rather than about the column being constrained.
    assert_eq!(
        error_code(&mut session, "ALTER TABLE c MODIFY b VARCHAR(30)"),
        None
    );
    assert_eq!(
        message(&mut session, "ALTER TABLE p MODIFY a VARCHAR(10)").as_deref(),
        Some("Cannot change column 'a': used in a foreign key constraint 'fk' of table 'test.c'")
    );
}

/// The decimal arm of `isAcceptableForeignKeyColumnChange`, which is the one
/// place a WIDENING change is still refused: precision and scale are both
/// part of the stored key, so Go refuses any move of either.
///
/// Captured: `decimal(10,2)` -> `decimal(12,2)` is 1832 even though it is
/// strictly wider, and so is `decimal(10,3)`.
#[test]
fn any_decimal_precision_or_scale_move_on_a_constrained_column_is_1832() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE pd (a DECIMAL(10,2) NOT NULL PRIMARY KEY, z INT)")
        .unwrap();
    session
        .run("CREATE TABLE cd (b DECIMAL(10,2), z INT, FOREIGN KEY fk (b) REFERENCES pd(a))")
        .unwrap();
    assert_eq!(
        error_code(&mut session, "ALTER TABLE cd MODIFY b DECIMAL(12,2)"),
        Some(1832)
    );
    assert_eq!(
        error_code(&mut session, "ALTER TABLE cd MODIFY b DECIMAL(10,3)"),
        Some(1832)
    );
    // THE CONTROL: the identical type is the early return, not the decimal
    // arm, so it is still accepted.
    assert_eq!(
        error_code(
            &mut session,
            "ALTER TABLE cd MODIFY b DECIMAL(10,2) NOT NULL"
        ),
        None
    );
}

/// Go's `AddColumn` asks NOTHING about foreign keys, and neither does this
/// tier any more: the constraint resolves its column names at every use, so
/// an added column that shifts the offsets changes nothing about it.
#[test]
fn adding_a_column_to_a_constrained_table_is_accepted() {
    let mut session = cross_schema_pair();
    assert_eq!(
        error_code(&mut session, "ALTER TABLE orders ADD COLUMN extra INT"),
        None
    );
    assert_eq!(
        error_code(
            &mut session,
            "ALTER TABLE orders ADD COLUMN first_col INT FIRST"
        ),
        None
    );
    session
        .run("INSERT INTO d2.users VALUES (1, NULL)")
        .unwrap();
    assert_eq!(
        error_code(
            &mut session,
            "INSERT INTO orders (id, user_id) VALUES (1, 99)"
        ),
        Some(1452)
    );
    assert_eq!(
        error_code(
            &mut session,
            "INSERT INTO orders (id, user_id) VALUES (1, 1)"
        ),
        None
    );
}
/// Go `checkDropColumnWithForeignKeyConstraint`: a column a foreign key of
/// the table is declared over is `[ddl:1828]`, one another table's key refers
/// to is `[ddl:1829]` naming the child, and every other column drops freely.
#[test]
fn drop_column_is_refused_only_for_the_columns_a_constraint_needs() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE p (a VARCHAR(20) NOT NULL PRIMARY KEY, k INT UNIQUE, z INT)")
        .unwrap();
    session
        .run("CREATE TABLE c (b INT, z INT, FOREIGN KEY fk (b) REFERENCES p(k))")
        .unwrap();
    assert_eq!(
        error_code(&mut session, "ALTER TABLE c DROP COLUMN b"),
        Some(1828)
    );
    assert_eq!(
        error_code(&mut session, "ALTER TABLE p DROP COLUMN k"),
        Some(1829)
    );
    assert_eq!(error_code(&mut session, "ALTER TABLE c DROP COLUMN z"), None);
    assert_eq!(error_code(&mut session, "ALTER TABLE p DROP COLUMN z"), None);
}

/// The OTHER half of the rename rewrite, and the one a child-side-only test
/// cannot reach: renaming the PARENT's referenced column must rewrite every
/// CHILD's `ref_cols`, because that is where the parent's column name is
/// stored (Go `adjustForeignKeyChildTableInfoAfterModifyColumn`).
///
/// Captured: after `alter table p change id pk int`, the child prints
/// ``REFERENCES `p` (`pk`)`` and its 1452 quotes the constraint with `pk`.
/// The first version of the test above did NOT kill a mutation that skipped
/// this loop, because it renamed the child's own column; this one does.
#[test]
fn a_parent_column_rename_carries_every_childs_reference_to_the_new_name() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE p (id INT PRIMARY KEY, z INT)")
        .unwrap();
    session
        .run("CREATE TABLE c (cid INT, pid INT, FOREIGN KEY fk (pid) REFERENCES p(id))")
        .unwrap();
    assert_eq!(error_code(&mut session, "ALTER TABLE p CHANGE id pk INT"), None);
    let text = &rows(&mut session, "SHOW CREATE TABLE c")[0][1];
    assert!(text.contains("REFERENCES `p` (`pk`)"), "{text}");
    session.run("INSERT INTO p VALUES (1, 1)").unwrap();
    assert_eq!(error_code(&mut session, "INSERT INTO c VALUES (10, 1)"), None);
    assert_eq!(
        message(&mut session, "INSERT INTO c VALUES (11, 99)").as_deref(),
        Some(
            "Cannot add or update a child row: a foreign key constraint fails \
             (`test`.`c`, CONSTRAINT `fk` FOREIGN KEY (`pid`) REFERENCES `p` (`pk`))"
        )
    );
}

/// `FKInfo` is the single metadata authority for all three foreign-key
/// information-schema tables and for `SHOW CREATE TABLE` action spelling.
#[test]
fn foreign_key_catalog_rows_preserve_constraint_metadata() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE parent (id INT PRIMARY KEY)")
        .unwrap();
    session
        .run(
            "CREATE TABLE child (id INT PRIMARY KEY, parent_id INT, parent2_id INT, \
             CONSTRAINT fk_default FOREIGN KEY (parent_id) REFERENCES parent(id), \
             CONSTRAINT fk_rules FOREIGN KEY (parent2_id) REFERENCES parent(id) \
             ON DELETE RESTRICT ON UPDATE NO ACTION)",
        )
        .unwrap();

    assert_eq!(
        rows(
            &mut session,
            "SELECT constraint_name, constraint_type \
             FROM information_schema.table_constraints \
             WHERE constraint_schema = 'test' AND table_name = 'child' \
             ORDER BY constraint_name",
        ),
        vec![
            vec!["PRIMARY".to_owned(), "PRIMARY KEY".to_owned()],
            vec!["fk_default".to_owned(), "FOREIGN KEY".to_owned()],
            vec!["fk_rules".to_owned(), "FOREIGN KEY".to_owned()],
        ]
    );
    assert_eq!(
        rows(
            &mut session,
            "SELECT constraint_name, column_name, ordinal_position, \
                    position_in_unique_constraint, referenced_table_schema, \
                    referenced_table_name, referenced_column_name \
             FROM information_schema.key_column_usage \
             WHERE table_schema = 'test' AND table_name = 'child' \
               AND constraint_name LIKE 'fk_%' ORDER BY constraint_name",
        ),
        vec![
            vec!["fk_default", "parent_id", "1", "1", "test", "parent", "id"]
                .into_iter()
                .map(str::to_owned)
                .collect::<Vec<_>>(),
            vec!["fk_rules", "parent2_id", "1", "1", "test", "parent", "id"]
                .into_iter()
                .map(str::to_owned)
                .collect::<Vec<_>>(),
        ]
    );
    assert_eq!(
        rows(
            &mut session,
            "SELECT constraint_name, unique_constraint_schema, \
                    unique_constraint_name, match_option, update_rule, delete_rule, \
                    table_name, referenced_table_name \
             FROM information_schema.referential_constraints \
             WHERE constraint_schema = 'test' AND table_name = 'child' \
             ORDER BY constraint_name",
        ),
        vec![
            vec![
                "fk_default",
                "test",
                "PRIMARY",
                "NONE",
                "NO ACTION",
                "NO ACTION",
                "child",
                "parent",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect::<Vec<_>>(),
            vec![
                "fk_rules",
                "test",
                "PRIMARY",
                "NONE",
                "NO ACTION",
                "RESTRICT",
                "child",
                "parent",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect::<Vec<_>>(),
        ]
    );
    let create = &rows(&mut session, "SHOW CREATE TABLE child")[0][1];
    assert!(
        create.contains("ON DELETE RESTRICT ON UPDATE NO ACTION"),
        "{create}"
    );
}

// Go's ExecStmt handles non-IGNORE checks against the final statement buffer.
#[test]
fn dml_trigger_batch_insert_checks_final_self_references() {
    let mut session = Session::new();
    session.run("CREATE TABLE self_fk(id INT PRIMARY KEY,pid INT,FOREIGN KEY(pid) REFERENCES self_fk(id))").unwrap();
    session
        .run("INSERT INTO self_fk VALUES(1,2),(2,NULL)")
        .unwrap();
    assert_eq!(
        rows(&mut session, "SELECT id,pid FROM self_fk ORDER BY id"),
        vec![vec!["1", "2"], vec!["2", "NULL"]]
    );
    assert_eq!(
        error_code(&mut session, "INSERT INTO self_fk VALUES(3,4),(4,99)"),
        Some(1452)
    );
    assert_eq!(
        rows(&mut session, "SELECT count(*) FROM self_fk"),
        vec![vec!["2"]]
    );
    session
        .run("INSERT INTO self_fk VALUES(3,3) ON DUPLICATE KEY UPDATE pid=VALUES(pid)")
        .unwrap();
    assert_eq!(
        rows(&mut session, "SELECT pid FROM self_fk WHERE id=3"),
        vec![vec!["3"]]
    );
}

#[test]
fn dml_trigger_batch_delete_checks_final_multi_target_rows() {
    let mut session = pair("");
    session
        .run("DELETE p,c FROM p JOIN c ON p.id=c.pid")
        .unwrap();
    assert_eq!(rows(&mut session, "SELECT id FROM p"), vec![vec!["2"]]);
    assert!(rows(&mut session, "SELECT * FROM c").is_empty());
    session.run("CREATE TABLE self_fk(id INT PRIMARY KEY,pid INT,FOREIGN KEY(pid) REFERENCES self_fk(id))").unwrap();
    session.run("INSERT INTO self_fk VALUES(1,NULL)").unwrap();
    session.run("INSERT INTO self_fk VALUES(2,1)").unwrap();
    session.run("DELETE FROM self_fk").unwrap();
    assert!(rows(&mut session, "SELECT * FROM self_fk").is_empty());
}

#[test]
fn dml_trigger_batch_prepared_checks_refresh_after_column_reorder_and_switch() {
    let mut session = pair("ON UPDATE CASCADE ON DELETE CASCADE");
    session
        .run("PREPARE fk_stmt FROM 'UPDATE p SET id=? WHERE id=?'")
        .unwrap();
    session.run("SET @a=3,@b=1").unwrap();
    session.run("EXECUTE fk_stmt USING @a,@b").unwrap();
    assert_eq!(rows(&mut session, "SELECT pid FROM c"), vec![vec!["3"]]);
    session
        .run("ALTER TABLE c ADD COLUMN padding INT DEFAULT 99 FIRST")
        .unwrap();
    session.run("SET @a=4,@b=3").unwrap();
    session.run("EXECUTE fk_stmt USING @a,@b").unwrap();
    assert_eq!(
        rows(&mut session, "SELECT padding,pid FROM c"),
        vec![vec!["99", "4"]]
    );
    session.run("SET foreign_key_checks=0").unwrap();
    session.run("SET @a=5,@b=4").unwrap();
    session.run("EXECUTE fk_stmt USING @a,@b").unwrap();
    assert_eq!(
        rows(&mut session, "SELECT @@last_plan_from_cache"),
        vec![vec!["0"]]
    );
    assert_eq!(rows(&mut session, "SELECT pid FROM c"), vec![vec!["4"]]);
}

#[test]
fn dml_trigger_batch_covering_fk_index_is_executable_and_explained() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE wide_parent(id INT, v INT, KEY covering(id,v))")
        .unwrap();
    session.run("CREATE TABLE wide_child(pid INT, FOREIGN KEY named_fk(pid) REFERENCES wide_parent(id))").unwrap();
    let plan = rows(&mut session, "EXPLAIN INSERT INTO wide_child VALUES(1)");
    assert!(
        plan.iter()
            .flatten()
            .any(|value| value.contains("foreign_key:named_fk, check_exist")),
        "{plan:?}"
    );
    assert!(
        plan.iter()
            .flatten()
            .any(|value| value.contains("index:covering")),
        "{plan:?}"
    );
    assert_eq!(
        error_code(&mut session, "INSERT INTO wide_child VALUES(1)"),
        Some(1452)
    );
    session.run("INSERT INTO wide_parent VALUES(1,7)").unwrap();
    session.run("INSERT INTO wide_child VALUES(1)").unwrap();
    assert_eq!(error_code(&mut session, "DELETE FROM wide_parent"), Some(1451));
}

// This SQL contract includes rollback, owned by Session/ExecStmt.
/// Go `foreign_key_test.go:115::TestForeignKeyOnInsertChildTable` (cases 1–4
/// and the primary-key-handle twins, cases 10/11): orphan child inserts fail
/// 1452 (`ErrNoReferencedRow2`) on every index shape, NULL child keys pass,
/// INSERT … SELECT enforces per row, and a child column falling back to its
/// DEFAULT participates in the check.
#[test]
fn fk_source_foreign_key_on_insert_child_table() {
    let mut session = Session::new();
    session
        .run("create table t_data (id int, a int, b int)")
        .unwrap();
    session
        .run("insert into t_data (id, a, b) values (1, 1, 1), (2, 2, 2)")
        .unwrap();

    // foreignKeyTestCase1 cases 1-4: unique/non-unique indexes over exactly
    // the FK columns and over FK+extra columns. (Cases 5-8 additionally
    // toggle @@tidb_enable_clustered_index, a session variable with no
    // surface here; the PRIMARY KEY FK shape itself is exercised by the
    // case-10 block below.)
    let prepare: [&[&str]; 4] = [
        &[
            "create table t1 (id int, a int, b int, unique index(id), unique index(a, b))",
            "create table t2 (b int, name varchar(10), a int, id int, unique index(id), unique index (a,b), foreign key fk(a, b) references t1(a, b))",
        ],
        &[
            "create table t1 (id int key, a int, b int, unique index(id), unique index(a, b, id))",
            "create table t2 (b int, a int, id int key, name varchar(10), unique index (a,b, id), foreign key fk(a, b) references t1(a, b))",
        ],
        &[
            "create table t1 (id int key, a int, b int, unique index(id), index(a, b))",
            "create table t2 (b int, a int, name varchar(10), id int key, index (a, b), foreign key fk(a, b) references t1(a, b))",
        ],
        &[
            "create table t1 (id int key, a int, b int, unique index(id), index(a, b, id))",
            "create table t2 (name varchar(10), b int, a int, id int key, index (a, b, id), foreign key fk(a, b) references t1(a, b))",
        ],
    ];
    for statements in prepare {
        for sql in statements {
            session.run(sql).unwrap();
        }
        session
            .run("insert into t1 (id, a, b) values (1, 1, 1)")
            .unwrap();
        session
            .run("insert into t2 (id, a, b) values (1, 1, 1)")
            .unwrap();
        // NULL FK components pass the check in Go for every non-notNull case.
        session
            .run("insert into t2 (id, a, b) values (2, null, 1)")
            .unwrap();
        session
            .run("insert into t2 (id, a, b) values (3, 1, null)")
            .unwrap();
        session
            .run("insert into t2 (id, a, b) values (4, null, null)")
            .unwrap();
        // Orphans on either component fail 1452.
        assert_eq!(
            error_code(&mut session, "insert into t2 (id, a, b) values (5, 1, 0)"),
            Some(1452)
        );
        assert_eq!(
            error_code(&mut session, "insert into t2 (id, a, b) values (6, 0, 1)"),
            Some(1452)
        );
        assert_eq!(
            error_code(&mut session, "insert into t2 (id, a, b) values (7, 2, 2)"),
            Some(1452)
        );
        // INSERT ... SELECT enforces per source row.
        session.run("delete from t2").expect("delete");
        session
            .run("insert into t2 (id, a, b) select id, a, b from t_data where t_data.id=1")
            .unwrap();
        assert_eq!(
            error_code(
                &mut session,
                "insert into t2 (id, a, b) select id, a, b from t_data where t_data.id=2"
            ),
            Some(1452)
        );
        for name in ["t2", "t1"] {
            session
                .run(&format!("drop table {name}"))
                .unwrap_or_else(|e| panic!("drop {name}: {e:?}"));
        }
    }

    // Case-10: the FK column is covered by the integer handle PK and HAS a
    // default — `insert into t2 (id) values (10)` fills a=0 and fails 1452.
    session
        .run("create table t1 (id int,a int, primary key(id))")
        .unwrap();
    session.run("create table t2 (id int key,a int not null default 0, index (a), foreign key fk(a) references t1(id))").unwrap();
    session.run("insert into t1 values (1, 1)").unwrap();
    session.run("insert into t2 values (1, 1)").unwrap();
    assert_eq!(
        error_code(&mut session, "insert into t2 (id) values (10)"),
        Some(1452)
    );
    assert_eq!(
        error_code(&mut session, "insert into t2 values (3, 2)"),
        Some(1452)
    );
    // Go keeps case-10's parent for case-11; only the child is replaced.
    session
        .run("drop table t2")
        .unwrap_or_else(|e| panic!("drop t2: {e:?}"));

    // Case-11: without the default the same insert fills NULL and passes.
    session
        .run("create table t2 (id int key,a int, index (a), foreign key fk(a) references t1(id))")
        .unwrap();
    session.run("insert into t2 values (1, 1)").unwrap();
    session.run("insert into t2 (id) values (10)").unwrap();
    assert_eq!(
        error_code(&mut session, "insert into t2 values (3, 2)"),
        Some(1452)
    );
    assert_eq!(
        rows(&mut session, "select id, a from t2 order by id"),
        vec![vec!["1", "1"], vec!["10", "NULL"]],
    );
}

// This SQL contract includes rollback, owned by Session/ExecStmt.
/// Go `foreign_key_test.go:501::TestForeignKeyOnInsertOnDuplicateParentTableCheck`
/// (notNull primary-key arms + case-10): parent-side ODKU updates that would
/// orphan a referenced key fail 1451 (`ErrRowIsReferenced2`), plain parent
/// updates/deletes of referenced keys fail 1451, and id-repointing ODKU
/// moves rows.
#[test]
fn fk_source_foreign_key_on_insert_on_duplicate_parent_table_check() {
    let mut session = Session::new();
    session
        .run("create table t1 (id int, a int, b int, unique index(id), unique index(a, b))")
        .unwrap();
    session.run("create table t2 (b int, name varchar(10), a int, id int, unique index(id), unique index (a,b), foreign key fk(a, b) references t1(a, b))").unwrap();
    session
        .run("insert into t1 (id, a, b) values (1, 11, 21),(2, 12, 22), (3, 13, 23), (4, 14, 24)")
        .unwrap();
    session
        .run("insert into t2 (id, a, b, name) values (1, 11, 21, 'a')")
        .unwrap();

    // Parent ODKU rewrites that keep the referenced (a, b) succeed, exactly
    // as in Go's two-statement sequence: 12 -> 112 -> 1112, 13 -> 1013.
    session
        .run(
            "insert into t1 (id, a, b) values (2, 12, 22) on duplicate key update a=a+100, b=b+200",
        )
        .unwrap();
    session.run("insert into t1 (id, a, b) values (3, 13, 23), (2, 12, 22) on duplicate key update a=a+1000, b=b+2000").unwrap();
    // Re-pointing the parent's id (the referenced (a, b) stays) succeeds.
    session
        .run("insert into t1 (id, a, b) values (1, 11, 21) on duplicate key update id=11")
        .unwrap();
    assert_eq!(
        rows(&mut session, "select id, a, b from t1 order by id"),
        vec![
            vec!["2", "1112", "2222"],
            vec!["3", "1013", "2023"],
            vec!["4", "14", "24"],
            vec!["11", "11", "21"],
        ],
    );
    assert_eq!(
        rows(&mut session, "select id, a, b, name from t2 order by id"),
        vec![vec!["1", "11", "21", "a"]],
    );

    // Rewriting the referenced (a, b) of a parent row fails 1451 (plain
    // UPDATE form), while retaining the statement rollback owner.
    assert_eq!(
        error_code(&mut session, "update t1 set a=a+10, b=b+20 where id = 11"),
        Some(1451)
    );

    // Parent DELETE of a referenced key fails 1451 (Go's pessimistic arms).
    let error = session
        .run("delete from t1 where id = 11")
        .expect_err("referenced parent row");
    assert_eq!(error.clone().to_mysql_error().code, 1451, "{error:?}");
    assert_eq!(
        error.to_mysql_error().message,
        "Cannot delete or update a parent row: a foreign key constraint fails (`test`.`t2`, CONSTRAINT `fk` FOREIGN KEY (`a`, `b`) REFERENCES `t1` (`a`, `b`))",
    );
}

// This SQL contract includes rollback, owned by Session/ExecStmt.
/// Go `TestForeignKeyOnUpdateParentTableCheck` (:694): changing a referenced
/// parent key is restricted, but changing only an unreferenced column is not.
#[test]
fn fk_source_foreign_key_on_update_parent_table_check() {
    let mut session = Session::new();
    session
        .run("create table p (id int primary key, a int unique, note int)")
        .unwrap();
    session
        .run("create table c (id int primary key, pid int, foreign key fk(pid) references p(a))")
        .unwrap();
    session
        .run("insert into p values (1,11,21),(2,12,22)")
        .unwrap();
    session.run("insert into c values (1,11)").unwrap();

    session
        .run("update p set note=99 where id=1")
        .expect("unreferenced parent columns do not trigger FK action");
    assert_eq!(
        error_code(&mut session, "update p set a=111 where id=1"),
        Some(1451)
    );
    assert_eq!(
        rows(&mut session, "select id,a,note from p order by id"),
        vec![
            vec!["1".to_owned(), "11".to_owned(), "99".to_owned()],
            vec!["2".to_owned(), "12".to_owned(), "22".to_owned()],
        ],
    );
}

// This SQL contract includes rollback, owned by Session/ExecStmt.
/// Go `TestForeignKeyOnDeleteParentTableCheck` (:745): a referenced parent
/// row cannot be deleted under the default restricting action.
#[test]
fn fk_source_foreign_key_on_delete_parent_table_check() {
    let mut session = Session::new();
    session
        .run("create table p (id int primary key, a int unique)")
        .unwrap();
    session
        .run("create table c (id int primary key, pid int, foreign key fk(pid) references p(a))")
        .unwrap();
    session
        .run("insert into p values (1,11),(2,12),(3,13)")
        .unwrap();
    session.run("insert into c values (1,11)").unwrap();

    session
        .run("delete from p where id=2")
        .expect("an unreferenced parent row can be deleted");
    assert_eq!(error_code(&mut session, "delete from p where id=1"), Some(1451));
    assert_eq!(
        rows(&mut session, "select id from p order by id"),
        vec![vec!["1".to_owned()], vec!["3".to_owned()]]
    );
}

/// Go `TestForeignKeyOnUpdateChildTable` (:598): an UPDATE on the child is
/// checked against the parent, while a NULL in any MATCH SIMPLE component is
/// exempt. The same 1452 contract is exercised for composite keys here.
#[test]
fn fk_source_foreign_key_on_update_child_table() {
    let mut session = Session::new();
    session
        .run("create table p (id int primary key, a int, b int, unique key ab(a,b))")
        .unwrap();
    session.run("create table c (id int primary key, a int, b int, name varchar(10), foreign key fk(a,b) references p(a,b))").unwrap();
    session
        .run("insert into p values (1,11,21),(2,12,22),(3,13,23)")
        .unwrap();
    session.run("insert into c values (1,11,21,'a')").unwrap();

    assert_eq!(
        error_code(&mut session, "update c set a=100,b=200 where id=1"),
        Some(1452)
    );
    assert_eq!(
        error_code(&mut session, "update c set a=12,b=23 where id=1"),
        Some(1452)
    );
    session
        .run("update c set a=12,b=22 where id=1")
        .expect("existing composite parent key is accepted");
    session
        .run("update c set a=null,b=22 where id=1")
        .expect("NULL exempts the composite child key");
    session
        .run("update c set b=null where id=1")
        .expect("a second NULL component remains exempt");
    session
        .run("update c set a=13,b=23 where id=1")
        .expect("the child can be restored to an existing parent key");
    assert_eq!(
        rows(&mut session, "select id,a,b,name from c"),
        vec![vec![
            "1".to_owned(),
            "13".to_owned(),
            "23".to_owned(),
            "a".to_owned()
        ]],
    );
}

/// Go `TestForeignKeyOnDeleteCascade` (:807): parent deletion removes direct
/// dependents, including rows found through an ordinary child index.
#[test]
fn fk_source_foreign_key_on_delete_cascade() {
    let mut session = Session::new();
    session.run("create table p (id int primary key)").unwrap();
    session.run("create table c (id int primary key, pid int, index pid_idx(pid), foreign key fk(pid) references p(id) on delete cascade)").unwrap();
    session.run("insert into p values (1),(2),(3)").unwrap();
    session
        .run("insert into c values (10,1),(11,1),(12,2)")
        .unwrap();

    session
        .run("delete from p where id=1")
        .expect("cascade delete");
    assert_eq!(
        rows(&mut session, "select id,pid from c order by id"),
        vec![vec!["12".to_owned(), "2".to_owned()]],
    );
}

/// Go `TestForeignKeyOnDeleteCascade2` (:1017): self-referential cascades
/// recurse through the dependent chain.
#[test]
fn fk_source_foreign_key_on_delete_cascade2() {
    let mut session = Session::new();
    session
        .run("create table t (id int primary key, pid int, index pid_idx(pid))")
        .unwrap();
    session
        .run("alter table t add foreign key fk(pid) references t(id) on delete cascade")
        .expect("add self-referential cascade foreign key");
    session.run("insert into t values (1,null)").unwrap();
    session.run("insert into t values (2,1)").unwrap();
    session.run("insert into t values (3,2)").unwrap();
    session.run("insert into t values (4,3)").unwrap();

    session
        .run("delete from t where id=1")
        .expect("transitive cascade");
    assert!(rows(&mut session, "select id,pid from t").is_empty());
}

/// Go `TestForeignKeyOnDeleteSetNull` (:1276): deleting a parent nulls the
/// child key instead of deleting the child row.
#[test]
fn fk_source_foreign_key_on_delete_set_null() {
    let mut session = Session::new();
    session.run("create table p (id int primary key)").unwrap();
    session.run("create table c (id int primary key, pid int, index pid_idx(pid), foreign key fk(pid) references p(id) on delete set null)").unwrap();
    session.run("insert into p values (1),(2)").unwrap();
    session
        .run("insert into c values (10,1),(11,2),(12,null)")
        .unwrap();

    session.run("delete from p where id=1").expect("set null");
    assert_eq!(
        rows(&mut session, "select id,pid from c order by id"),
        vec![
            vec!["10".to_owned(), "NULL".to_owned()],
            vec!["11".to_owned(), "2".to_owned()],
            vec!["12".to_owned(), "NULL".to_owned()],
        ],
    );
}

/// Go `TestForeignKeyOnDeleteSetNull2` (:1400): the SET NULL action also
/// works for a self-referential table and leaves deeper rows in place.
#[test]
fn fk_source_foreign_key_on_delete_set_null2() {
    let mut session = Session::new();
    session
        .run("create table t (id int primary key, pid int, index pid_idx(pid))")
        .unwrap();
    session
        .run("alter table t add foreign key fk(pid) references t(id) on delete set null")
        .expect("add self-referential set-null foreign key");
    session.run("insert into t values (1,null)").unwrap();
    session.run("insert into t values (2,1)").unwrap();
    session.run("insert into t values (3,2)").unwrap();

    session
        .run("delete from t where id=1")
        .expect("set null chain");
    assert_eq!(
        rows(&mut session, "select id,pid from t order by id"),
        vec![
            vec!["2".to_owned(), "NULL".to_owned()],
            vec!["3".to_owned(), "2".to_owned()],
        ],
    );
}

/// Go `TestForeignKeyOnUpdateCascade` (:1605): an UPDATE of the parent key
/// propagates to the child key, while NULL child keys remain unaffected.
#[test]
fn fk_source_foreign_key_on_update_cascade() {
    let mut session = Session::new();
    session.run("create table p (id int primary key)").unwrap();
    session.run("create table c (id int primary key, pid int, index pid_idx(pid), foreign key fk(pid) references p(id) on update cascade)").unwrap();
    session.run("insert into p values (1),(2)").unwrap();
    session
        .run("insert into c values (10,1),(11,2),(12,null)")
        .unwrap();

    session
        .run("update p set id=10 where id=1")
        .expect("update cascade");
    assert_eq!(
        rows(&mut session, "select id,pid from c order by id"),
        vec![
            vec!["10".to_owned(), "10".to_owned()],
            vec!["11".to_owned(), "2".to_owned()],
            vec!["12".to_owned(), "NULL".to_owned()],
        ],
    );
}

/// Go `TestForeignKeyOnUpdateCascade2` (:1842): a self-referential update
/// cascades through a changed parent id without touching unrelated rows.
#[test]
fn fk_source_foreign_key_on_update_cascade2() {
    let mut session = Session::new();
    session
        .run("create table t (id int primary key, pid int, index pid_idx(pid))")
        .unwrap();
    session
        .run("alter table t add foreign key fk(pid) references t(id) on update cascade")
        .expect("add self-referential update-cascade foreign key");
    session.run("insert into t values (1,null)").unwrap();
    session.run("insert into t values (2,1)").unwrap();
    session.run("insert into t values (3,2)").unwrap();

    session
        .run("update t set id=10 where id=1")
        .expect("self-referential update cascade");
    assert_eq!(
        rows(&mut session, "select id,pid from t order by id"),
        vec![
            vec!["2".to_owned(), "10".to_owned()],
            vec!["3".to_owned(), "2".to_owned()],
            vec!["10".to_owned(), "NULL".to_owned()],
        ],
    );
}

// Go updateRecord checks IGNORE FK candidates before HandleBadNull substitutes
// the zero value; all UPDATE entrypoints must share this ordering.
fn shared_write_ignore_null_before_fk(sql: &str) {
    let mut session = Session::new();
    session.run("CREATE TABLE p (id INT PRIMARY KEY)").unwrap();
    session.run("CREATE TABLE c (id INT PRIMARY KEY, pid INT NOT NULL, FOREIGN KEY(pid) REFERENCES p(id))").unwrap();
    session.run("INSERT INTO p VALUES(1)").unwrap();
    session.run("INSERT INTO c VALUES(10,1)").unwrap();
    session.run(sql).unwrap();
    let warnings = rows(&mut session, "SHOW WARNINGS");
    assert_eq!(
        warnings.iter().map(|w| w[1].as_str()).collect::<Vec<_>>(),
        ["1048"],
        "{sql}: {warnings:?}"
    );
    assert_eq!(
        rows(&mut session, "SELECT id,pid FROM c"),
        vec![vec!["10", "0"]]
    );
}
#[test]
fn shared_write_update_ignore_fk_precedes_null_substitution() {
    shared_write_ignore_null_before_fk("UPDATE IGNORE c SET pid=NULL");
}
#[test]
fn shared_write_joined_ignore_fk_precedes_null_substitution() {
    shared_write_ignore_null_before_fk("UPDATE IGNORE c JOIN p ON c.pid=p.id SET c.pid=NULL");
}
#[test]
fn shared_write_duplicate_ignore_fk_precedes_null_substitution() {
    shared_write_ignore_null_before_fk(
        "INSERT IGNORE INTO c VALUES(10,1) ON DUPLICATE KEY UPDATE pid=NULL",
    );
}

#[test]
fn shared_write_fk_rejection_skips_unrelated_null_warning() {
    let mut session = Session::new();
    session.run("CREATE TABLE p(id INT PRIMARY KEY)").unwrap();
    session.run("CREATE TABLE c(id INT PRIMARY KEY,pid INT,v INT NOT NULL, FOREIGN KEY(pid) REFERENCES p(id))").unwrap();
    session.run("INSERT INTO p VALUES(1)").unwrap();
    session.run("INSERT INTO c VALUES(10,1,5)").unwrap();
    for sql in [
        "UPDATE IGNORE c SET pid=9,v=NULL",
        "UPDATE IGNORE c JOIN p ON c.pid=p.id SET c.pid=9,c.v=NULL",
        "INSERT IGNORE INTO c VALUES(10,1,5) ON DUPLICATE KEY UPDATE pid=9,v=NULL",
    ] {
        session.run(sql).unwrap();
        let warnings = rows(&mut session, "SHOW WARNINGS");
        assert_eq!(
            warnings.iter().map(|w| w[1].as_str()).collect::<Vec<_>>(),
            ["1452"],
            "{sql}: {warnings:?}"
        );
        assert_eq!(
            rows(&mut session, "SELECT * FROM c"),
            vec![vec!["10", "1", "5"]]
        );
    }
}

// The planner refuses what a new key cannot share an ALTER with.
#[test]
fn alter_foreign_key_original_schema_admission() {
    for (sql, expected) in [
        (
            "add column b int, add constraint fk foreign key(b) references ap(id)",
            8200,
        ),
        (
            "rename column a to b, add constraint fk foreign key(b) references ap(id)",
            8200,
        ),
        (
            "add constraint fk foreign key(a) references ap(id), drop foreign key fk",
            1091,
        ),
        (
            "add index fk(id), add constraint fk foreign key(a) references ap(id)",
            8200,
        ),
        (
            "modify column a bigint, add constraint fk foreign key(a) references ap(id)",
            8200,
        ),
    ] {
        let mut session = Session::new();
        session.run("create table ap (id int primary key)").unwrap();
        session.run("create table ac (id int, a int)").unwrap();
        assert_eq!(
            error_code(&mut session, &format!("alter table ac {sql}")),
            Some(expected),
            "{sql}"
        );
    }
}

#[test]
fn alter_foreign_key_admission_precedes_existing_row_checks() {
    let mut session = Session::new();
    session.run("create table ap (id int primary key)").unwrap();
    session.run("create table ac (a int, index ia(a))").unwrap();
    session.run("insert into ac values(42)").unwrap();
    assert_eq!(error_code(&mut session, "alter table ac add constraint fk foreign key(a) references ap(id), drop column missing"), Some(1091));
    session.run("delete from ac").unwrap();
    session
        .run("alter table ac add foreign key(a) references ap(id)")
        .unwrap();
    let ddl = rows(&mut session, "show create table ac");
    assert!(ddl[0][1].contains("CONSTRAINT `fk_1`"), "{ddl:?}");
    assert_eq!(error_code(&mut session, "alter table ac drop foreign key fk_1, add constraint fk_1 foreign key(a) references ap(id)"), Some(1826));
}

#[test]
fn alter_foreign_key_implicit_index_uses_shared_admission() {
    let mut session = Session::new();
    session.run("create table ap (id int primary key)").unwrap();
    session
        .run("create table ac (a int, b int, index fk(b))")
        .unwrap();
    assert_eq!(
        error_code(
            &mut session,
            "alter table ac add constraint fk foreign key(a) references ap(id)"
        ),
        Some(1061)
    );
}

#[test]
fn alter_foreign_key_implicit_indexes_are_prepared_independently() {
    let mut session = Session::new();
    session.run("create table ap (id int primary key)").unwrap();
    session.run("create table ac (a int)").unwrap();
    session.run("alter table ac add foreign key(a) references ap(id), add foreign key(a) references ap(id)").unwrap();
    let ddl = rows(&mut session, "show create table ac");
    for name in ["fk_1", "fk_2"] {
        assert!(
            ddl[0][1].contains(&format!("KEY `{name}` (`a`)")),
            "{ddl:?}"
        );
    }
}

#[test]
fn alter_foreign_key_implicit_index_backfills_existing_rows() {
    let mut session = Session::new();
    session.run("create table ap (id int primary key)").unwrap();
    session.run("create table ac (a int)").unwrap();
    session.run("insert into ap values(7)").unwrap();
    session.run("insert into ac values(7)").unwrap();
    session
        .run("alter table ac add constraint fk foreign key(a) references ap(id)")
        .unwrap();
    assert_eq!(
        rows(&mut session, "select a from ac force index(fk) where a=7"),
        vec![vec!["7"]]
    );
}

// Go FKCheckExec.buildCheckKeyFromFKValue uses table/index encoding, including
// collation keys. FKCascadeExec builds SQL predicates with the same collation.
#[test]
fn fk_access_batch_child_checks_use_collated_keys() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE fp (k VARCHAR(20), n INT, KEY(k,n)) COLLATE=utf8mb4_general_ci")
        .unwrap();
    session.run("CREATE TABLE fc (id INT PRIMARY KEY, k VARCHAR(20), FOREIGN KEY(k) REFERENCES fp(k)) COLLATE=utf8mb4_general_ci").unwrap();
    session
        .run("INSERT INTO fp VALUES ('AbC',1),('abc',2)")
        .unwrap();
    assert_eq!(
        error_code(
            &mut session,
            "INSERT INTO fc VALUES (1,'aBc'),(2,'ABC '),(3,NULL)"
        ),
        None
    );
    assert_eq!(error_code(&mut session, "UPDATE fc SET k='abc' WHERE id=1"), None);
    assert_eq!(
        error_code(&mut session, "INSERT INTO fc VALUES (4,'missing')"),
        Some(1452)
    );
    assert_eq!(
        rows(&mut session, "SELECT COUNT(*) FROM fc"),
        vec![vec!["3"]]
    );
}

#[test]
fn fk_access_batch_restrict_uses_collation_and_statement_writes() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE fp (k VARCHAR(20), UNIQUE KEY(k)) COLLATE=utf8mb4_general_ci")
        .unwrap();
    session.run("CREATE TABLE fc (k VARCHAR(20), FOREIGN KEY(k) REFERENCES fp(k)) COLLATE=utf8mb4_general_ci").unwrap();
    session.run("INSERT INTO fp VALUES ('AbC')").unwrap();
    session.run("SET foreign_key_checks=0").unwrap();
    session.run("INSERT INTO fc VALUES ('abc')").unwrap();
    session.run("SET foreign_key_checks=1").unwrap();
    assert_eq!(error_code(&mut session, "DELETE FROM fp"), Some(1451));
    // Go's updateRowNeedToCheck does not withdraw a collated-equal old key.
    assert_eq!(error_code(&mut session, "UPDATE fp SET k='ABC'"), None);
    session.run("BEGIN").unwrap();
    session.run("DELETE FROM fc").unwrap();
    assert_eq!(error_code(&mut session, "DELETE FROM fp"), None);
    session.run("ROLLBACK").unwrap();
    assert_eq!(rows(&mut session, "SELECT k FROM fc"), vec![vec!["abc"]]);
}

#[test]
fn fk_access_batch_cascades_retain_matching_handles() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE fp (k VARCHAR(20), UNIQUE KEY(k)) COLLATE=utf8mb4_general_ci")
        .unwrap();
    session.run("CREATE TABLE fc (k VARCHAR(20), n INT, KEY(k,n), FOREIGN KEY(k) REFERENCES fp(k) ON UPDATE CASCADE ON DELETE CASCADE) COLLATE=utf8mb4_general_ci").unwrap();
    session
        .run("INSERT INTO fp VALUES ('AbC'),('stay')")
        .unwrap();
    session.run("SET foreign_key_checks=0").unwrap();
    session
        .run("INSERT INTO fc VALUES ('abc',1),('ABC',1),('stay',9)")
        .unwrap();
    session.run("SET foreign_key_checks=1").unwrap();
    session.run("UPDATE fp SET k='next' WHERE k='AbC'").unwrap();
    assert_eq!(
        rows(&mut session, "SELECT k,n FROM fc ORDER BY k,n"),
        vec![vec!["next", "1"], vec!["next", "1"], vec!["stay", "9"]]
    );
    session.run("DELETE FROM fp WHERE k='next'").unwrap();
    assert_eq!(
        rows(&mut session, "SELECT k,n FROM fc"),
        vec![vec!["stay", "9"]]
    );
}

#[test]
fn fk_access_batch_alter_validation_uses_parent_key_owner() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE fp (k VARCHAR(20), n INT, KEY(k,n)) COLLATE=utf8mb4_general_ci")
        .unwrap();
    session
        .run("CREATE TABLE fc (k VARCHAR(20)) COLLATE=utf8mb4_general_ci")
        .unwrap();
    session.run("INSERT INTO fp VALUES ('AbC',1)").unwrap();
    session.run("INSERT INTO fc VALUES ('abc'),(NULL)").unwrap();
    assert_eq!(
        error_code(
            &mut session,
            "ALTER TABLE fc ADD CONSTRAINT fk FOREIGN KEY(k) REFERENCES fp(k)"
        ),
        None
    );
    assert_eq!(
        error_code(&mut session, "INSERT INTO fc VALUES ('absent')"),
        Some(1452)
    );
}

#[test]
fn fk_access_batch_common_primary_prefix_and_exact_lookup() {
    let mut session = Session::new();
    session.run("CREATE TABLE fp (k VARCHAR(20), n INT, PRIMARY KEY(k,n) CLUSTERED) COLLATE=utf8mb4_general_ci").unwrap();
    session.run("CREATE TABLE fc (k VARCHAR(20), n INT, FOREIGN KEY(k) REFERENCES fp(k), FOREIGN KEY(k,n) REFERENCES fp(k,n)) COLLATE=utf8mb4_general_ci").unwrap();
    session.run("INSERT INTO fp VALUES ('AbC',1)").unwrap();
    assert_eq!(error_code(&mut session, "INSERT INTO fc VALUES ('abc',1)"), None);
    assert_eq!(
        error_code(&mut session, "INSERT INTO fc VALUES ('abc',2)"),
        Some(1452)
    );
    assert_eq!(error_code(&mut session, "DELETE FROM fp"), Some(1451));
}

// Backend read errors must reach SQL even for IGNORE. They are not evidence
// that no dependent row exists (Go FKCheckExec.checkKey/checkPrefixKey).
#[test]
fn fk_access_batch_read_errors_are_not_success_or_ignored_violations() {
    use std::collections::HashMap;
    use tidb_kv::storage::{StorageError, StorageIterator, TableStorage};
    use tidb_kv::StagingHandle;
    use tidb_kv::Key;
    /// The session's transaction store, whose reads of the parent table's
    /// keys fail (Go injects the same failure into the transaction's reads).
    #[derive(Debug, Clone)]
    struct FailedParentReads {
        inner: std::sync::Arc<dyn TableStorage>,
        parent: Vec<u8>,
    }
    fn failure() -> StorageError {
        StorageError::Sql(tidb_terror::MysqlError::from_terror(
            &tidb_kv::tikv_errors::ERR_REGION_UNAVAILABLE
                .gen_with_stack("FK read failed"),
        ))
    }
    impl FailedParentReads {
        fn check(&self, key: Option<&Key>) -> Result<(), StorageError> {
            match key {
                Some(key) if key.as_bytes().starts_with(&self.parent) => Err(failure()),
                _ => Ok(()),
            }
        }
    }
    impl TableStorage for FailedParentReads {
        fn size_bytes(&self) -> u64 {
            self.inner.size_bytes()
        }
        fn set_snapshot_read_options(&self, options: tidb_kv::SnapshotReadOptions) {
            self.inner.set_snapshot_read_options(options);
        }
        fn clear_snapshot_runtime_stats(&self) {
            self.inner.clear_snapshot_runtime_stats();
        }
        fn point_rpc_counts(&self) -> (u64, u64) {
            self.inner.point_rpc_counts()
        }
        fn get(&self, key: &Key) -> Result<Vec<u8>, StorageError> {
            self.check(Some(key))?;
            self.inner.get(key)
        }
        fn get_local(&self, key: &Key) -> Result<Vec<u8>, StorageError> {
            self.check(Some(key))?;
            self.inner.get_local(key)
        }
        fn cache_table_info(&self, id: i64, info: &tidb_model::GoShared<tidb_model::TableInfo>) {
            self.inner.cache_table_info(id, info);
        }
        fn attach_txn_staging(&self, staging: Option<tidb_kv::staged_writes::TxnStaging>) {
            self.inner.attach_txn_staging(staging);
        }
        fn batch_get(&self, keys: &[Key]) -> Result<HashMap<Key, Vec<u8>>, StorageError> {
            for key in keys {
                self.check(Some(key))?;
            }
            self.inner.batch_get(keys)
        }
        fn set(&self, key: Key, value: Vec<u8>) -> Result<(), StorageError> {
            self.inner.set(key, value)
        }
        fn set_with_assertion(
            &self,
            key: Key,
            value: Vec<u8>,
            assertion: tidb_kv::AssertionOp,
        ) -> Result<(), StorageError> {
            self.inner.set_with_assertion(key, value, assertion)
        }
        fn set_with_flags(
            &self,
            key: Key,
            value: Vec<u8>,
            flags: &[tidb_kv::FlagsOp],
            assertion: tidb_kv::AssertionOp,
        ) -> Result<(), StorageError> {
            self.inner.set_with_flags(key, value, flags, assertion)
        }
        fn delete(&self, key: Key) -> Result<(), StorageError> {
            self.inner.delete(key)
        }
        fn delete_with_assertion(
            &self,
            key: Key,
            assertion: tidb_kv::AssertionOp,
        ) -> Result<(), StorageError> {
            self.inner.delete_with_assertion(key, assertion)
        }
        fn iter(
            &self,
            start: Option<&Key>,
            upper_bound: Option<&Key>,
        ) -> Result<Box<dyn StorageIterator>, StorageError> {
            self.check(start)?;
            self.inner.iter(start, upper_bound)
        }
        fn iter_reverse(
            &self,
            upper_bound: Option<&Key>,
            lower_bound: Option<&Key>,
        ) -> Result<Box<dyn StorageIterator>, StorageError> {
            self.check(lower_bound)?;
            self.inner.iter_reverse(upper_bound, lower_bound)
        }
        fn first(
            &self,
            start: Option<&Key>,
            upper_bound: Option<&Key>,
        ) -> Result<Option<(Key, Vec<u8>)>, StorageError> {
            self.check(start)?;
            self.inner.first(start, upper_bound)
        }
        fn snapshot_first(
            &self,
            start: &Key,
            upper_bound: &Key,
        ) -> Result<Option<(Key, Vec<u8>)>, StorageError> {
            self.check(Some(start))?;
            self.inner.snapshot_first(start, upper_bound)
        }
        fn lock_keys(
            &self,
            lock_ctx: &mut tidb_kv::LockCtx,
            keys: &[Key],
        ) -> Result<(), StorageError> {
            self.inner.lock_keys(lock_ctx, keys)
        }
        fn snapshot_reader(&self) -> Option<Box<dyn TableStorage>> {
            self.inner.snapshot_reader().map(|inner| {
                Box::new(FailedParentReads {
                    inner: std::sync::Arc::from(inner),
                    parent: self.parent.clone(),
                }) as Box<dyn TableStorage>
            })
        }
        fn mem_buffer_snapshot(
            &self,
            ranges: &[(Key, Key)],
        ) -> Option<std::sync::Arc<tidb_kv::mem_buffer::MemBufferSnapshot>> {
            self.inner.mem_buffer_snapshot(ranges)
        }
        fn start_ts(&self) -> u64 {
            self.inner.start_ts()
        }
        fn get_client(&self) -> Option<std::sync::Arc<dyn tidb_kv::Client>> {
            self.inner.get_client()
        }
        fn get_mpp_client(&self) -> Option<std::sync::Arc<dyn tidb_kv::MppClient>> {
            self.inner.get_mpp_client()
        }
        fn reads_processed_keys(&self) -> bool {
            self.inner.reads_processed_keys()
        }
        fn key_count(&self) -> usize {
            self.inner.key_count()
        }
        fn has_external_statement_rollback(&self) -> bool {
            self.inner.has_external_statement_rollback()
        }
        fn staging(&self) -> StagingHandle {
            self.inner.staging()
        }
        fn cleanup(&self, handle: StagingHandle) {
            self.inner.cleanup(handle);
        }
        fn release(&self, handle: StagingHandle) {
            self.inner.release(handle);
        }
        fn filters_untouched_index_values(&self) -> bool {
            self.inner.filters_untouched_index_values()
        }
        fn clear(&self) {
            self.inner.clear();
        }
        fn clone_box(&self) -> Box<dyn TableStorage> {
            Box::new(self.clone())
        }
    }
    let mut session = pair("");
    let parent_id = session
        .with_staged_catalog(|catalog| {
            let Some(tidb_infoschema::TableEntry::Kv(table)) = catalog.table_mut_in("test", "p")
            else {
                panic!("missing parent");
            };
            Ok(table.table_id())
        })
        .unwrap();
    let inner = session.transaction_store().expect("a node session has a store");
    session.set_transaction_store(Box::new(FailedParentReads {
        inner,
        parent: tidb_tablecodec::table_key::encode_table_prefix(parent_id),
    }));
    for sql in [
        "INSERT INTO c VALUES(20,1)",
        "INSERT IGNORE INTO c VALUES(20,1)",
        "UPDATE c SET pid=2 WHERE id=10",
    ] {
        assert_eq!(error_code(&mut session, sql), Some(9005), "{sql}");
    }
    assert_eq!(
        rows(&mut session, "SELECT id,pid FROM c"),
        vec![vec!["10", "1"]]
    );
}

#[test]
fn a_parent_renamed_into_another_database_keeps_its_foreign_keys() {
    let mut session = Session::new();
    session.run("CREATE DATABASE destination").unwrap();
    session
        .run("CREATE TABLE parent (id INT PRIMARY KEY)")
        .unwrap();
    session
        .run("CREATE TABLE child (id INT, FOREIGN KEY fk(id) REFERENCES parent(id))")
        .unwrap();
    let before = rows(&mut session, "SHOW CREATE TABLE child");
    let moved = before[0][1].replace("`parent`", "`destination`.`parent`");
    session
        .run("RENAME TABLE parent TO destination.parent")
        .unwrap();
    assert_eq!(
        rows(&mut session, "SHOW CREATE TABLE child"),
        vec![vec!["child".to_owned(), moved]],
    );
}

/// Go `checkConstraintNames` keeps CREATE TABLE's foreign-key names in a set
/// of their own (1826 on a repeat), and `checkOperateDropIndexUseByForeignKey`
/// refuses an ALTER's DROP INDEX only when no remaining index covers a
/// constraint the same statement adds (oracle-captured, `ddl/foreign_key`,
/// `ddl/db_foreign_key`).
#[test]
fn foreign_key_names_and_covering_indexes_follow_go() {
    let mut session = Session::new();
    session.run("set @@foreign_key_checks=0").unwrap();
    session.run("create table t (id int key)").unwrap();
    let error = session
        .run(
            "create table t1(id int, id_fk int, CONSTRAINT `fk_aaa` FOREIGN KEY (`id_fk`) REFERENCES `t` (`id`), \
             CONSTRAINT `fk_aaa` FOREIGN KEY (`id_fk`) REFERENCES `t` (`id`))",
        )
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1826, "{}", error.message);
    assert_eq!(
        error.message,
        "Duplicate foreign key constraint name 'fk_aaa'"
    );

    session
        .run("create table t2 (a int, b int, index idx0(a,b), index idx1(a), index idx2(b))")
        .unwrap();
    session
        .run("alter table t2 drop index idx1, add foreign key (a) references t(id), add foreign key (b) references t(id)")
        .unwrap();
    session
        .run("create table t3 (a int, b int, index idx1(a))")
        .unwrap();
    let error = session
        .run("alter table t3 drop index idx1, add foreign key (a) references t(id)")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1553, "{}", error.message);
}

/// `EXPLAIN ANALYZE` rows as Go's `TestExplainAnalyzeDMLWithFKInfo` checks
/// them: a foreign-key row whole, its non-zero durations as `D`; any other root row
/// by its id and actRows, a cop row by its id.
fn analyzed(session: &mut Session, sql: &str) -> Vec<String> {
    let duration = |text: &str| {
        let mut out = String::new();
        let mut rest = text;
        while let Some(start) = rest.find(|c: char| c.is_ascii_digit()) {
            let tail = &rest[start..];
            let digits = tail
                .find(|c: char| !(c.is_ascii_digit() || c == '.'))
                .unwrap_or(tail.len());
            let unit = ["ns", "µs", "ms", "s"]
                .into_iter()
                .find(|unit| tail[digits..].starts_with(unit));
            out.push_str(&rest[..start]);
            // A zero duration (`0s`) is kept: Go prints it for a check or
            // cascade that had nothing to do.
            match unit {
                Some(unit) if rest[..start].ends_with(':') && &tail[..digits] != "0" => {
                    out.push('D');
                    rest = &tail[digits + unit.len()..];
                }
                _ => {
                    out.push_str(&tail[..digits]);
                    rest = &tail[digits..];
                }
            }
        }
        out.push_str(rest);
        out
    };
    rows(session, sql)
        .into_iter()
        .map(|row| {
            if row[0].contains("Foreign_Key_") {
                format!(
                    "{} {} {} {} {} {} {} {} {}",
                    row[0],
                    row[1],
                    row[2],
                    row[3],
                    row[4],
                    duration(&row[5]),
                    row[6],
                    row[7],
                    row[8]
                )
            } else if row[3].starts_with("cop") {
                row[0].clone()
            } else {
                format!("{} {}", row[0], row[2])
            }
        })
        .collect()
}

/// Go `FKCheckExec.doCheck` / `checkRows` and `handleForeignKeyCascade`
/// register `FKCheckRuntimeStats` / `FKCascadeRuntimeStats` on their plans,
/// and each cascade's `CascadePlans` -- the `DELETE` / `UPDATE` it built and
/// ran, its plan ids continuing the statement's -- shows under it. Pinned to
/// Go's `TestExplainAnalyzeDMLWithFKInfo` statements, captured from Go.
#[test]
fn explain_analyze_reports_foreign_key_checks_and_cascades_as_go() {
    // Pinned from Go's classic kernel: NextGen runs autocommit DML
    // pessimistically (Go `DefaultPessimisticTxn`), which changes what it pins.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let mut session = Session::new();
    for sql in [
        "create table t1 (id int key)",
        "create table t2 (id int key, foreign key fk(id) references t1(id) ON UPDATE CASCADE ON DELETE CASCADE)",
        "create table t3 (id int, unique index idx(id))",
        "create table t4 (id int, index idx_id(id),foreign key fk(id) references t3(id))",
        "create table t5 (id int key, id2 int, id3 int, unique index idx2(id2), index idx3(id3))",
        "create table t6 (id int, id2 int, id3 int, index idx_id(id), index idx_id2(id2), \
         foreign key fk_1 (id) references t5(id) ON UPDATE CASCADE ON DELETE SET NULL, \
         foreign key fk_2 (id2) references t5(id2) ON UPDATE CASCADE, \
         foreign key fk_3 (id3) references t5(id3) ON DELETE CASCADE)",
        "insert into t1 values (1),(2),(3),(4),(5)",
    ] {
        session.run(sql).unwrap();
    }
    assert_eq!(
        analyzed(&mut session, "explain analyze insert into t2 values (1),(2),(3)"),
        [
            "Insert_1 0",
            "└─Foreign_Key_Check_3 0.00 0 root table:t1 total:D, check:D, lock:D, foreign_keys:3 foreign_key:fk, check_exist N/A N/A",
        ]
    );
    // `checkRows` counts the keys, `doCheck` has none left: no time.
    assert_eq!(
        analyzed(&mut session, "explain analyze insert ignore into t2 values (10),(11),(12)"),
        [
            "Insert_1 0",
            "└─Foreign_Key_Check_3 0.00 0 root table:t1 total:0s, foreign_keys:3 foreign_key:fk, check_exist N/A N/A",
        ]
    );
    assert_eq!(
        analyzed(&mut session, "explain analyze update t2 set id=id+2 where id >1"),
        [
            "Update_4 0",
            "├─TableReader_7 2",
            "│ └─TableRangeScan_6",
            "└─Foreign_Key_Check_8 0.00 0 root table:t1 total:D, check:D, lock:D, foreign_keys:2 foreign_key:fk, check_exist N/A N/A",
        ]
    );
    assert_eq!(
        analyzed(&mut session, "explain analyze delete from t1 where id>1"),
        [
            "Delete_3 0",
            "├─TableReader_8 4",
            "│ └─TableRangeScan_7",
            "└─Foreign_Key_Cascade_4 0.00 0 root table:t2 total:D, foreign_keys:4 foreign_key:fk, on_delete:CASCADE N/A N/A",
            "  └─Delete_11 0",
            "    └─Batch_Point_Get_14 2",
        ]
    );
    assert_eq!(
        analyzed(&mut session, "explain analyze update t1 set id=id+1 where id = 1"),
        [
            "Update_3 0",
            "├─Point_Get_1 1",
            "└─Foreign_Key_Cascade_4 0.00 0 root table:t2 total:D, foreign_keys:1 foreign_key:fk, on_update:CASCADE N/A N/A",
            "  └─Update_8 0",
            "    ├─Point_Get_10 1",
            "    └─Foreign_Key_Check_11 0.00 0 root table:t1 total:D, check:D, lock:D, foreign_keys:1 foreign_key:fk, check_exist N/A N/A",
        ]
    );
    assert_eq!(
        analyzed(&mut session, "explain analyze insert into t1 values (1) on duplicate key update id = 100"),
        [
            "Insert_1 0",
            "└─Foreign_Key_Cascade_3 0.00 0 root table:t2 total:0s foreign_key:fk, on_update:CASCADE N/A N/A",
        ]
    );
    assert_eq!(
        analyzed(&mut session, "explain analyze insert into t1 values (2) on duplicate key update id = 100"),
        [
            "Insert_1 0",
            "└─Foreign_Key_Cascade_3 0.00 0 root table:t2 total:D, foreign_keys:1 foreign_key:fk, on_update:CASCADE N/A N/A",
            "  └─Update_7 0",
            "    ├─Point_Get_9 1",
            "    └─Foreign_Key_Check_10 0.00 0 root table:t1 total:D, check:D, lock:D, foreign_keys:1 foreign_key:fk, check_exist N/A N/A",
        ]
    );
    assert_eq!(
        rows(&mut session, "select id from t2"),
        vec![vec!["100"]]
    );
    session.run("insert into t3 values (1),(2),(3),(4),(5)").unwrap();
    assert_eq!(
        analyzed(&mut session, "explain analyze insert into t4 values (1),(2),(3)"),
        [
            "Insert_1 0",
            "└─Foreign_Key_Check_3 0.00 0 root table:t3, index:idx total:D, check:D, lock:D, foreign_keys:3 foreign_key:fk, check_exist N/A N/A",
        ]
    );
    assert_eq!(
        analyzed(&mut session, "explain analyze update t4 set id=id+2 where id >1"),
        [
            "Update_4 0",
            "├─IndexReader_7 2",
            "│ └─IndexRangeScan_6",
            "└─Foreign_Key_Check_8 0.00 0 root table:t3, index:idx total:D, check:D, lock:D, foreign_keys:2 foreign_key:fk, check_exist N/A N/A",
        ]
    );
    assert_eq!(
        analyzed(&mut session, "explain analyze delete from t3 where id in (2,3)"),
        [
            "Delete_2 0",
            "├─Batch_Point_Get_1 2",
            "└─Foreign_Key_Check_3 0.00 0 root table:t4, index:idx_id total:D, check:D, foreign_keys:2 foreign_key:fk, check_not_exist N/A N/A",
        ]
    );
    session.run("insert into t5 values (1,1,1),(2,2,2),(3,3,3),(4,4,4),(5,5,5)").unwrap();
    assert_eq!(
        analyzed(&mut session, "explain analyze insert into t6 values (1,1,1)"),
        [
            "Insert_1 0",
            "├─Foreign_Key_Check_3 0.00 0 root table:t5 total:D, check:D, lock:D, foreign_keys:1 foreign_key:fk_1, check_exist N/A N/A",
            "├─Foreign_Key_Check_4 0.00 0 root table:t5, index:idx2 total:D, check:D, lock:D, foreign_keys:1 foreign_key:fk_2, check_exist N/A N/A",
            "└─Foreign_Key_Check_5 0.00 0 root table:t5, index:idx3 total:D, check:D, lock:D, foreign_keys:1 foreign_key:fk_3, check_exist N/A N/A",
        ]
    );
    // The rejected row's last check took no time and locked nothing.
    let ignored = analyzed(&mut session, "explain analyze insert ignore into t6 values (1,1,10)");
    assert_eq!(
        ignored[3],
        "└─Foreign_Key_Check_5 0.00 0 root table:t5, index:idx3 total:0s, foreign_keys:1 foreign_key:fk_3, check_exist N/A N/A"
    );
    assert_eq!(
        analyzed(&mut session, "explain analyze update t6 set id=id+1, id3=id2+1 where id = 1"),
        [
            "Update_4 0",
            "├─IndexLookUp_8 1",
            "│ ├─IndexRangeScan_6(Build)",
            "│ └─TableRowIDScan_7(Probe)",
            "├─Foreign_Key_Check_9 0.00 0 root table:t5 total:D, check:D, lock:D, foreign_keys:1 foreign_key:fk_1, check_exist N/A N/A",
            "└─Foreign_Key_Check_10 0.00 0 root table:t5, index:idx3 total:D, check:D, lock:D, foreign_keys:1 foreign_key:fk_3, check_exist N/A N/A",
        ]
    );
    assert_eq!(
        analyzed(&mut session, "explain analyze delete from t5 where id in (4,5)"),
        [
            "Delete_2 0",
            "├─Batch_Point_Get_1 2",
            "├─Foreign_Key_Check_4 0.00 0 root table:t6, index:idx_id2 total:D, check:D, foreign_keys:2 foreign_key:fk_2, check_not_exist N/A N/A",
            "├─Foreign_Key_Cascade_3 0.00 0 root table:t6, index:idx_id total:D, foreign_keys:2 foreign_key:fk_1, on_delete:SET NULL N/A N/A",
            "│ └─Update_9 0",
            "│   ├─IndexLookUp_13 0",
            "│   │ ├─IndexRangeScan_11(Build)",
            "│   │ └─TableRowIDScan_12(Probe)",
            "│   └─Foreign_Key_Check_14 0.00 0 root table:t5 total:0s foreign_key:fk_1, check_exist N/A N/A",
            "└─Foreign_Key_Cascade_5 0.00 0 root table:t6, index:fk_3 total:D, foreign_keys:2 foreign_key:fk_3, on_delete:CASCADE N/A N/A",
            "  └─Delete_17 0",
            "    └─IndexLookUp_22 0",
            "      ├─IndexRangeScan_20(Build)",
            "      └─TableRowIDScan_21(Probe)",
        ]
    );
    // Go's point UPDATE inits one `LogicalTableDual` per assignment
    // (`buildOrderedList`), so two assignments put the root at 4.
    assert_eq!(
        analyzed(&mut session, "explain analyze update t5 set id=id+1, id2=id2+1 where id = 3"),
        [
            "Update_4 0",
            "├─Point_Get_1 1",
            "├─Foreign_Key_Cascade_5 0.00 0 root table:t6, index:idx_id total:D, foreign_keys:1 foreign_key:fk_1, on_update:CASCADE N/A N/A",
            "│ └─Update_10 0",
            "│   ├─IndexLookUp_14 0",
            "│   │ ├─IndexRangeScan_12(Build)",
            "│   │ └─TableRowIDScan_13(Probe)",
            "│   └─Foreign_Key_Check_15 0.00 0 root table:t5 total:0s foreign_key:fk_1, check_exist N/A N/A",
            "└─Foreign_Key_Cascade_6 0.00 0 root table:t6, index:idx_id2 total:D, foreign_keys:1 foreign_key:fk_2, on_update:CASCADE N/A N/A",
            "  └─Update_19 0",
            "    ├─IndexLookUp_23 0",
            "    │ ├─IndexRangeScan_21(Build)",
            "    │ └─TableRowIDScan_22(Probe)",
            "    └─Foreign_Key_Check_24 0.00 0 root table:t5, index:idx2 total:0s foreign_key:fk_2, check_exist N/A N/A",
        ]
    );
    assert_eq!(
        rows(&mut session, "select * from t5 order by id"),
        vec![vec!["1", "1", "1"], vec!["2", "2", "2"], vec!["4", "4", "3"]]
    );
    assert_eq!(rows(&mut session, "select * from t6"), vec![vec!["2", "1", "2"]]);
}

/// Go `fetchOnDeleteOrUpdateFKValues` hands one cascade statement at most
/// `maxHandleFKValueInOneCascade` (1024) values, so 1030 deleted parents take
/// two `DELETE`s, the second over the child the first made dirty (a
/// `UnionScan`); and a self-referencing cascade reads the rows its own
/// statement already deleted through one too (Go `HasDirtyContent`, an
/// autocommit statement included). Captured from Go.
#[test]
fn cascade_statements_batch_1024_values_and_read_their_own_writes_as_go() {
    // Pinned from Go's classic kernel: NextGen runs autocommit DML
    // pessimistically (Go `DefaultPessimisticTxn`), which changes what it pins.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let mut session = Session::new();
    session.run("create table bp (id int primary key)").unwrap();
    session
        .run("create table bc (id int primary key, pid int, index(pid), foreign key (pid) references bp(id) on delete cascade)")
        .unwrap();
    let parents: Vec<String> = (0..1030).map(|i| format!("({i})")).collect();
    let children: Vec<String> = (0..1030).map(|i| format!("({i}, {i})")).collect();
    session.run(&format!("insert into bp values {}", parents.join(","))).unwrap();
    session.run(&format!("insert into bc values {}", children.join(","))).unwrap();
    assert_eq!(
        analyzed(&mut session, "explain analyze delete from bp where id >= 0"),
        [
            "Delete_3 0",
            "├─TableReader_8 1030",
            "│ └─TableRangeScan_7",
            "└─Foreign_Key_Cascade_4 0.00 0 root table:bc, index:pid total:D, foreign_keys:1030 foreign_key:fk_1, on_delete:CASCADE N/A N/A",
            "  ├─Delete_11 0",
            "  │ └─IndexReader_15 1024",
            "  │   └─IndexRangeScan_14",
            "  └─Delete_19 0",
            "    └─UnionScan_22 6",
            "      └─IndexReader_24 6",
            "        └─IndexRangeScan_23",
        ]
    );
    assert_eq!(rows(&mut session, "select count(*) from bc"), vec![vec!["0"]]);

    session
        .run("create table t7(id int primary key, pid int, index(pid), foreign key(pid) references t7(id) on delete cascade)")
        .unwrap();
    session.run("insert into t7 values(0,0),(1,0),(2,1)").unwrap();
    assert_eq!(
        analyzed(&mut session, "explain analyze delete from t7 where id = 0"),
        [
            "Delete_2 0",
            "├─Point_Get_1 1",
            "└─Foreign_Key_Cascade_3 0.00 0 root table:t7, index:pid total:D, foreign_keys:1 foreign_key:fk_1, on_delete:CASCADE N/A N/A",
            "  └─Delete_7 0",
            "    ├─UnionScan_11 1",
            "    │ └─IndexReader_13 2",
            "    │   └─IndexRangeScan_12",
            "    └─Foreign_Key_Cascade_8 0.00 0 root table:t7, index:pid total:D, foreign_keys:1 foreign_key:fk_1, on_delete:CASCADE N/A N/A",
            "      └─Delete_17 0",
            "        ├─UnionScan_21 1",
            "        │ └─IndexReader_23 1",
            "        │   └─IndexRangeScan_22",
            "        └─Foreign_Key_Cascade_18 0.00 0 root table:t7, index:pid total:D, foreign_keys:1 foreign_key:fk_1, on_delete:CASCADE N/A N/A",
            "          └─Delete_27 0",
            "            ├─UnionScan_31 0",
            "            │ └─IndexReader_33 0",
            "            │   └─IndexRangeScan_32",
            "            └─Foreign_Key_Cascade_28 0.00 0 root table:t7, index:pid total:0s foreign_key:fk_1, on_delete:CASCADE N/A N/A",
        ]
    );
    assert!(rows(&mut session, "select * from t7").is_empty());
    session.run("insert into t7 values(0,0),(1,0),(2,1)").unwrap();
    session.run("delete from t7 where id = 0").unwrap();
    assert!(rows(&mut session, "select * from t7").is_empty());
    // Go `maxForeignKeyCascadeDepth`: seventeen levels exceed it and the
    // statement leaves every row; fifteen do not.
    let chain: Vec<String> = std::iter::once("(0,0)".to_owned())
        .chain((1..17).map(|id| format!("({id},{})", id - 1)))
        .collect();
    session.run(&format!("insert into t7 values {}", chain.join(","))).unwrap();
    assert_eq!(
        message(&mut session, "delete from t7 where id = 0").as_deref(),
        Some("Foreign key cascade delete/update exceeds max depth of 15.")
    );
    assert_eq!(rows(&mut session, "select count(*) from t7"), vec![vec!["17"]]);
    session.run("delete from t7 where id = 2").unwrap();
    assert_eq!(rows(&mut session, "select count(*) from t7"), vec![vec!["2"]]);
}

/// A cascade statement is an executor of the statement's own context: its
/// `UpdateExec.setMessage` (from its `Close`) sets the statement's info, and
/// an UPDATE's `Changed` counts its cascades' updated rows
/// (`StmtCtx.UpdatedRows`), while the affected rows do not
/// (`InHandleForeignKeyTrigger`). Captured from Go.
#[test]
fn cascade_statements_share_the_statement_counters_as_go() {
    let mut session = Session::new();
    for sql in [
        "create table p (id int primary key)",
        "create table c1 (id int primary key, pid int, foreign key (pid) references p(id) on delete cascade on update cascade)",
        "create table c2 (id int primary key, pid int, foreign key (pid) references p(id) on delete set null on update set null)",
        "insert into p values (1),(2),(3)",
        "insert into c1 values (1,1),(2,1),(3,2)",
        "insert into c2 values (1,1),(2,2),(3,2)",
    ] {
        session.run(sql).unwrap();
    }
    let affected = |session: &mut Session, sql: &str| match session.run(sql).unwrap() {
        StmtResult::Affected(affected) => (affected, session.statement_message().to_owned()),
        other => panic!("{sql}: {other:?}"),
    };
    assert_eq!(
        affected(&mut session, "delete from p where id = 1"),
        (1, "Rows matched: 1  Changed: 1  Warnings: 0".to_owned())
    );
    assert_eq!(
        affected(&mut session, "update p set id = 20 where id = 2"),
        (1, "Rows matched: 1  Changed: 4  Warnings: 0".to_owned())
    );
    assert_eq!(rows(&mut session, "select * from c1 order by id"), vec![vec!["3", "20"]]);
    assert_eq!(
        rows(&mut session, "select id, ifnull(pid, 'null') from c2 order by id"),
        vec![vec!["1", "null"], vec!["2", "null"], vec!["3", "null"]]
    );
    assert_eq!(
        affected(&mut session, "insert into p values (3) on duplicate key update id = 30"),
        (2, "Rows matched: 0  Changed: 1  Warnings: 0".to_owned())
    );
}

/// Go `InsertExec.exec` runs `batchCheckAndInsert` -- whose `checkRows`
/// turns a violation into a warning -- only for an IGNORE insert without ON
/// DUPLICATE KEY UPDATE; `batchUpdateDupRows` hands a new row to
/// `insertRowNeedToCheck`, so its violation fails the statement, while the
/// duplicate's update goes through `updateRecord`'s `checkFKIgnoreErr`.
/// Captured from Go.
#[test]
fn insert_ignore_on_duplicate_checks_new_rows_at_the_statement_end_as_go() {
    let mut session = Session::new();
    for sql in [
        "create table p (id int primary key)",
        "create table c (id int primary key, pid int, foreign key fk_c (pid) references p(id))",
        "insert into p values (1)",
        "insert into c values (1, 1)",
    ] {
        session.run(sql).unwrap();
    }
    assert_eq!(
        message(&mut session, "insert ignore into c values (9, 99) on duplicate key update pid = 1").as_deref(),
        Some(
            "Cannot add or update a child row: a foreign key constraint fails (`test`.`c`, CONSTRAINT `fk_c` FOREIGN KEY (`pid`) REFERENCES `p` (`id`))"
        )
    );
    session
        .run("insert ignore into c values (1, 99) on duplicate key update pid = 99")
        .unwrap();
    assert_eq!(
        crate::tests_support::warnings_of(&session),
        vec![(
            1452,
            "Cannot add or update a child row: a foreign key constraint fails (`test`.`c`, CONSTRAINT `fk_c` FOREIGN KEY (`pid`) REFERENCES `p` (`id`))".to_owned()
        )]
    );
    assert_eq!(rows(&mut session, "select * from c"), vec![vec!["1", "1"]]);
}

/// Go `updateRowNeedToCheck`: a written row whose constraint values compare
/// equal to the old ones hands its check nothing, on either side, even when
/// the statement assigns them. Captured from Go.
#[test]
fn an_update_that_rewrites_the_same_key_checks_nothing_as_go() {
    let mut session = Session::new();
    for sql in [
        "create table p (id int primary key, name varchar(10))",
        "create table c (id int primary key, pid int, foreign key fk_c (pid) references p(id))",
        "insert into p values (1, 'a')",
        "insert into c values (1, 1)",
    ] {
        session.run(sql).unwrap();
    }
    assert_eq!(error_code(&mut session, "update p set id = 1, name = 'z' where id = 1"), None);
    assert_eq!(rows(&mut session, "select * from p"), vec![vec!["1", "z"]]);
    assert_eq!(error_code(&mut session, "update c set pid = 1, id = 2 where id = 1"), None);
    assert_eq!(rows(&mut session, "select * from c"), vec![vec!["2", "1"]]);
}

/// `executor/foreign_key.test` `TestForeignKeyIssue39419`: a parent row two
/// foreign keys reference, one `SET NULL` and one `CASCADE`. The `SET NULL`
/// cascade's update writes the row's untouched `fk_2(b)` index entry as well
/// (Go `updateRecord` keeps untouched indices while the statement has
/// foreign-key cascades), so the `CASCADE` delete that follows finds the row
/// through `fk_2` and removes it. Recorded TiDB result (`foreign_key.result`).
#[test]
fn a_set_null_cascade_leaves_the_next_cascade_its_index_entry_as_go() {
    let mut session = Session::new();
    for sql in [
        "set @@global.tidb_enable_foreign_key=1",
        "set @@foreign_key_checks=1",
        "create table t1 (id int key)",
        "create table t2 (id int key, a int, b int, foreign key fk_1 (a) references t1(id) ON DELETE SET NULL ON UPDATE SET NULL, foreign key fk_2 (b) references t1(id) ON DELETE CASCADE ON UPDATE CASCADE)",
        "insert into t1 values (1), (2), (3)",
        "insert into t2 values (1, 1, 1), (2, 2, 2), (3, 3, 3)",
        "update t1 set id=id+10 where id in (1, 3)",
    ] {
        session.run(sql).unwrap();
    }
    let rows = |session: &mut Session| row_text(session.run("select id, ifnull(a, 'NULL'), b from t2 order by id"));
    assert_eq!(
        rows(&mut session),
        vec![
            vec!["1".to_owned(), "NULL".to_owned(), "11".to_owned()],
            vec!["2".to_owned(), "2".to_owned(), "2".to_owned()],
            vec!["3".to_owned(), "NULL".to_owned(), "13".to_owned()],
        ]
    );
    session.run("delete from t1 where id = 2").unwrap();
    assert_eq!(
        rows(&mut session),
        vec![
            vec!["1".to_owned(), "NULL".to_owned(), "11".to_owned()],
            vec!["3".to_owned(), "NULL".to_owned(), "13".to_owned()],
        ]
    );
}

/// Go `TestForeignKeyOnUpdateUnchangedKey`: `EXPLAIN ANALYZE` shows that a
/// cascade had no key to work on when the update keeps the referenced value.
/// (Its other statements are `foreign_key_on_update_unchanged_key` in
/// `testdata/query_answers_go.txt`.)
#[test]
fn an_update_that_keeps_the_key_runs_no_cascade_as_go() {
    let mut session = Session::new();
    for sql in [
        "create table fk_sn_p (id int primary key, v int)",
        "create table fk_sn_c (id int primary key, pid int, foreign key (pid) references fk_sn_p(id) on update set null)",
        "insert into fk_sn_p values (1, 10), (2, 20)",
        "insert into fk_sn_c values (100, 1), (200, 2)",
    ] {
        session.run(sql).unwrap();
    }
    let plan = analyzed(&mut session, "explain analyze update fk_sn_p set id = 1, v = 20 where id = 1");
    let cascade = plan.iter().find(|row| row.contains("Foreign_Key_Cascade")).expect("the cascade's row");
    assert!(cascade.contains("total:0s"), "{cascade}");
    assert!(!cascade.contains("foreign_keys:"), "{cascade}");
    assert_eq!(rows(&mut session, "select * from fk_sn_c order by id"), [["100", "1"], ["200", "2"]]);
}
