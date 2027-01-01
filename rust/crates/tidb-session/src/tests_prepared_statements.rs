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

//! SQL-level `PREPARE` / `EXECUTE` / `DEALLOCATE PREPARE`, against captures
//! from a real (mock-backed) TiDB session.
//!
//! Every expectation in this file is a line of one of two captures taken
//! through a `pkg/session` session that reports the errno of each refusal --
//! the same parse/plan/execute path `pkg/executor/prepared.go` runs in. The
//! captured transcript, verbatim in the parts these tests assert:
//!
//! ```text
//! create table t (a int, b varchar(20), c decimal(10,2));         OK
//! insert into t values (1,'one',1.5),(2,'two',2.5),(3,'three',3.5),(null,null,null);  OK
//! prepare stmt from 'select * from t where a = ?';                OK
//! set @a = 2;                                                     OK
//! execute stmt using @a;                       RS[a|b|c]  2|two|2.50
//! prepare p0 from 'select a from t order by a';                   OK
//! execute p0;                                  RS[a]  <nil> / 1 / 2 / 3
//! execute p0 using @a;                         ERR 8112 [planner:8112]Wrong parameter count
//! execute stmt;                                ERR 8112 [planner:8112]Wrong parameter count
//! execute nosuch using @a;                     ERR 8111 [planner:8111]Prepared statement not found
//! deallocate prepare nosuch;                   ERR 8111 [planner:8111]Prepared statement not found
//! deallocate prepare p0;                                          OK
//! execute p0;                                  ERR 8111 [planner:8111]Prepared statement not found
//! prepare stmt from 'select b from t where a = ?';                OK
//! execute stmt using @a;                       RS[b]  two
//! set @sql = 'select c from t where a = ?';                       OK
//! prepare stmt2 from @sql;                                        OK
//! execute stmt2 using @a;                      RS[c]  2.50
//! prepare bad from 'selec 1';                  ERR 1064 [parser:1064]...near "selec 1"
//! execute bad;                                 ERR 8111 [planner:8111]Prepared statement not found
//! prepare multi from 'select 1; select 2';     ERR 8115 [executor:8115]Can not prepare multiple statements
//! prepare badt from 'select * from ?';         ERR 1064 [parser:1064]...near "?"
//! prepare badc from 'select ? from t';                            OK
//! prepare badc2 from 'select a from t order by ?';                OK
//! prepare d1 from 'select 1';                                     OK
//! drop prepare d1;                                                OK
//! execute d1;                                  ERR 8111 [planner:8111]Prepared statement not found
//! prepare st from 'select ?+1, ?';                                OK
//! set @i = 7;  set @s = '7';                                      OK
//! execute st using @i, @i;                     RS[?+1|?]  8|7
//! execute st using @s, @s;                     RS[?+1|?]  8|7
//! set @n = NULL;                                                  OK
//! execute st using @n, @n;                     RS[?+1|?]  <nil>|<nil>
//! execute st using @never_set, @never_set;     RS[?+1|?]  <nil>|<nil>
//! prepare st2 from 'select ?, ?';                                 OK
//! execute st2 using @a, @a;                    RS[?|?]  2|2
//! prepare ins from 'insert into t (a,b) values (?,?)';            OK
//! set @x = 9;  set @y = 'nine';                                   OK
//! execute ins using @x, @y;                                       OK
//! select a, b from t where a = 9;              RS[a|b]  9|nine
//! prepare upd from 'update t set b = ? where a = ?';              OK
//! execute upd using @y, @x;                                       OK
//! prepare del from 'delete from t where a = ?';                   OK
//! execute del using @x;                                           OK
//! select count(*) from t;                      RS[count(*)]  4
//! prepare lim from 'select a from t order by a limit ?';          OK
//! set @l = 2;                                                     OK
//! execute lim using @l;                        RS[a]  <nil> / 1
//! prepare inl from 'select a from t where a in (?, ?)';           OK
//! execute inl using @a, @x;                    RS[a]  2
//! set @num = 5;                                                   OK
//! prepare pn from @num;                        ERR 1064 [parser:1064]...near "5"
//! prepare pnull from @never_set;               ERR 1064 [parser:1064]...near "NULL"
//! execute st2 using 1, 2;                      ERR 1064 [parser:1064]...near "1, 2;"
//! execute st2 using @@sql_mode, @@sql_mode;    ERR 1064 [parser:1064]...near "@@sql_mode, ..."
//! prepare rp from 'select ?, ?, ?';                               OK
//! execute rp using @one, @one, @one;           RS[?|?|?]  1|1|1
//! execute rp using @one, @one;                 ERR 8112 [planner:8112]Wrong parameter count
//! ```
//!
//! and from the second capture (same tool, a table with a datetime and a
//! varbinary column):
//!
//! ```text
//! prepare ob from 'select a, b from t order by ?';                OK
//! execute ob using @one;                       RS[a|b]  1|one / 2|two / 3|three
//! execute ob using @two;                       RS[a|b]  1|one / 3|three / 2|two
//! prepare hv from 'select a from t having ?';                     OK
//! execute hv using @one;                       RS[a]  1 / 2 / 3
//! prepare lo from 'select a from t order by a limit ?, ?';        OK
//! execute lo using @one, @two;                 RS[a]  2 / 3
//! prepare hs from 'select ?';   execute hs using @s ('hello');  RS[?]  hello
//! prepare ha from 'select ? as x';  execute ha using @s;        RS[x]  hello
//! prepare dt from 'select a from t where d = ?';                  OK
//! set @dv = '2021-02-03 04:05:06';  execute dt using @dv;       RS[a]  2
//! set @hex = 0x42;  prepare hx2 from 'select ?';
//! execute hx2 using @hex;                      RS[?]  B
//! set @numstr = '2';  execute ns using @numstr;                 RS[a]  2
//! prepare lk from 'select b from t where b like ?';               OK
//! set @pat = 't%';  execute lk using @pat;                      RS[b]  two / three
//! prepare bt from 'select a from t where a between ? and ?';       OK
//! execute bt using @one, @two;                 RS[a]  1 / 2
//! begin; prepare tx from '...'; commit; execute tx using @one;  RS[a]  1
//! prepare pd from 'create table tt (a int)';  execute pd;          OK
//! prepare ps from 'set @z = ?';  execute ps using @one;  select @z;  RS[@z]  1
//! prepare MyStmt from 'select 1';                                 OK
//! execute mystmt;                              ERR 8111 [planner:8111]Prepared statement not found
//! deallocate prepare MYSTMT;                   ERR 8111 [planner:8111]Prepared statement not found
//! prepare sq from 'select a from t where a in (select a from t where b = ?)';  OK
//! set @bt = 'two';  execute sq using @bt;                       RS[a]  2
//! ```

#![cfg(test)]

use crate::tests_support::row_text;
use crate::*;

/// Errno of a refusal, so a test asserts the code TiDB reports rather than
/// only that something failed.
fn errno(result: Result<StmtResult, DriverError>) -> u16 {
    match result {
        Ok(_) => panic!("expected the statement to be refused"),
        Err(error) => error.to_mysql_error().code,
    }
}

fn header_and_rows(session: &mut Session, sql: &str) -> (Vec<String>, Vec<Vec<String>>) {
    crate::tests_support::query_text(session, sql)
}

/// The table both captures were taken over.
fn prepared_session() -> Session {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a int, b varchar(20), c decimal(10,2))")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,'one',1.5),(2,'two',2.5),(3,'three',3.5),(null,null,null)")
        .unwrap();
    session.run("SET @a = 2").unwrap();
    session
}

/// The plain shape the integrationtest suite writes most: a `SELECT` whose
/// `WHERE` carries one marker, bound from a user variable.
#[test]
fn prepared_select_binds_a_user_variable_by_value() {
    let mut session = prepared_session();
    session
        .run("PREPARE stmt FROM 'select * from t where a = ?'")
        .unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE stmt USING @a")),
        [["2", "two", "2.50"]]
    );
}

/// `EXECUTE` with no `USING` runs a statement that carries no marker.
#[test]
fn prepared_statement_without_markers_executes_bare() {
    let mut session = prepared_session();
    session
        .run("PREPARE p0 FROM 'select a from t order by a'")
        .unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE p0")),
        [["NULL"], ["1"], ["2"], ["3"]]
    );
}

/// Both directions of a count mismatch are `ErrWrongParamCount` (8112), NOT
/// the 1210 the wire's "Incorrect arguments to EXECUTE" would suggest: the
/// check is `planCachePreprocess`'s own, and the capture reports
/// `[planner:8112]Wrong parameter count` for each of the three shapes below.
#[test]
fn parameter_count_mismatch_is_wrong_parameter_count() {
    let mut session = prepared_session();
    session
        .run("PREPARE stmt FROM 'select * from t where a = ?'")
        .unwrap();
    session
        .run("PREPARE p0 FROM 'select a from t order by a'")
        .unwrap();
    session.run("PREPARE rp FROM 'select ?, ?, ?'").unwrap();
    // Values with no marker to bind.
    assert_eq!(errno(session.run("EXECUTE p0 USING @a")), 8112);
    // A marker with no value.
    assert_eq!(errno(session.run("EXECUTE stmt")), 8112);
    // Two values for three markers.
    assert_eq!(errno(session.run("EXECUTE rp USING @a, @a")), 8112);
}

/// A name the session does not hold is 8111, and it is the SAME error whether
/// the statement was never prepared, failed to prepare, or was deallocated.
#[test]
fn unknown_prepared_name_is_prepared_stmt_not_found() {
    let mut session = prepared_session();
    assert_eq!(errno(session.run("EXECUTE nosuch USING @a")), 8111);
    assert_eq!(errno(session.run("DEALLOCATE PREPARE nosuch")), 8111);
    // A failed PREPARE leaves the name unbound rather than half-bound.
    assert_eq!(errno(session.run("PREPARE bad FROM 'selec 1'")), 1064);
    assert_eq!(errno(session.run("EXECUTE bad")), 8111);
    // Deallocated.
    session.run("PREPARE p0 FROM 'select 1'").unwrap();
    session.run("DEALLOCATE PREPARE p0").unwrap();
    assert_eq!(errno(session.run("EXECUTE p0")), 8111);
}

/// `DROP PREPARE` is the same statement as `DEALLOCATE PREPARE`.
#[test]
fn drop_prepare_removes_the_statement() {
    let mut session = prepared_session();
    session.run("PREPARE d1 FROM 'select 1'").unwrap();
    session.run("DROP PREPARE d1").unwrap();
    assert_eq!(errno(session.run("EXECUTE d1")), 8111);
}

/// Re-preparing a name replaces what it held; the old statement is gone
/// rather than shadowed.
#[test]
fn re_preparing_a_name_replaces_the_statement() {
    let mut session = prepared_session();
    session
        .run("PREPARE stmt FROM 'select * from t where a = ?'")
        .unwrap();
    session
        .run("PREPARE stmt FROM 'select b from t where a = ?'")
        .unwrap();
    assert_eq!(row_text(session.run("EXECUTE stmt USING @a")), [["two"]]);
}

/// TiDB keys its prepared statements by the spelling `PREPARE` used, so the
/// names are case-SENSITIVE -- unlike almost every other identifier slot,
/// which is why the capture is the authority here.
#[test]
fn prepared_statement_names_are_case_sensitive() {
    let mut session = prepared_session();
    session.run("PREPARE MyStmt FROM 'select 1'").unwrap();
    assert_eq!(errno(session.run("EXECUTE mystmt")), 8111);
    assert_eq!(errno(session.run("DEALLOCATE PREPARE MYSTMT")), 8111);
    // The exact spelling still works, so nothing was lost.
    assert_eq!(row_text(session.run("EXECUTE MyStmt")), [["1"]]);
}

/// `PREPARE ... FROM @var` parses the variable's VALUE as SQL. A non-string
/// value is stringified first and an unset variable reads as the text `NULL`,
/// so both are syntax errors rather than silently accepted.
#[test]
fn prepare_from_a_user_variable_parses_its_value() {
    let mut session = prepared_session();
    session
        .run("SET @sql = 'select c from t where a = ?'")
        .unwrap();
    session.run("PREPARE stmt2 FROM @sql").unwrap();
    assert_eq!(row_text(session.run("EXECUTE stmt2 USING @a")), [["2.50"]]);

    session.run("SET @num = 5").unwrap();
    assert_eq!(errno(session.run("PREPARE pn FROM @num")), 1064);
    assert_eq!(errno(session.run("PREPARE pnull FROM @never_set")), 1064);
}

/// A syntax error surfaces at PREPARE, because the text is parsed there.
/// Two markers in a position where no VALUE may appear are also parse errors:
/// a table name is one, while a select field and an `ORDER BY` item are NOT --
/// both of those are legal marker positions in TiDB.
#[test]
fn prepare_parses_the_text_and_rejects_illegal_marker_positions() {
    let mut session = prepared_session();
    assert_eq!(errno(session.run("PREPARE bad FROM 'selec 1'")), 1064);
    assert_eq!(
        errno(session.run("PREPARE badt FROM 'select * from ?'")),
        1064
    );
    // Legal: a marker where a value may stand.
    session.run("PREPARE badc FROM 'select ? from t'").unwrap();
    session
        .run("PREPARE badc2 FROM 'select a from t order by ?'")
        .unwrap();
}

/// A text that parses into more than one statement is `ErrPrepareMulti`
/// (8115), while a single statement with a trailing semicolon is fine -- the
/// suite writes that form seven times.
#[test]
fn prepare_admits_one_statement_only() {
    let mut session = prepared_session();
    assert_eq!(
        errno(session.run("PREPARE multi FROM 'select 1; select 2'")),
        8115
    );
    session.run("PREPARE one FROM 'select * from t;'").unwrap();
    assert_eq!(row_text(session.run("EXECUTE one")).len(), 4);
}

/// The parameter's TYPE is the variable's type AT EXECUTE TIME, which is the
/// whole point of binding by variable rather than by literal. `?+1` is 8 for
/// both `@i = 7` and `@s = '7'`, while the bare `?` reports the value the
/// variable holds.
///
/// The column names are the ones Go gives an unaliased field: its own source
/// text, which for a marker is `?` however it was bound. A bound literal
/// would have named these `7+1` and `7`.
#[test]
fn parameter_type_comes_from_the_variable_and_the_header_stays_a_marker() {
    let mut session = prepared_session();
    session.run("PREPARE st FROM 'select ?+1, ?'").unwrap();
    session.run("SET @i = 7").unwrap();
    session.run("SET @s = '7'").unwrap();
    session.run("PREPARE st2 FROM 'select ?, ?'").unwrap();
    assert_eq!(
        header_and_rows(&mut session, "EXECUTE st USING @i, @i"),
        (
            vec!["?+1".to_owned(), "?".to_owned()],
            vec![vec!["8".to_owned(), "7".to_owned()]]
        )
    );
    // The STRING case: `@s = '7'` binds as a string, and `?+1` coerces it the
    // way Go's arithmetic classes do. Captured from Go: `8|7`.
    assert_eq!(
        header_and_rows(&mut session, "EXECUTE st USING @s, @s"),
        (
            vec!["?+1".to_owned(), "?".to_owned()],
            vec![vec!["8".to_owned(), "7".to_owned()]]
        )
    );
    // The bare `?` half -- the value's own kind surviving the binding -- is
    // pinned below and in
    // `parameter_values_keep_their_kind_through_the_binding`.
    assert_eq!(
        header_and_rows(&mut session, "EXECUTE st2 USING @s, @s"),
        (
            vec!["?".to_owned(), "?".to_owned()],
            vec![vec!["7".to_owned(), "7".to_owned()]]
        )
    );
    // An explicit alias wins, as it does for any other field.
    session.run("PREPARE ha FROM 'select ? as x'").unwrap();
    session.run("SET @hello = 'hello'").unwrap();
    assert_eq!(
        header_and_rows(&mut session, "EXECUTE ha USING @hello"),
        (vec!["x".to_owned()], vec![vec!["hello".to_owned()]])
    );
}

/// A field that is a bare COLUMN REFERENCE is named by its column identifier,
/// with the qualifier dropped -- and executing a prepared statement does not
/// change that.
///
/// `buildProjectionField` routes an `ast.ColumnNameExpr` field to
/// `buildProjectionFieldNameFromColumns`, which answers
/// `colNameField.Name.Name`; only a NON-column field falls through to the
/// source-text rule the marker cases above pin. This tier binds by restoring
/// the statement, so it pins the source text of the fields that need it --
/// and pinning a column reference installs an alias that OVERRIDES the
/// column identifier, which is a rename, not a preservation.
///
/// The recorded case is `executor/jointest/join`:
///
/// ```text
/// prepare stmt1 from 'select m1.a from t as m1
///                     where m1.a in (select m2.b+? from t as m2)';
/// set @a = 1; execute stmt1 using @a;   -- header `a`, row 2
/// ```
///
/// The same statement prepared with no `?` pins nothing and always printed
/// the correct `a`, which is why the marker is what exposed this.
#[test]
fn a_column_reference_keeps_its_column_name_through_execute() {
    let mut session = prepared_session();
    session.run("CREATE TABLE mt (a INT, b INT)").unwrap();
    session.run("INSERT INTO mt VALUES (1, 1), (2, 1)").unwrap();
    session
        .run(
            "PREPARE stmt1 FROM 'select m1.a from mt as m1 \
             where m1.a in (select m2.b+? from mt as m2)'",
        )
        .unwrap();
    session.run("SET @a = 1").unwrap();
    assert_eq!(
        header_and_rows(&mut session, "EXECUTE stmt1 USING @a"),
        (vec!["a".to_owned()], vec![vec!["2".to_owned()]])
    );
    session.run("SET @a = 0").unwrap();
    assert_eq!(
        header_and_rows(&mut session, "EXECUTE stmt1 USING @a"),
        (vec!["a".to_owned()], vec![vec!["1".to_owned()]])
    );

    // The identifier is taken AS WRITTEN (`m1.A` is the column `A`), the
    // qualifier is dropped, an explicit alias still wins, and a field that is
    // not a column reference still keeps the source text a restore would have
    // rewritten. All four in one statement, so the split is what is pinned.
    session
        .run("PREPARE mixed FROM 'select m1.A, m1.b, m1.a as x, m1.b+? from mt as m1 where m1.a = 1'")
        .unwrap();
    session.run("SET @i = 7").unwrap();
    assert_eq!(
        header_and_rows(&mut session, "EXECUTE mixed USING @i"),
        (
            vec![
                "A".to_owned(),
                "b".to_owned(),
                "x".to_owned(),
                "m1.b+?".to_owned()
            ],
            vec![vec![
                "1".to_owned(),
                "1".to_owned(),
                "1".to_owned(),
                "8".to_owned()
            ]]
        )
    );
    // The invariant behind all of it: EXECUTE names its columns exactly as
    // the statement written out in full does.
    assert_eq!(
        header_and_rows(&mut session, "EXECUTE mixed USING @i").0,
        header_and_rows(
            &mut session,
            "select m1.A, m1.b, m1.a as x, m1.b+7 from mt as m1 where m1.a = 1"
        )
        .0
        .iter()
        .enumerate()
        .map(|(index, name)| if index == 3 {
            "m1.b+?".to_owned()
        } else {
            name.clone()
        })
        .collect::<Vec<_>>()
    );
}

/// A NULL parameter and an UNSET variable both bind NULL -- not the text
/// "NULL", which would have made `?+1` an error instead of NULL.
#[test]
fn null_and_unset_variables_bind_null() {
    let mut session = prepared_session();
    session.run("PREPARE st FROM 'select ?+1, ?'").unwrap();
    session.run("SET @n = NULL").unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE st USING @n, @n")),
        [["NULL", "NULL"]]
    );
    assert_eq!(
        row_text(session.run("EXECUTE st USING @never_set, @never_set")),
        [["NULL", "NULL"]]
    );
}

/// The same variable may fill more than one marker; the suite writes
/// `execute stmt using @a, @a` nine times.
#[test]
fn one_variable_may_fill_several_markers() {
    let mut session = prepared_session();
    session.run("PREPARE st2 FROM 'select ?, ?'").unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE st2 USING @a, @a")),
        [["2", "2"]]
    );
    session.run("PREPARE rp FROM 'select ?, ?, ?'").unwrap();
    session.run("SET @one = 1").unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE rp USING @one, @one, @one")),
        [["1", "1", "1"]]
    );
}

/// INSERT, UPDATE and DELETE each bind and take effect, so the row the next
/// statement reads is the proof rather than the affected count.
#[test]
fn prepared_dml_binds_and_takes_effect() {
    let mut session = prepared_session();
    session
        .run("PREPARE ins FROM 'insert into t (a,b) values (?,?)'")
        .unwrap();
    session.run("SET @x = 9").unwrap();
    session.run("SET @y = 'nine'").unwrap();
    session.run("EXECUTE ins USING @x, @y").unwrap();
    assert_eq!(
        row_text(session.run("SELECT a, b FROM t WHERE a = 9")),
        [["9", "nine"]]
    );
    session
        .run("PREPARE upd FROM 'update t set b = ? where a = ?'")
        .unwrap();
    session.run("SET @z = 'NINE'").unwrap();
    session.run("EXECUTE upd USING @z, @x").unwrap();
    assert_eq!(
        row_text(session.run("SELECT a, b FROM t WHERE a = 9")),
        [["9", "NINE"]]
    );
    session
        .run("PREPARE del FROM 'delete from t where a = ?'")
        .unwrap();
    session.run("EXECUTE del USING @x").unwrap();
    assert_eq!(row_text(session.run("SELECT count(*) FROM t")), [["4"]]);
}

/// A marker may stand in `LIMIT`, in an `IN` list, in `LIKE`, in `BETWEEN`,
/// in `HAVING` and inside a subquery -- every value position the suite uses.
#[test]
fn markers_bind_in_every_value_position_the_suite_uses() {
    let mut session = prepared_session();
    session.run("SET @one = 1").unwrap();
    session.run("SET @two = 2").unwrap();

    session
        .run("PREPARE lim FROM 'select a from t order by a limit ?'")
        .unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE lim USING @two")),
        [["NULL"], ["1"]]
    );

    session
        .run("PREPARE lo FROM 'select a from t order by a limit ?, ?'")
        .unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE lo USING @one, @two")),
        [["1"], ["2"]]
    );

    session
        .run("PREPARE inl FROM 'select a from t where a in (?, ?)'")
        .unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE inl USING @one, @two")),
        [["1"], ["2"]]
    );

    session
        .run("PREPARE lk FROM 'select b from t where b like ?'")
        .unwrap();
    session.run("SET @pat = 't%'").unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE lk USING @pat")),
        [["two"], ["three"]]
    );

    session
        .run("PREPARE bt FROM 'select a from t where a between ? and ?'")
        .unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE bt USING @one, @two")),
        [["1"], ["2"]]
    );

    session
        .run("PREPARE hv FROM 'select a from t where a is not null having ?'")
        .unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE hv USING @one")),
        [["1"], ["2"], ["3"]]
    );

    session
        .run("PREPARE sq FROM 'select a from t where a in (select a from t where b = ?)'")
        .unwrap();
    session.run("SET @bt = 'two'").unwrap();
    assert_eq!(row_text(session.run("EXECUTE sq USING @bt")), [["2"]]);
}

/// `ORDER BY ?` is POSITIONAL, not a constant: with `@one = 1` the rows come
/// back in `a` order and with `@two = 2` in `b` order. Go reaches this through
/// `ConstructPositionExpr`, which turns a marker in an `ORDER BY` item into a
/// column position; here the bound integer literal is a position for the same
/// reason a written `ORDER BY 2` is.
#[test]
fn order_by_a_marker_orders_by_position() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a int, b varchar(20))")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,'one'),(2,'two'),(3,'three')")
        .unwrap();
    session.run("SET @one = 1").unwrap();
    session.run("SET @two = 2").unwrap();
    session
        .run("PREPARE ob FROM 'select a, b from t order by ?'")
        .unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE ob USING @one")),
        [["1", "one"], ["2", "two"], ["3", "three"]]
    );
    assert_eq!(
        row_text(session.run("EXECUTE ob USING @two")),
        [["1", "one"], ["3", "three"], ["2", "two"]]
    );
}

/// A string parameter compared against an int column converts as a written
/// literal would, and a hex parameter keeps its bytes: `SET @hex = 0x42`
/// reports `B`, which a lossy text conversion could not.
#[test]
fn parameter_values_keep_their_kind_through_the_binding() {
    let mut session = prepared_session();
    session.run("SET @numstr = '2'").unwrap();
    session
        .run("PREPARE ns FROM 'select a from t where a = ?'")
        .unwrap();
    assert_eq!(row_text(session.run("EXECUTE ns USING @numstr")), [["2"]]);

    session.run("SET @hex = 0x42").unwrap();
    session.run("PREPARE hx2 FROM 'select ?'").unwrap();
    assert_eq!(row_text(session.run("EXECUTE hx2 USING @hex")), [["B"]]);
}

/// A prepared `SET` and a prepared DDL both run: `EXECUTE` re-enters the same
/// dispatch a written statement takes, so nothing is special-cased by kind.
#[test]
fn a_prepared_statement_may_be_a_set_or_a_ddl() {
    let mut session = prepared_session();
    session.run("SET @one = 1").unwrap();
    session.run("PREPARE ps FROM 'set @z = ?'").unwrap();
    session.run("EXECUTE ps USING @one").unwrap();
    assert_eq!(row_text(session.run("SELECT @z")), [["1"]]);

    session
        .run("PREPARE pd FROM 'create table tt (a int)'")
        .unwrap();
    session.run("EXECUTE pd").unwrap();
    session.run("INSERT INTO tt VALUES (7)").unwrap();
    assert_eq!(row_text(session.run("SELECT a FROM tt")), [["7"]]);
}

/// Prepared statements outlive the transaction they were prepared in.
#[test]
fn a_prepared_statement_outlives_its_transaction() {
    let mut session = prepared_session();
    session.run("SET @one = 1").unwrap();
    session.run("BEGIN").unwrap();
    session
        .run("PREPARE tx FROM 'select a from t where a = ?'")
        .unwrap();
    session.run("COMMIT").unwrap();
    assert_eq!(row_text(session.run("EXECUTE tx USING @one")), [["1"]]);
}

/// The store is per-SESSION: a peer over the same catalog does not see it.
#[test]
fn prepared_statements_are_per_session() {
    let mut session = prepared_session();
    session.run("PREPARE mine FROM 'select 1'").unwrap();
    let mut peer = Session::with_catalog(session.shared_catalog());
    assert_eq!(errno(peer.run("EXECUTE mine")), 8111);
}

/// A prepared statement may not itself be a `PREPARE`, an `EXECUTE` or a
/// `DEALLOCATE`: Go's `GeneratePlanCacheStmtWithAST` refuses those kinds with
/// `ErrUnsupportedPs`. Captured:
/// `prepare pe from 'execute ob using @one'` is
/// `[executor:1295]This command is not supported in the prepared statement
/// protocol yet`, and `tests/integrationtest/t/executor/prepared.test` records
/// the same 1295 for a prepared `deallocate prepare stmt0` and for a prepared
/// `prepare stmt3 from '...'`.
#[test]
fn a_prepared_statement_may_not_be_a_prepared_statement_command() {
    let mut session = prepared_session();
    session.run("PREPARE inner0 FROM 'select 1'").unwrap();
    assert_eq!(
        errno(session.run("PREPARE outer1 FROM 'execute inner0'")),
        1295
    );
    assert_eq!(
        errno(session.run("PREPARE outer2 FROM 'deallocate prepare inner0'")),
        1295
    );
    assert_eq!(
        errno(session.run("PREPARE outer3 FROM \"prepare inner3 from 'select 1'\"")),
        1295
    );
    // The refusal happens at PREPARE, so no name was bound.
    assert_eq!(errno(session.run("EXECUTE outer1")), 8111);
}

/// A `LIMIT` parameter is admitted by KIND, not by what its text reads as: Go
/// takes only a non-negative `int64` or a `uint64`. Captured:
/// `execute l1 using @ls` for `@ls = '2'` and `execute l1 using @neg` for
/// `@neg = -1` are both `[planner:1210]Incorrect arguments to LIMIT`, while
/// `@l = 2` returns two rows. Binding the string would have produced
/// `LIMIT '2'` -- a different statement, quietly accepted or quietly refused
/// for the wrong reason.
#[test]
fn a_limit_parameter_must_be_a_non_negative_integer() {
    let mut session = prepared_session();
    session
        .run("PREPARE l1 FROM 'select a from t order by a limit ?'")
        .unwrap();
    session.run("SET @l = 2").unwrap();
    session.run("SET @ls = '2'").unwrap();
    session.run("SET @neg = -1").unwrap();
    assert_eq!(
        row_text(session.run("EXECUTE l1 USING @l")),
        [["NULL"], ["1"]]
    );
    assert_eq!(errno(session.run("EXECUTE l1 USING @ls")), 1210);
    assert_eq!(errno(session.run("EXECUTE l1 USING @neg")), 1210);
    // A decimal is refused too, even one whose value is a whole number
    // (captured: `set @dec = 2.0; execute l1 using @dec` is 1210).
    session.run("SET @dec = 2.0").unwrap();
    assert_eq!(errno(session.run("EXECUTE l1 USING @dec")), 1210);
    // The offset slot is checked the same way.
    session
        .run("PREPARE lo FROM 'select a from t order by a limit ?, ?'")
        .unwrap();
    assert_eq!(errno(session.run("EXECUTE lo USING @neg, @l")), 1210);
    assert_eq!(errno(session.run("EXECUTE lo USING @l, @ls")), 1210);
}

/// Go `GeneratePlanCacheStmtWithAST` builds PREPARE's plan with every marker
/// NULL and `InExecute` false: each statement's outcome is the one a Go
/// testkit gave (`testdata/prepare_null_markers_go.txt`).
#[test]
fn prepare_builds_its_plan_over_null_markers_like_go() {
    let mut session = Session::new();
    let mut differences = Vec::new();
    for line in include_str!("../testdata/prepare_null_markers_go.txt").lines() {
        let (sql, want) = line.split_once(" => ").unwrap();
        let got = match session.run(sql) {
            Ok(_) => "OK".to_owned(),
            Err(error) => {
                let error = error.to_mysql_error();
                let class_end = want.find(']').map_or(0, |end| end + 1);
                let class = want.get(4..class_end).unwrap_or_default();
                let coded = class.is_empty() || class.ends_with(&format!(":{}]", error.code));
                if coded {
                    format!("ERR {class}{}", error.message)
                } else {
                    format!("ERR {} {}", error.code, error.message)
                }
            }
        };
        if got != want {
            differences.push(format!("{sql}: {got}"));
        }
    }
    assert!(differences.is_empty(), "{}", differences.join(" ;; "));
}

/// The `USING` list admits user variables only: a literal and a system
/// variable are both parse errors, which is why nothing downstream has to
/// consider them.
#[test]
fn using_admits_user_variables_only() {
    let mut session = prepared_session();
    session.run("PREPARE st2 FROM 'select ?, ?'").unwrap();
    assert_eq!(errno(session.run("EXECUTE st2 USING 1, 2")), 1064);
    assert_eq!(
        errno(session.run("EXECUTE st2 USING @@sql_mode, @@sql_mode")),
        1064
    );
}

/// An explicit alias on a plain COLUMN field survives `GROUP BY`, on the
/// direct and the prepared path alike.
///
/// Go's `buildProjection` names a projected column `field.AsName` whenever the
/// field was written with one -- the grouping below it changes nothing about
/// that. This tier lowers a plain field in an aggregate query into a
/// `FIRST_ROW` carrier named by the COLUMN, because that is the namespace
/// `HAVING` and `GROUP BY` resolve against, and used to REPORT that internal
/// name: `select b as x from ht group by b` printed the header `b`.
///
/// The same name is what a DERIVED TABLE's columns are addressed by, so the
/// loss reached further than the wire header.
///
/// Captured from real TiDB on `ht(a, b)` = (1,10),(2,20):
///
/// ```text
/// select b as x from ht group by b                      -- header: x
/// select b as x, count(*) as c from ht group by b       -- header: x, c
/// select b as x from ht group by b having x > 0         -- header: x
/// select b from ht group by b                           -- header: b
/// prepare p from 'select b as x from ht group by b'; execute p
///                                                       -- header: x
/// select t1.a as k, dt.key_a from ht t1
///   join (select b as key_a from ht group by b) dt on t1.b = dt.key_a
///                                                       -- header: k, key_a
/// ```
#[test]
fn a_group_by_field_keeps_its_written_alias_in_the_header() {
    let mut session = Session::new();
    session.run("CREATE TABLE ht (a int, b int)").unwrap();
    session.run("INSERT INTO ht VALUES (1,10),(2,20)").unwrap();

    assert_eq!(
        header_and_rows(&mut session, "SELECT b AS x FROM ht GROUP BY b").0,
        vec!["x".to_owned()]
    );
    assert_eq!(
        header_and_rows(
            &mut session,
            "SELECT b AS x, count(*) AS c FROM ht GROUP BY b"
        )
        .0,
        vec!["x".to_owned(), "c".to_owned()]
    );
    assert_eq!(
        header_and_rows(
            &mut session,
            "SELECT b AS x FROM ht GROUP BY b HAVING x > 0"
        )
        .0,
        vec!["x".to_owned()]
    );
    // ... and an UNaliased field is still named by its column, which is the
    // half that was already right.
    assert_eq!(
        header_and_rows(&mut session, "SELECT b FROM ht GROUP BY b").0,
        vec!["b".to_owned()]
    );

    // The prepared path names its columns exactly as the direct one does.
    session
        .run("PREPARE p FROM 'select b as x from ht group by b'")
        .unwrap();
    let (header, mut rows) = header_and_rows(&mut session, "EXECUTE p");
    // Go aggregate tests compare unordered GROUP BY output after sorting.
    rows.sort();
    assert_eq!(
        (header, rows),
        (
            vec!["x".to_owned()],
            vec![vec!["10".to_owned()], vec!["20".to_owned()]]
        )
    );

    // The alias is also how a DERIVED TABLE's column is addressed.
    assert_eq!(
        header_and_rows(
            &mut session,
            "SELECT t1.a AS k, dt.key_a FROM ht t1 \
             JOIN (SELECT b AS key_a FROM ht GROUP BY b) dt ON t1.b = dt.key_a"
        ),
        (
            vec!["k".to_owned(), "key_a".to_owned()],
            vec![
                vec!["1".to_owned(), "10".to_owned()],
                vec!["2".to_owned(), "20".to_owned()]
            ]
        )
    );
}

#[test]
fn cte_scope_batch_prepare_pins_base_table_despite_nested_cte() {
    let mut session = Session::new();
    for sql in ["CREATE TABLE t (a INT)", "INSERT INTO t VALUES (1)",
        "CREATE DATABASE cte_other", "CREATE TABLE cte_other.t (a INT)",
        "INSERT INTO cte_other.t VALUES (2)",
        "PREPARE cte_p FROM 'SELECT t.a FROM t JOIN (WITH t AS (SELECT 1 AS a) SELECT a FROM t) d ON TRUE'",
        "USE cte_other"] {
        session.run(sql).unwrap();
    }
    assert_eq!(row_text(session.run("EXECUTE cte_p")), [["1"]]);
}

/// Go's PrepareExec builds the plan with each variable read as its value at
/// PREPARE (`rewriteVariable`), so a system variable no longer fails PREPARE
/// and an unknown one is 1193 there; EXECUTE reads the variables afresh.
/// Captured from Go TiDB.
#[test]
fn prepare_reads_variables_at_prepare_and_again_at_execute() {
    let mut session = Session::new();
    session
        .run("prepare s1 from 'select /*+ set_var(max_execution_time=1) */ @@max_execution_time'")
        .unwrap();
    // Go `cacheableChecker`: a system variable is an `*ast.VariableExpr`
    // too, refused at PREPARE and again at each EXECUTE.
    let skip = [[
        "Warning",
        "1105",
        "skip prepared plan-cache: query has user-defined variables is un-cacheable",
    ]];
    assert_eq!(row_text(session.run("show warnings")), skip);
    assert_eq!(row_text(session.run("execute s1")), [["1"]]);
    assert_eq!(row_text(session.run("show warnings")), skip);
    let error = session
        .run("prepare s2 from 'select @@no_such_var'")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1193, "{}", error.message);
    session.run("set @x = 5").unwrap();
    session.run("prepare s3 from 'select @x + 1'").unwrap();
    session.run("set @x = 7").unwrap();
    assert_eq!(row_text(session.run("execute s3")), [["8"]]);
}

/// Go `ResetContextOfStmt` resolves an EXECUTE's prepared statement before
/// it installs the new statement context, so an unknown name fails with the
/// previous statement's warnings still in place and its 8111 joins them.
/// Live Go: `SELEC 1; EXECUTE nonexist; SHOW WARNINGS` lists the 1064 and the
/// 8111, `SELECT 1/0; EXECUTE nonexist` the 1365 and the 8111, while an
/// unknown `DEALLOCATE PREPARE` starts over like any statement.
#[test]
fn unknown_execute_keeps_the_previous_statements_warnings() {
    let mut session = Session::new();
    let codes = |session: &mut Session| -> Vec<String> {
        row_text(session.run("SHOW WARNINGS"))
            .into_iter()
            .map(|row| row[1].clone())
            .collect()
    };
    assert!(session.run("SELEC 1").is_err());
    assert_eq!(errno(session.run("EXECUTE nonexist")), 8111);
    assert_eq!(codes(&mut session), ["1064", "8111"]);
    session.run("SELECT 1/0").unwrap();
    assert_eq!(errno(session.run("EXECUTE nonexist")), 8111);
    assert_eq!(codes(&mut session), ["1365", "8111"]);
    session.run("SELECT 1/0").unwrap();
    assert_eq!(errno(session.run("DEALLOCATE PREPARE nonexist")), 8111);
    assert_eq!(codes(&mut session), ["8111"]);
}

/// Go `RebuildPlan4CachedPlan` rebuilds a cached UPDATE through its select
/// plan only (`rebuildRange` of `Update.SelectPlan`); its assignments read
/// the execute's parameters when the update runs. A repeated binary EXECUTE
/// of a point UPDATE whose assignment casts its parameter (`c = ?` on a CHAR
/// column) is a plan-cache hit: counted on the hit counter, not the miss
/// counter, and writing each execute's own values.
/// A repeated prepared UPDATE defers its binding text to the summary (Go
/// `LazyInfo`), as a prepared SELECT does: the statement is not normalized
/// again on every execution.
#[test]
fn a_prepared_update_defers_its_binding_text() {
    use tidb_param::PreparedValue::SignedLongLong;
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("create table t (id int primary key, k int)");
    tk.must_exec("insert into t values (1, 1)");
    let (id, _, _, err) = tk.prepare_stmt("update t set k=k+1 where id=?");
    assert!(err.is_none());
    for _ in 0..2 {
        let (_, err) = tk.execute_prepared_stmt(id, &[SignedLongLong(1)]);
        assert!(err.is_none());
    }
    let normalized = tidb_bindinfo::binding::normalized_for_binding_count();
    let (_, err) = tk.execute_prepared_stmt(id, &[SignedLongLong(1)]);
    assert!(err.is_none());
    assert_eq!(tidb_bindinfo::binding::normalized_for_binding_count() - normalized, 0);
    tk.must_query("select k from t").check(["4"]);
}

/// A cached UPDATE shares its prepared plan with the process list (as a
/// cached SELECT does): a repeated execution copies no plan tree. Go keeps a
/// plan pointer; the port copied the whole plan on every update.
#[test]
fn a_cached_update_shares_its_plan_with_the_process_list() {
    use tidb_param::PreparedValue::SignedLongLong;
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("create table t (id int primary key, k int)");
    tk.must_exec("insert into t values (1, 1), (2, 2)");
    let (id, _, _, err) = tk.prepare_stmt("update t set k=k+1 where id=?");
    assert!(err.is_none());
    for round in 0..2 {
        let (_, err) = tk.execute_prepared_stmt(id, &[SignedLongLong(1 + round)]);
        assert!(err.is_none());
    }
    let copies = tidb_planner_core_operator_physicalop::PhysicalPlan::deep_clone_count();
    let (_, err) = tk.execute_prepared_stmt(id, &[SignedLongLong(1)]);
    assert!(err.is_none());
    assert_eq!(
        tidb_planner_core_operator_physicalop::PhysicalPlan::deep_clone_count() - copies,
        0,
        "plan trees copied by one cached UPDATE"
    );
    tk.must_query("select @@last_plan_from_cache").check(["1"]);
    tk.must_query("select id, k from t order by id").check(["1 3", "2 3"]);
}

/// As a cached UPDATE: a repeated INSERT or DELETE hands the process list a
/// reference to its prepared plan, not a copy of the plan tree.
#[test]
fn a_cached_insert_and_delete_share_their_plans_with_the_process_list() {
    use tidb_param::PreparedValue::SignedLongLong;
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("create table t (id int primary key, k int)");
    let (insert, _, _, err) = tk.prepare_stmt("insert into t values (?, ?)");
    assert!(err.is_none());
    let (delete, _, _, err) = tk.prepare_stmt("delete from t where id=?");
    assert!(err.is_none());
    for key in 1..3 {
        let (_, err) = tk.execute_prepared_stmt(insert, &[SignedLongLong(key), SignedLongLong(key)]);
        assert!(err.is_none());
        let (_, err) = tk.execute_prepared_stmt(delete, &[SignedLongLong(key)]);
        assert!(err.is_none());
    }
    let copies = tidb_planner_core_operator_physicalop::PhysicalPlan::deep_clone_count();
    let (_, err) = tk.execute_prepared_stmt(insert, &[SignedLongLong(3), SignedLongLong(30)]);
    assert!(err.is_none());
    let inserted = tidb_planner_core_operator_physicalop::PhysicalPlan::deep_clone_count();
    assert_eq!(inserted - copies, 0, "plan trees copied by one cached INSERT");
    tk.must_query("select id, k from t").check(["3 30"]);
    let copies = tidb_planner_core_operator_physicalop::PhysicalPlan::deep_clone_count();
    let (_, err) = tk.execute_prepared_stmt(delete, &[SignedLongLong(3)]);
    assert!(err.is_none());
    let deleted = tidb_planner_core_operator_physicalop::PhysicalPlan::deep_clone_count();
    assert_eq!(deleted - copies, 0, "plan trees copied by one cached DELETE");
    tk.must_query("select @@last_plan_from_cache").check(["1"]);
    tk.must_query("select id, k from t").check(Vec::<&str>::new());
}

/// Go's UPDATE reads its table's columns in place; a cached UPDATE keeps
/// what it derives from them with the plan, rebuilt when the table changes.
#[test]
fn a_cached_update_derives_its_table_metadata_once() {
    use tidb_param::PreparedValue::SignedLongLong;
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("create table t (id int primary key, k int)");
    tk.must_exec("insert into t values (1, 1), (2, 2)");
    let (id, _, _, err) = tk.prepare_stmt("update t set k=k+1 where id=?");
    assert!(err.is_none());
    let (_, err) = tk.execute_prepared_stmt(id, &[SignedLongLong(1)]);
    assert!(err.is_none());
    let builds = tidb_executor::driver::update_table_meta_builds();
    for round in 0..3 {
        let (_, err) = tk.execute_prepared_stmt(id, &[SignedLongLong(1 + round % 2)]);
        assert!(err.is_none());
    }
    tk.must_query("select @@last_plan_from_cache").check(["1"]);
    assert_eq!(tidb_executor::driver::update_table_meta_builds() - builds, 0, "builds by cached UPDATEs");
    tk.must_query("select id, k from t order by id").check(["1 4", "2 3"]);
    tk.must_exec("alter table t add column c int default 7");
    let (_, err) = tk.execute_prepared_stmt(id, &[SignedLongLong(2)]);
    assert!(err.is_none());
    assert!(tidb_executor::driver::update_table_meta_builds() > builds, "a changed table rebuilds it");
    tk.must_query("select id, k, c from t order by id").check(["1 4 7", "2 4 7"]);
}

/// Go's cached `Insert` plan keeps the columns it writes; a cached INSERT
/// resolves its target once, and again when the table changes. The
/// `_tidb_rowid` switch is the session's, checked every time.
#[test]
fn a_cached_insert_resolves_its_target_once() {
    use tidb_param::PreparedValue::SignedLongLong;
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("create table t (id int primary key, k int)");
    let (id, _, _, err) = tk.prepare_stmt("insert into t (k, id) values (?, ?)");
    assert!(err.is_none());
    for key in 1..3 {
        let (_, err) = tk.execute_prepared_stmt(id, &[SignedLongLong(key * 10), SignedLongLong(key)]);
        assert!(err.is_none());
    }
    let builds = tidb_executor::driver::insert_target_layout_builds();
    for key in 3..6 {
        let (_, err) = tk.execute_prepared_stmt(id, &[SignedLongLong(key * 10), SignedLongLong(key)]);
        assert!(err.is_none());
    }
    tk.must_query("select @@last_plan_from_cache").check(["1"]);
    assert_eq!(tidb_executor::driver::insert_target_layout_builds() - builds, 0, "resolved by cached INSERTs");
    tk.must_exec("alter table t add column c int default 7 first");
    let (_, err) = tk.execute_prepared_stmt(id, &[SignedLongLong(60), SignedLongLong(6)]);
    assert!(err.is_none());
    assert!(tidb_executor::driver::insert_target_layout_builds() > builds, "a changed table resolves again");
    tk.must_query("select c, id, k from t order by id")
        .check(["7 1 10", "7 2 20", "7 3 30", "7 4 40", "7 5 50", "7 6 60"]);

    tk.must_exec("create table heap (a int)");
    tk.must_exec("set tidb_opt_write_row_id = 1");
    let (id, _, _, err) = tk.prepare_stmt("insert into heap (_tidb_rowid, a) values (?, ?)");
    assert!(err.is_none());
    for key in 1..4 {
        let (_, err) = tk.execute_prepared_stmt(id, &[SignedLongLong(key), SignedLongLong(key)]);
        assert!(err.is_none());
    }
    tk.must_exec("set tidb_opt_write_row_id = 0");
    let (_, err) = tk.execute_prepared_stmt(id, &[SignedLongLong(4), SignedLongLong(4)]);
    assert!(err.is_some(), "the switch is off");
    tk.must_query("select _tidb_rowid, a from heap order by a").check(["1 1", "2 2", "3 3"]);
}

/// Go keeps a cached point-get plan's executor (`PlanCacheStmt.PointGet`):
/// its executions compile the row projection once, and a changed table
/// compiles a new one.
#[test]
fn a_cached_point_get_compiles_its_row_projection_once() {
    use tidb_param::PreparedValue::SignedLongLong;
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("create table t (id int primary key, k int, c varchar(20))");
    tk.must_exec("insert into t values (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c')");
    let (id, _, _, err) = tk.prepare_stmt("select k, c from t where id = ?");
    assert!(err.is_none());
    let (_, err) = tk.execute_prepared_stmt(id, &[SignedLongLong(1)]);
    assert!(err.is_none());
    let compiled = tidb_table::tables::chunk_decoders_built();
    for (key, expected) in [(2, "20 b"), (3, "30 c"), (1, "10 a")] {
        let (rows, err) = tk.execute_prepared_stmt(id, &[SignedLongLong(key)]);
        assert!(err.is_none());
        rows.check([expected]);
    }
    assert_eq!(tidb_table::tables::chunk_decoders_built() - compiled, 0, "projections by cached point gets");
    tk.must_exec("alter table t modify c varchar(40)");
    let (rows, err) = tk.execute_prepared_stmt(id, &[SignedLongLong(2)]);
    assert!(err.is_none());
    rows.check(["20 b"]);
    assert!(tidb_table::tables::chunk_decoders_built() > compiled, "a changed table compiles a new one");
    drop(rows);
}

/// Go preprocesses a prepared statement once, not at every EXECUTE: a
/// cached UPDATE reuses its walked statement, bound to each execution's own
/// parameters.
#[test]
fn a_cached_update_walks_its_statement_once() {
    use tidb_param::PreparedValue::SignedLongLong;
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("create table t (id int primary key, k int)");
    tk.must_exec("insert into t values (1, 1), (2, 2), (3, 3)");
    let (id, _, _, err) = tk.prepare_stmt("update t set k=k+? where id=?");
    assert!(err.is_none());
    for _ in 0..2 {
        let (_, err) = tk.execute_prepared_stmt(id, &[SignedLongLong(10), SignedLongLong(1)]);
        assert!(err.is_none());
    }
    let walks = tidb_planner::preprocess::preprocess_walks();
    assert!(walks > 0, "the statements run on this thread");
    let (_, err) = tk.execute_prepared_stmt(id, &[SignedLongLong(100), SignedLongLong(2)]);
    assert!(err.is_none());
    let (_, err) = tk.execute_prepared_stmt(id, &[SignedLongLong(1000), SignedLongLong(3)]);
    assert!(err.is_none());
    assert_eq!(tidb_planner::preprocess::preprocess_walks() - walks, 0, "walks by cached UPDATEs");
    tk.must_query("select @@last_plan_from_cache").check(["1"]);
    tk.must_query("select id, k from t order by id").check(["1 21", "2 102", "3 1003"]);
}

/// Go `adjustCachedPlan` counts one hit for a cached plan whatever its
/// ranges evaluate: a function of parameters is no miss.
#[test]
fn a_cached_range_over_a_function_of_parameters_counts_one_hit() {
    use tidb_param::PreparedValue::SignedLongLong;
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("create table t (a int, b int, primary key (a, b))");
    tk.must_exec("insert into t values (1, 1), (1, 2), (1, 3), (1, 4)");
    let (id, _, _, err) = tk.prepare_stmt("select b from t where a = ? and b < ? and b >= ? - ?");
    assert!(err.is_none());
    let run = |tk: &mut crate::testkit::TestKit, below: i64, rows: &[&str]| {
        let (result, err) = tk.execute_prepared_stmt(
            id,
            &[SignedLongLong(1), SignedLongLong(below), SignedLongLong(below), SignedLongLong(2)],
        );
        assert!(err.is_none());
        result.sort().check(rows);
    };
    run(&mut tk, 3, &["1", "2"]);
    for (below, rows) in [(4, ["2", "3"]), (5, ["3", "4"]), (3, ["1", "2"])] {
        let hits = tidb_planner_core_metrics::get_plan_cache_hit_counter(false).get();
        let misses = tidb_planner_core_metrics::get_plan_cache_miss_counter(false).get();
        run(&mut tk, below, &rows);
        assert_eq!(tidb_planner_core_metrics::get_plan_cache_hit_counter(false).get() - hits, 1.0);
        assert_eq!(tidb_planner_core_metrics::get_plan_cache_miss_counter(false).get() - misses, 0.0);
        tk.must_query("select @@last_plan_from_cache").check(["1"]);
    }
}

/// TPC-C's NEW_ORDER join: `c_w_id = w_id` over `w_id = ?` gives `c_w_id` the
/// parameter cast to its type. The first probe of the plan cache serves its
/// cached plan, with no statement context made to rebuild it.
#[test]
fn a_cached_join_on_a_parameter_answers_each_execution() {
    use tidb_param::PreparedValue::SignedLongLong;
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("create table warehouse (w_id int primary key, w_tax int)");
    tk.must_exec("create table customer (c_id int, c_d_id int, c_w_id int, c_last varchar(16), primary key (c_w_id, c_d_id, c_id))");
    tk.must_exec("insert into warehouse values (1, 10), (2, 20)");
    tk.must_exec("insert into customer values (3, 2, 1, 'a'), (3, 2, 2, 'b')");
    let (id, _, _, err) = tk.prepare_stmt(
        "select c_last, w_tax from customer, warehouse where w_id = ? and c_w_id = w_id and c_d_id = ? and c_id = ?",
    );
    assert!(err.is_none());
    for (round, (warehouse, rows)) in [(1, &["a 10"][..]), (2, &["b 20"]), (3, &[]), (1, &["a 10"])].into_iter().enumerate() {
        let rebuilds = tidb_planner::plan_cache::statement_rebuilds();
        let (result, err) =
            tk.execute_prepared_stmt(id, &[SignedLongLong(warehouse), SignedLongLong(2), SignedLongLong(3)]);
        assert!(err.is_none());
        assert!(round == 0 || tidb_planner::plan_cache::statement_rebuilds() == rebuilds, "round {round}");
        result.check(rows);
        tk.must_query("select @@last_plan_from_cache").check([if round == 0 { "0" } else { "1" }]);
    }
}

/// The statements of a session keep one copy of its schema for their plan
/// renderings, whatever they read or write, until a DDL gives it another.
#[test]
fn statements_share_the_schema_copy_their_plans_render_from() {
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("create table t (id int primary key, k int, key (k))");
    tk.must_exec("insert into t values (1, 1), (2, 2)");
    fn copy(tk: &mut crate::testkit::TestKit) -> std::sync::Arc<tidb_infoschema::SessionExtendedInfoSchema> {
        tk.session().shared_catalog().lock().unwrap().shared_copy()
    }
    let first = copy(&mut tk);
    for sql in ["begin", "update t set k = k + 1 where id = 1", "insert into t values (3, 3)", "delete from t where k = 3", "commit"] {
        tk.must_exec(sql);
        assert!(std::sync::Arc::ptr_eq(&first, &copy(&mut tk)), "{sql}");
    }
    tk.must_query("select k from t order by id").check(["2", "2"]);
    assert!(std::sync::Arc::ptr_eq(&first, &copy(&mut tk)));
    tk.must_exec("alter table t add column c int");
    tk.must_query("select c from t where id = 1").check(["<nil>"]);
    assert!(!std::sync::Arc::ptr_eq(&first, &copy(&mut tk)));
}

#[test]
fn a_repeated_point_update_with_a_cast_assignment_hits_the_plan_cache() {
    use tidb_param::PreparedValue::{SignedLongLong, String as Text};
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("create table t (id int primary key, k int, c char(120))");
    tk.must_exec("insert into t values (1, 1, 'a'), (2, 2, 'b')");
    let (id, _, _, err) = tk.prepare_stmt("update t set c=? where id=?");
    assert!(err.is_none());
    let (_, err) = tk.execute_prepared_stmt(id, &[Text(b"x".to_vec()), SignedLongLong(1)]);
    assert!(err.is_none());
    let hits = tidb_planner_core_metrics::get_plan_cache_hit_counter(false).get();
    let misses = tidb_planner_core_metrics::get_plan_cache_miss_counter(false).get();
    let (_, err) = tk.execute_prepared_stmt(id, &[Text(b"y".to_vec()), SignedLongLong(2)]);
    assert!(err.is_none());
    assert_eq!(tidb_planner_core_metrics::get_plan_cache_hit_counter(false).get() - hits, 1.0);
    assert_eq!(tidb_planner_core_metrics::get_plan_cache_miss_counter(false).get() - misses, 0.0);
    tk.must_query("select @@last_plan_from_cache").check(["1"]);
    tk.must_query("select id, c from t order by id").check(["1 x", "2 y"]);
}

#[test]
fn prepared_window_func_nth_value_and_ntile_bind_param_markers() {
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("create table t (a int, b int)");
    tk.must_exec("insert into t values (1, 10), (1, 20), (1, 30), (2, 40), (2, 50)");
    tk.must_exec("prepare stmt from 'select a, b, nth_value(b, ?) over (partition by a order by b rows between unbounded preceding and unbounded following) from t order by a, b'");
    tk.must_exec("set @n = 2");
    tk.must_query("execute stmt using @n").check([
        "1 10 20",
        "1 20 20",
        "1 30 20",
        "2 40 50",
        "2 50 50",
    ]);
    tk.must_exec("prepare stmt_ntile from 'select b, ntile(?) over (order by b) from t order by b'");
    tk.must_exec("set @k = 2");
    tk.must_query("execute stmt_ntile using @k").check([
        "10 1",
        "20 1",
        "30 1",
        "40 2",
        "50 2",
    ]);
}

#[test]
fn prepared_hash_partition_prune_evaluates_params() {
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec(
        "create table employees (
            id int not null,
            fname varchar(30),
            lname varchar(30),
            hired date not null default '1970-01-01',
            separated date default '9999-12-31',
            job_code int,
            store_id int
        ) partition by hash(year(hired)) partitions 4",
    );
    tk.must_exec("insert into employees values (1, 'a', 'b', '2020-01-01', '9999-12-31', 1, 1), (2, 'c', 'd', '2019-12-01', '9999-12-31', 2, 2)");
    tk.must_exec("analyze table employees");
    tk.must_exec("prepare stmt from 'select id from employees where hired = ?'");
    tk.must_exec("set @a = '2020-01-01'");
    tk.must_query("execute stmt using @a").check(["1"]);
    tk.must_exec("set @a = '2019-12-01'");
    tk.must_query("execute stmt using @a").check(["2"]);
    tk.must_query("execute stmt using @a").check(["2"]);
    tk.must_query("select @@last_plan_from_cache").check(["1"]);
}

#[test]
fn resolve_sequence_records_sequence_table_id_for_mdl() {
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("create sequence s_mdl start 1 increment 1");
    let seq_id = tk
        .session()
        .catalog
        .inner()
        .lock()
        .unwrap()
        .table_info_by_name("test", "s_mdl")
        .expect("sequence table info")
        .1
        .read()
        .id;
    tk.must_exec("begin");
    tk.must_query("select nextval(s_mdl)").check(["1"]);
    let related = tk
        .session()
        .statement_handles
        .stmt_related_table_ids
        .lock()
        .unwrap()
        .clone();
    assert!(
        related.contains(&seq_id),
        "select nextval(s_mdl) must record sequence table id {seq_id} in related_table_ids (got {related:?})"
    );
    tk.must_exec("rollback");
}

#[test]
fn latest_index_schema_snapshot_reads_latest_domain_schema_not_pinned_txn_catalog() {
    use tidb_executor::stmt_ctx_build::ResetContextOfStmt as _;
    // The pinned image is taken before the table exists, so the two images
    // share no table metadata a later DDL could change for both.
    let mut tk = crate::testkit::TestKit::new();
    let pinned = tk.session().catalog.inner().lock().unwrap().clone();
    tk.must_exec("create table t_rc_idx (id int primary key, v int, key iv(v))");
    let latest = std::sync::Arc::new(tk.session().catalog.inner().lock().unwrap().clone());
    let table_id = latest.table_info_by_name("test", "t_rc_idx").expect("table t_rc_idx").1.read().id;
    *tk.session().catalog.inner().lock().unwrap() = pinned;
    tk.session().set_latest_info_schema(std::sync::Arc::new(crate::tests_support::FixedLatestInfoSchema(latest)));
    let latest_indexes = tk.session().latest_index_schema_snapshot().expect("latest index schema");
    let indices = latest_indexes.indexes_for_table(table_id).unwrap_or_default();
    assert!(
        indices.iter().any(|index| index.read().name.lowercase() == "iv"),
        "the snapshot must come from the latest image, not the pinned one (got {indices:?})"
    );
}

/// Go `FilterPathByIsolationRead` never filters a memory table (its path is
/// `kv.TiDB`), so a TiFlash-only session still reads the information schema;
/// a stored table with no TiFlash replica is still refused.
#[test]
fn tiflash_only_isolation_read_keeps_memory_tables() {
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("create table t (a int)");
    tk.must_exec("set tidb_isolation_read_engines = 'tiflash'");
    tk.must_query("select count(*) from information_schema.tiflash_replica").check(["0"]);
    tk.must_query("select count(*) from mysql.user").check(["1"]);
    tk.must_get_err_code("select * from t", 1815);
}

/// Go master accepts and ignores a qualifier on an INSERT column and on a
/// `JOIN ... USING` column (`ColumnName.Name` only is used).
#[test]
fn qualified_insert_and_using_columns_resolve_by_name() {
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("create table t (a int, b int)");
    tk.must_exec("insert into t (x.a) values (1)");
    tk.must_exec("insert into t (test.t.a, t.b) values (2, 3)");
    tk.must_exec("insert into t (other.t.a) values (4)");
    tk.must_query("select * from t order by a").check(["1 <nil>", "2 3", "4 <nil>"]);
    tk.must_query("select count(*) from t t1 join t t2 using (t1.a)").check(["3"]);
}

/// Go `SessionVars.IsIsolation`: the open transaction keeps its level, a
/// waiting `SET TRANSACTION ISOLATION LEVEL` level comes next, then the
/// session variable.
#[test]
fn is_isolation_follows_go_order() {
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("set transaction_isolation = 'REPEATABLE-READ'");
    assert!(tk.session().is_isolation("REPEATABLE-READ"));
    tk.must_exec("set transaction isolation level read committed");
    assert!(!tk.session().is_isolation("REPEATABLE-READ"));
    assert!(tk.session().is_isolation("READ-COMMITTED"));
    tk.must_exec("begin pessimistic");
    assert!(tk.session().is_isolation("READ-COMMITTED"));
    tk.must_exec("rollback");
    assert!(tk.session().is_isolation("REPEATABLE-READ"));
    // A stale-read transaction sets no level: the session's applies.
    tk.must_exec("start transaction read only as of timestamp now(6) - interval 0.1 second");
    assert!(tk.session().is_isolation("REPEATABLE-READ"));
    tk.must_exec("rollback");
    // An open transaction keeps the level it began at.
    tk.must_exec("set transaction_isolation = 'READ-COMMITTED'");
    tk.must_exec("begin pessimistic");
    tk.must_exec("set transaction_isolation = 'REPEATABLE-READ'");
    assert!(tk.session().is_isolation("READ-COMMITTED"));
    tk.must_exec("rollback");
}

/// With a server's stats lease (3s), ANALYZE leaves a table's histograms
/// out of the cache; the first execution sync-loads the one it reads, which
/// moves the table's stats version past the cached plan's key, so the
/// second execution plans again and the third hits. Pinned against a Go
/// master server (`./gorun-master`: 0, 0, 1). A lease-less testkit (Go's
/// `DisableStats4Test`) loads everything at ANALYZE and hits on the second.
#[test]
fn with_a_stats_lease_the_plan_cache_hits_after_the_sync_load_settles() {
    crate::domain::mock_store::set_stats_lease_for_test(Some(std::time::Duration::from_secs(3)));
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("create table employees (id int not null, hired date not null) partition by hash(year(hired)) partitions 4");
    tk.must_exec("insert into employees values (1, '2020-01-01'), (2, '2019-12-01')");
    tk.must_exec("analyze table employees");
    let global = "show stats_histograms where table_name='employees' and partition_name='global'";
    assert!(tk.must_query(global).rows().is_empty());
    tk.must_exec("prepare stmt from 'select id from employees where hired = ?'");
    tk.must_exec("set @a = '2020-01-01'");
    tk.must_query("execute stmt using @a").check(["1"]);
    tk.must_query("select @@last_plan_from_cache").check(["0"]);
    tk.must_exec("set @a = '2019-12-01'");
    tk.must_query("execute stmt using @a").check(["2"]);
    tk.must_query("select @@last_plan_from_cache").check(["0"]);
    tk.must_query("execute stmt using @a").check(["2"]);
    tk.must_query("select @@last_plan_from_cache").check(["1"]);
    let loaded: Vec<_> = tk.must_query(global).rows().iter().map(|row| row[3].clone()).collect();
    assert_eq!(loaded, ["hired"]);
}

/// Go `ResetContextOfStmt` sets `StmtCtx.IsReadOnly` for every statement,
/// an `EXECUTE`'s prepared one included: a prepared statement is read-only
/// as its own text is, whatever the statement before it was (the pipelined
/// DML decision and RU observation read it).
#[test]
fn a_prepared_statement_classifies_its_own_read_only() {
    let mut session = Session::new();
    session.run("create table t (id int primary key, c1 int)").unwrap();
    session.run("insert into t values (1, 1)").unwrap();
    let select = session.prepare_stmt("select c1 from t where id = ?").unwrap();
    let update = session.prepare_stmt("update t set c1 = c1 + 1 where id = ?").unwrap();
    let values = [tidb_param::PreparedValue::SignedLongLong(1)];

    session.run("insert into t values (2, 2)").unwrap();
    assert!(!session.statement_read_only);
    drop(session.execute_prepared_stmt(&select, &values).unwrap());
    assert!(session.statement_read_only, "a prepared SELECT after an INSERT is read-only");

    session.run("select 1").unwrap();
    assert!(session.statement_read_only);
    drop(session.execute_prepared_stmt(&update, &values).unwrap());
    assert!(!session.statement_read_only, "a prepared UPDATE after a SELECT is not read-only");
}

/// Go `GeneratePlanCacheStmtWithAST` serves both PREPARE protocols: the kinds
/// it refuses, and more parameters than the response can count, are refused
/// in both.
#[test]
fn both_prepare_protocols_refuse_the_same_statements() {
    use tidb_executor::compiler::prepared_ast::PreparedAstCompile as _;
    let mut session = Session::new();
    session.run("create table refused (a int)").unwrap();
    let many = format!("select 1 from refused where a in ({})", vec!["?"; 65_536].join(","));
    for (sql, code) in [
        ("select 1 into outfile '/tmp/refused'", 1295),
        ("load data local infile '/tmp/refused' into table refused", 1295),
        ("import into refused from '/tmp/refused.csv'", 1295),
        ("prepare inner_stmt from 'select 1'", 1295),
        ("deallocate prepare inner_stmt", 1295),
        (many.as_str(), 1390),
    ] {
        let binary = session.prepare_ast(sql).map(drop).unwrap_err().to_mysql_error();
        assert_eq!(binary.code, code, "{}", binary.message);
        session.run(&format!("set @refused = '{}'", sql.replace('\'', "''"))).unwrap();
        let text = session.run("prepare refused_stmt from @refused").map(drop).unwrap_err().to_mysql_error();
        assert_eq!(text.code, code, "{}", text.message);
    }
}

/// Go keeps the statement as the user wrote it, so a binding of the same text
/// matches its EXECUTE, a marker in the select list or not.
#[test]
fn a_binding_matches_a_prepared_statement_with_a_marker_field() {
    let mut session = Session::new();
    session.run("create table bound_field (a int, b int, key kb (b))").unwrap();
    session
        .run("create session binding for select a + 1 from bound_field where b = 1 using select a + 1 from bound_field use index (kb) where b = 1")
        .unwrap();
    session.run("prepare bound_field_stmt from 'select a + ? from bound_field where b = ?'").unwrap();
    session.run("set @one = 1").unwrap();
    session.run("execute bound_field_stmt using @one, @one").unwrap();
    assert_eq!(row_text(session.run("select @@last_plan_from_binding")), [["1"]]);
}

/// Go `TestPrepareStmtDedupCacheClientCharset`, over text the server has
/// already decoded: the client charset is part of the key.
#[test]
fn test_prepare_stmt_dedup_cache_client_charset() {
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("set tidb_enable_cache_prepare_stmt=on");
    tk.must_exec("set character_set_client=gbk");
    let query = "select length('中'), '中' as value";
    let gbk = tk.session().prepare_stmt(query).unwrap();
    let again = tk.session().prepare_stmt(query).unwrap();
    assert!(std::sync::Arc::ptr_eq(gbk.source(), again.source()));
    tk.must_exec("set character_set_client=latin1");
    let latin1 = tk.session().prepare_stmt(query).unwrap();
    assert!(!std::sync::Arc::ptr_eq(gbk.source(), latin1.source()));
}

/// Go `TestPrepareStmtDedupCacheBasic`; the second PREPARE builds nothing.
#[test]
fn test_prepare_stmt_dedup_cache_basic() {
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("create table t (id bigint primary key, age int, city varchar(32))");
    let sql = "select id, city from t where age > ? and city = ?";
    for (enabled, reused) in [("0", false), ("1", true)] {
        tk.must_exec(&format!("set tidb_enable_cache_prepare_stmt = {enabled}"));
        let first = tk.session().prepare_stmt(sql).unwrap();
        let second = tk.session().prepare_stmt(sql).unwrap();
        for prepared in [&first, &second] {
            assert_eq!(prepared.parameter_count(), 2);
            let names: Vec<&str> = prepared.result_fields().iter().map(|field| &*field.name).collect();
            assert_eq!(names, ["id", "city"]);
        }
        assert_eq!(std::sync::Arc::ptr_eq(first.source(), second.source()), reused);
        // Each has plan cache state of its own.
        assert!(!std::sync::Arc::ptr_eq(
            first.plan_cache_stmt().unwrap(),
            second.plan_cache_stmt().unwrap()
        ));
    }
}

/// Go `TestPrepareStmtDedupCacheExecute`.
#[test]
fn test_prepare_stmt_dedup_cache_execute() {
    use tidb_param::PreparedValue::SignedLongLong;
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("set tidb_enable_cache_prepare_stmt = 1");
    tk.must_exec("create table t2 (id bigint primary key, val int)");
    tk.must_exec("insert into t2 values (1, 10), (2, 20), (3, 30)");
    let sql = "select id from t2 where val > ?";
    let run = |tk: &mut crate::testkit::TestKit, id, threshold, expected: &[&str]| {
        let (rows, err) = tk.execute_prepared_stmt(id, &[SignedLongLong(threshold)]);
        assert!(err.is_none());
        rows.check(expected);
    };
    let (id1, _, _, err) = tk.prepare_stmt(sql);
    assert!(err.is_none());
    run(&mut tk, id1, 15, &["2", "3"]);
    let (id2, _, _, err) = tk.prepare_stmt(sql);
    assert!(err.is_none());
    assert_ne!(id1, id2);
    run(&mut tk, id2, 5, &["1", "2", "3"]);
    // The original stmt must still work independently.
    run(&mut tk, id1, 25, &["3"]);
}

/// Go `TestPrepareStmtDedupCacheSchemaChange`. A local temporary table moves
/// no schema version: the preprocessor finds it gone.
#[test]
fn test_prepare_stmt_dedup_cache_schema_change() {
    use tidb_param::PreparedValue::SignedLongLong;
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("set tidb_enable_cache_prepare_stmt = 1");
    tk.must_exec("create table t3 (id bigint primary key, name varchar(32))");
    let sql = "select * from t3 where id = ?";
    let (_, _, fields, err) = tk.prepare_stmt(sql);
    assert!(err.is_none());
    assert_eq!(fields.len(), 2);
    tk.must_exec("alter table t3 add column email varchar(64)");
    let (id, _, fields, err) = tk.prepare_stmt(sql);
    assert!(err.is_none());
    assert_eq!(fields.len(), 3);
    tk.must_exec("insert into t3 (id, name, email) values (1, 'alice', 'alice@example.com')");
    let (rows, err) = tk.execute_prepared_stmt(id, &[SignedLongLong(1)]);
    assert!(err.is_none());
    rows.check(["1 alice alice@example.com"]);

    tk.must_exec("create temporary table gone (id int)");
    let sql = "select * from gone";
    assert!(tk.prepare_stmt(sql).3.is_none());
    tk.must_exec("drop temporary table gone");
    assert_eq!(tk.prepare_stmt(sql).3.expect("the table is gone").code, 1146);
}

/// Go `TestPrepareStmtDedupCacheIsolatedByDB`.
#[test]
fn test_prepare_stmt_dedup_cache_isolated_by_db() {
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("set tidb_enable_cache_prepare_stmt = 1");
    tk.must_exec("create database db1");
    tk.must_exec("create database db2");
    tk.must_exec("create table db1.tblx (id bigint primary key, v int)");
    tk.must_exec("create table db2.tblx (id bigint primary key, v bigint)");
    let sql = "select v from tblx where id = ?";
    for (db, tp) in [("db1", tidb_datatype::FieldTypeCode::Long), ("db2", tidb_datatype::FieldTypeCode::LongLong)] {
        tk.must_exec(&format!("use {db}"));
        let (_, _, fields, err) = tk.prepare_stmt(sql);
        assert!(err.is_none());
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].field_type.code, tp, "{db}");
    }
}

/// Go `TestPrepareStmtDedupCachePrepareExecuteCloseLoop`.
#[test]
fn test_prepare_stmt_dedup_cache_prepare_execute_close_loop() {
    use tidb_param::PreparedValue::SignedLongLong;
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("set tidb_enable_cache_prepare_stmt = 1");
    tk.must_exec("create table t4 (id bigint primary key, score int)");
    tk.must_exec("insert into t4 values (1,100),(2,200),(3,300)");
    let rounds: [(i64, &[&str]); 3] = [(50, &["1", "2", "3"]), (150, &["2", "3"]), (250, &["3"])];
    for (threshold, expected) in rounds {
        let (id, _, _, err) = tk.prepare_stmt("select id from t4 where score >= ?");
        assert!(err.is_none());
        let (rows, err) = tk.execute_prepared_stmt(id, &[SignedLongLong(threshold)]);
        assert!(err.is_none());
        rows.check(expected);
        assert!(tk.drop_prepared_stmt(id).is_none());
    }
}
