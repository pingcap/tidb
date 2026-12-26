//! Scalar builtins over the string, temporal and conditional domains, and
//! the comparison rules that decide their argument types -- Go
//! `pkg/expression/builtin_*.go`.

use crate::tests_support::*;
use crate::*;

/// A handful of everyday string/date builtins that were previously
/// refused by the chunk rewriter's return-type gate (`builtin_return_type`
/// had no arm for them, even though they were already implemented). Expected values captured from upstream Go
/// via `SELECT ...` in a mock-store testkit session.
#[test]
fn everyday_string_and_date_builtins() {
    let mut session = Session::new();
    assert_eq!(
        session
            .run("SELECT SUBSTRING_INDEX('a.b.c', '.', 2)")
            .unwrap(),
        StmtResult::Rows(vec![vec![Datum::new_string_datum("a.b")]])
    );
    assert_eq!(
        session.run("SELECT CHAR(77, 121, 83, 81, 76)").unwrap(),
        StmtResult::Rows(vec![vec![Datum::new_collation_string_datum(
            b"MySQL".to_vec(),
            tidb_charset::Collation::Binary,
        )]])
    );
    assert_eq!(
        session
            .run("SELECT INSERT('Quadratic', 3, 4, 'What')")
            .unwrap(),
        StmtResult::Rows(vec![vec![Datum::new_string_datum("QuWhattic")]])
    );
    assert_eq!(
        session
            .run("SELECT EXPORT_SET(5, 'Y', 'N', ',', 4)")
            .unwrap(),
        StmtResult::Rows(vec![vec![Datum::new_string_datum("Y,N,Y,N")]])
    );
    assert_eq!(
        session
            .run("SELECT DATE_FORMAT('2024-01-01 10:00:00', '%Y-%m-%d %H:%i:%s')")
            .unwrap(),
        StmtResult::Rows(vec![vec![Datum::new_string_datum("2024-01-01 10:00:00")]])
    );
    let str_to_date = session
        .run("SELECT STR_TO_DATE('01,5,2024','%d,%m,%Y')")
        .unwrap();
    assert!(matches!(
        &str_to_date,
        StmtResult::Rows(rows) if matches!(rows[0][0], Datum::Time(_))
    ));
    assert_eq!(row_text(Ok(str_to_date)), [["2024-05-01"]]);
    assert_eq!(
        session.run("SELECT QUOTE('a''b')").unwrap(),
        StmtResult::Rows(vec![vec![Datum::new_string_datum("'a\\'b'")]])
    );
}

/// Go `builtinGetFormatSig`: both arguments are ETString, the format selector
/// is case-sensitive, the location is case-insensitive, and TIMESTAMP shares
/// DATETIME's table.
#[test]
fn get_format_reaches_the_sql_expression_path() {
    let mut session = Session::new();
    let StmtOutput::Rows { columns, rows } = session
        .run_with_columns(
            "SELECT GET_FORMAT(DATE, 'USA'), \
                    GET_FORMAT(TIMESTAMP, 'eur'), \
                    GET_FORMAT(TIME, 'unknown'), \
                    GET_FORMAT(DATE, 1), \
                    GET_FORMAT(DATE, NULL)",
        )
        .unwrap()
    else {
        panic!("GET_FORMAT must return rows")
    };
    assert!(columns.iter().all(|(_, field)| field.flen() == 17));
    assert_eq!(
        rows,
        vec![vec![
            Datum::new_string_datum("%m.%d.%Y"),
            Datum::new_string_datum("%Y-%m-%d %H.%i.%s"),
            Datum::new_string_datum(""),
            Datum::new_string_datum(""),
            Datum::Null,
        ]]
    );
}

/// Go parses `POSITION(substr IN str)` as a dedicated AST form but builds the
/// same two-argument `locateFunctionClass` used by `LOCATE(substr, str)`.
#[test]
fn position_reaches_the_sql_expression_path() {
    let mut session = Session::new();
    assert_eq!(
        session
            .run("SELECT POSITION('A' IN '大A写'), POSITION('' IN 'abc'), POSITION(NULL IN 'abc')")
            .unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(2), Datum::Int(1), Datum::Null]])
    );
}

/// A DATETIME/DATE column compared with a string or a number, checked
/// against captured TiDB output.
///
/// This was a SILENT WRONG ANSWER before: the generic string-vs-numeric
/// rule compared '2024-12-31' by its numeric prefix, so the WHERE clause
/// every application writes returned the wrong rows without any error.
#[test]
fn time_compared_with_strings_and_numbers() {
    let mut session = Session::new();
    session.apply_set("SET time_zone = '+00:00'").unwrap();
    session
        .run("CREATE TABLE t (id BIGINT, created DATETIME, d DATE)")
        .unwrap();
    session
        .run(
            "INSERT INTO t VALUES (1,'2024-06-15 10:00:00','2024-06-15'),\
                 (2,'2024-12-30 23:59:59','2024-12-30'),(3,'2025-01-02 00:00:00','2025-01-02')",
        )
        .unwrap();

    // Captured: a bare date string means that date's midnight.
    assert_eq!(
        row_text(session.run("SELECT id FROM t WHERE created <= '2024-12-31'")),
        [["1"], ["2"]]
    );
    assert_eq!(
        row_text(session.run("SELECT id FROM t WHERE created > '2024-12-31'")),
        [["3"]]
    );
    assert_eq!(
        row_text(
            session.run(
                "SELECT id FROM t WHERE created BETWEEN '2024-01-01' AND '2024-12-31 23:59:59'"
            )
        ),
        [["1"], ["2"]]
    );
    // Captured: equality both ways, and against a DATE column.
    assert_eq!(
        row_text(session.run("SELECT id FROM t WHERE created = '2024-06-15 10:00:00'")),
        [["1"]]
    );
    assert_eq!(
        row_text(session.run("SELECT '2024-06-15 10:00:00' = created FROM t WHERE id = 1")),
        [["1"]]
    );
    assert_eq!(
        row_text(session.run("SELECT id FROM t WHERE d = '2024-06-15'")),
        [["1"]]
    );
    assert_eq!(
        row_text(session.run("SELECT id FROM t WHERE d < '2024-12-31'")),
        [["1"], ["2"]]
    );
    // Captured: a bare NUMBER parses as a date too.
    assert_eq!(
        row_text(session.run("SELECT id FROM t WHERE created <= 20241231")),
        [["1"], ["2"]]
    );
    // Captured: garbage filters every row with warning 1292, not an error.
    assert_eq!(
        row_text(session.run("SELECT id FROM t WHERE created <= 'garbage'")),
        Vec::<Vec<String>>::new()
    );
    // Captured (gorun): TiDB reports ONE 1292 for the whole statement -- the
    // comparison runs in the coprocessor, whose batch warnings are merged
    // into one before they reach the session's warning buffer.
    assert_eq!(session.warnings().len(), 1);
    assert_eq!(session.warnings()[0].code(), 1292);
    assert_eq!(
        session.warnings()[0].message(),
        "Incorrect datetime value: 'garbage'"
    );
}

/// `1292 Truncated incorrect DOUBLE value` end to end, through a real
/// session's chunk executor onto `SHOW WARNINGS`.
///
/// The values below always matched TiDB; the WARNINGS did not exist at all,
/// because `crate::expr`'s values-only dispatch had no statement context to
/// raise them on. Since the integration suite records `SHOW WARNINGS`, a
/// statement could agree on every data row and still diverge on the warning
/// line, which is why the count and text are asserted here and not just the
/// presence of a warning.
///
/// Every expectation is a `gorun` capture. The one that constrains the design
/// hardest is the last: Go raises the warning ONCE PER COERCION, so three rows
/// read through two coercing sites record SIX warnings, in row order.
#[test]
fn numeric_prefix_strings_warn_once_per_coercion() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a VARCHAR(20))").unwrap();
    session
        .run("INSERT INTO t VALUES ('12abc'),('3x'),('zz')")
        .unwrap();
    let truncated = |text: &str| (1292, format!("Truncated incorrect DOUBLE value: '{text}'"));
    let seen = |session: &Session| -> Vec<(u16, String)> {
        session
            .warnings()
            .iter()
            .map(|w| (w.code(), w.message().to_owned()))
            .collect()
    };

    // A constant argument: the value was already right, the warning was not
    // raised at all.
    assert_eq!(row_text(session.run("SELECT ABS('12abc')")), [["12"]]);
    assert_eq!(seen(&session), [truncated("12abc")]);

    // A comparison promoted to REAL raises the same warning.
    assert_eq!(row_text(session.run("SELECT '12abc' = 12")), [["1"]]);
    assert_eq!(seen(&session), [truncated("12abc")]);

    // And so does plain ARITHMETIC, now that a string operand takes the
    // `ETReal` cast Go's arithmetic classes wrap it in rather than being
    // refused. Captured: `select '12abc' + 1` -> 13 with
    // `1292 Truncated incorrect DOUBLE value: '12abc'`.
    assert_eq!(row_text(session.run("SELECT '12abc' + 1")), [["13"]]);
    assert_eq!(seen(&session), [truncated("12abc")]);

    // A complete number, a padded one, and the empty string are all silent
    // -- the last only because the engine reaches the coercion through a
    // function cast.
    assert_eq!(row_text(session.run("SELECT ABS(' 12 ')")), [["12"]]);
    assert_eq!(seen(&session), []);
    assert_eq!(row_text(session.run("SELECT ABS('')")), [["0"]]);
    assert_eq!(seen(&session), []);

    // One per row, in row order.
    assert_eq!(
        row_text(session.run("SELECT ABS(a) FROM t")),
        [["12"], ["3"], ["0"]]
    );
    assert_eq!(
        seen(&session),
        [truncated("12abc"), truncated("3x"), truncated("zz")]
    );

    // Two coercing sites over three rows: six warnings, not three.
    assert_eq!(
        row_text(session.run("SELECT ABS(a), SIGN(a) FROM t")),
        [["12", "1"], ["3", "1"], ["0", "0"]]
    );
    assert_eq!(seen(&session).len(), 6, "one warning per coercion per row");
}

/// The math, conditional and TRIM builtins through the chunk executor,
/// checked against captured TiDB output -- including the result TYPES,
/// which are what size a chunk cell.
///
/// The types are the subtle part and were read off TiDB's own result
/// fields: `ABS` and `MOD` keep the argument's domain, `CEIL`/`FLOOR`
/// return an integer for an integer OR decimal argument but stay real
/// for a real one, `ROUND`/`TRUNCATE` keep the decimal domain, and the
/// transcendental functions are always real.
#[test]
fn math_and_conditional_builtins() {
    let mut session = Session::new();
    assert_eq!(
        row_text(session.run("SELECT 5 & 3, 5 | 3, 5 ^ 3, 5 << 1, 10 >> 1, ~5")),
        [["1", "7", "6", "10", "5", "18446744073709551610"]]
    );
    session
        .run("CREATE TABLE t (a BIGINT PRIMARY KEY, b VARCHAR(20), c BIGINT)")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,'x',10),(2,'y',20)")
        .unwrap();

    // Captured: ABS keeps the argument's domain.
    assert_eq!(
        row_text(session.run("SELECT ABS(-3), ABS(-3.5)")),
        [["3", "3.5"]]
    );
    // Captured: CEIL/FLOOR of a decimal are integers, and of an integer
    // are the integer itself.
    assert_eq!(
        row_text(session.run("SELECT CEIL(1.2), FLOOR(1.8), CEIL(3), FLOOR(3)")),
        [["2", "1", "3", "3"]]
    );
    // Captured: ROUND keeps the decimal domain and rounds half away from
    // zero; TRUNCATE cuts instead.
    assert_eq!(
        row_text(session.run("SELECT ROUND(1.55,1), ROUND(1.55), ROUND(2.5), TRUNCATE(1.999,2)")),
        [["1.6", "2", "3", "1.99"]]
    );
    // Captured: MOD follows its arguments.
    assert_eq!(
        row_text(session.run("SELECT MOD(7,3), MOD(7.5,3)")),
        [["1", "1.5"]]
    );
    // Captured: the always-real family.
    assert_eq!(
        row_text(session.run("SELECT POW(2,3), SQRT(9), LOG10(100)")),
        [["8", "3", "2"]]
    );
    // Captured: SIGN, CONV and CRC32.
    assert_eq!(
        row_text(session.run("SELECT SIGN(-2), CONV(255,10,16), CRC32('a')")),
        [["-1", "FF", "3904355907"]]
    );

    // Captured: GREATEST/LEAST take the merged argument type, and work
    // over strings as well as numbers.
    assert_eq!(
        row_text(session.run("SELECT GREATEST(1,2,3), LEAST(1,2,3), GREATEST('a','b')")),
        [["3", "1", "b"]]
    );
    // Captured: IF picks one branch, and NULLIF is NULL only on equality.
    assert_eq!(
        row_text(session.run("SELECT IF(1,'big','small'), NULLIF(1,1), NULLIF(1,2)")),
        [["big", "NULL", "1"]]
    );
    assert_eq!(
        row_text(session.run("SELECT a, IF(c>15,'big','small') FROM t")),
        [["1", "small"], ["2", "big"]]
    );

    // Captured: TRIM's three directions, and its implicit space.
    assert_eq!(
        row_text(session.run("SELECT TRIM(' x '), TRIM(LEADING 'x' FROM 'xxa')")),
        [["x", "a"]]
    );
    assert_eq!(
        row_text(session.run("SELECT TRIM(TRAILING 'a' FROM 'xaa'), SUBSTRING('abc',1,2)")),
        [["x", "ab"]]
    );

    // IF is lazy, so the branch not taken never runs -- a division by
    // zero there would otherwise warn.
    session.run("SELECT IF(1, 1, 1/0)").unwrap();
    assert!(session.warnings().is_empty());
}

/// The date/time family through the chunk executor, checked against
/// captured TiDB output with `time_zone = '+00:00'`.
///
/// Go fixes the statement clock once, so every `NOW()` in one statement
/// agrees; the context carries that instant and the resolved session
/// zone (Go `timeutil.ParseTimeZone`).
///
/// `DATE_ADD`/`DATE_SUB`/`ADDDATE`/`SUBDATE`, `EXTRACT` and
/// `TIMESTAMPDIFF` through the CHUNK path, checked against captured TiDB
/// output with `time_zone = '+00:00'` (`pkg/executor`, a typed table holding
/// `('2024-01-31 10:20:30', '2024-01-31')` and
/// `('2025-03-15 23:59:59', '2025-03-15')` plus an all-NULL row).
///
/// The INTERVAL unit is a build-time keyword, not a value, so the
/// rewriter records it in the function NAME and the chunk evaluator
/// reuses the same `date_add` implementation the row path calls.
///
#[test]
fn date_interval_extract_and_timestampdiff() {
    let mut session = Session::new();
    session.apply_set("SET time_zone = '+00:00'").unwrap();
    session
        .run("CREATE TABLE t (created DATETIME(0), d DATE)")
        .unwrap();
    session
        .run(
            "INSERT INTO t VALUES ('2024-01-31 10:20:30', '2024-01-31'), \
                 ('2025-03-15 23:59:59', '2025-03-15'), (NULL, NULL)",
        )
        .unwrap();

    let StmtOutput::Rows { columns, .. } = session
        .run_with_columns(
            "SELECT DATE_ADD(created, INTERVAL 0.5 SECOND), \
                    DATE_ADD(d, INTERVAL 1 DAY), \
                    DATE_ADD(d, INTERVAL 1 HOUR) FROM t",
        )
        .unwrap()
    else {
        panic!("DATE_ADD type query did not return rows")
    };
    assert_eq!(columns[0].1.code(), tidb_datatype::FieldTypeCode::Datetime);
    assert_eq!(columns[0].1.flen(), 21);
    assert_eq!(columns[0].1.decimal(), 1);
    assert_eq!(columns[1].1.code(), tidb_datatype::FieldTypeCode::Date);
    assert_eq!(columns[1].1.flen(), 10);
    assert_eq!(columns[1].1.decimal(), 0);
    assert_eq!(columns[2].1.code(), tidb_datatype::FieldTypeCode::Datetime);
    assert_eq!(columns[2].1.flen(), 19);
    assert_eq!(columns[2].1.decimal(), 0);

    session.run("CREATE TABLE td (tm TIME(3))").unwrap();
    session
        .run("INSERT INTO td VALUES ('10:20:30.125')")
        .unwrap();
    let StmtOutput::Rows { columns, .. } = session
        .run_with_columns(
            "SELECT DATE_ADD(tm, INTERVAL 0.5 SECOND), \
                    DATE_ADD(tm, INTERVAL 1 DAY), \
                    DATE_ADD(tm, INTERVAL '1.500000' SECOND_MICROSECOND) FROM td",
        )
        .unwrap()
    else {
        panic!("duration DATE_ADD type query did not return rows")
    };
    assert_eq!(columns[0].1.code(), tidb_datatype::FieldTypeCode::Duration);
    assert_eq!(columns[0].1.flen(), 14);
    assert_eq!(columns[0].1.decimal(), 3);
    assert_eq!(columns[1].1.code(), tidb_datatype::FieldTypeCode::Datetime);
    assert_eq!(columns[1].1.flen(), 23);
    assert_eq!(columns[1].1.decimal(), 3);
    assert_eq!(columns[2].1.code(), tidb_datatype::FieldTypeCode::Duration);
    assert_eq!(columns[2].1.flen(), 17);
    assert_eq!(columns[2].1.decimal(), 6);
    assert_eq!(
        row_text(session.run("SELECT DATE_ADD(tm, INTERVAL 0.5 SECOND) FROM td")),
        [["10:20:30.625"]]
    );
    assert_eq!(
        row_text(session.run(
            "SELECT DATE_ADD(tm, INTERVAL '1.500000' SECOND_MICROSECOND), \
                    TIME(DATE_ADD(tm, INTERVAL 1 DAY)) FROM td",
        )),
        [["10:20:31.625000", "10:20:30.125"]]
    );

    // Captured: DAY arithmetic keeps the time-of-day, HOUR recomputes it
    // (and rolls the date over), and NULL propagates.
    assert_eq!(
        row_text(session.run("SELECT DATE_ADD(created, INTERVAL 1 DAY) FROM t")),
        [["2024-02-01 10:20:30"], ["2025-03-16 23:59:59"], ["NULL"]]
    );
    assert_eq!(
        row_text(session.run("SELECT DATE_ADD(created, INTERVAL 2 HOUR) FROM t")),
        [["2024-01-31 12:20:30"], ["2025-03-16 01:59:59"], ["NULL"]]
    );
    assert_eq!(
        row_text(session.run("SELECT DATE_ADD(created, INTERVAL 500000 MICROSECOND) FROM t")),
        [
            ["2024-01-31 10:20:30.500000"],
            ["2025-03-15 23:59:59.500000"],
            ["NULL"]
        ]
    );
    assert_eq!(
        row_text(session.run("SELECT DATE_ADD(created, INTERVAL 0.5 SECOND) FROM t")),
        [
            ["2024-01-31 10:20:30.5"],
            ["2025-03-15 23:59:59.5"],
            ["NULL"]
        ]
    );
    assert_eq!(
        row_text(session.run("SELECT DATE_ADD(created, INTERVAL -0.5 SECOND) FROM t")),
        [
            ["2024-01-31 10:20:29.5"],
            ["2025-03-15 23:59:58.5"],
            ["NULL"]
        ]
    );
    assert_eq!(
        row_text(session.run("SELECT DATE_ADD(created, INTERVAL 0.1234567 SECOND) FROM t")),
        [
            ["2024-01-31 10:20:30.123456"],
            ["2025-03-15 23:59:59.123456"],
            ["NULL"]
        ]
    );
    assert_eq!(
        row_text(session.run("SELECT DATE_ADD(created, INTERVAL '0.5' SECOND) FROM t")),
        [
            ["2024-01-31 10:20:30.500000"],
            ["2025-03-15 23:59:59.500000"],
            ["NULL"]
        ]
    );
    assert_eq!(
        row_text(
            session.run("SELECT DATE_ADD(created, INTERVAL '1.500000' SECOND_MICROSECOND) FROM t")
        ),
        [
            ["2024-01-31 10:20:31.500000"],
            ["2025-03-16 00:00:00.500000"],
            ["NULL"]
        ]
    );
    session
        .run("CREATE TABLE tf (created DATETIME(3))")
        .unwrap();
    session
        .run("INSERT INTO tf VALUES ('2024-01-31 10:20:30.125')")
        .unwrap();
    assert_eq!(
        row_text(session.run("SELECT DATE_ADD(created, INTERVAL 1 HOUR) FROM tf")),
        [["2024-01-31 11:20:30.125"]]
    );
    assert_eq!(
        row_text(session.run("SELECT DATE_ADD(created, INTERVAL 0.5 SECOND) FROM tf")),
        [["2024-01-31 10:20:30.625"]]
    );
    assert_eq!(
        row_text(
            session.run("SELECT DATE_ADD(created, INTERVAL '1.500000' SECOND_MICROSECOND) FROM tf")
        ),
        [["2024-01-31 10:20:31.625000"]]
    );
    // Captured: the month-end CLAMP -- January 31 plus one month is
    // February 29 in a leap year, not March 3.
    assert_eq!(
        row_text(session.run("SELECT DATE_ADD(created, INTERVAL 1 MONTH) FROM t")),
        [["2024-02-29 10:20:30"], ["2025-04-15 23:59:59"], ["NULL"]]
    );
    assert_eq!(
        row_text(session.run("SELECT DATE_SUB(created, INTERVAL 1 DAY) FROM t")),
        [["2024-01-30 10:20:30"], ["2025-03-14 23:59:59"], ["NULL"]]
    );
    assert_eq!(
        row_text(session.run("SELECT DATE_SUB(created, INTERVAL 1 MONTH) FROM t")),
        [["2023-12-31 10:20:30"], ["2025-02-15 23:59:59"], ["NULL"]]
    );
    // Captured: a date-only column keeps no time component at all.
    assert_eq!(
        row_text(session.run("SELECT DATE_SUB(d, INTERVAL 1 MONTH) FROM t")),
        [["2023-12-31"], ["2025-02-15"], ["NULL"]]
    );

    // Captured: ADDDATE/SUBDATE's bare-number form is exactly the DAY
    // interval, and their explicit INTERVAL form agrees with it.
    assert_eq!(
        row_text(session.run("SELECT ADDDATE(d, 5), SUBDATE(d, 5) FROM t")),
        [
            ["2024-02-05", "2024-01-26"],
            ["2025-03-20", "2025-03-10"],
            ["NULL", "NULL"]
        ]
    );
    assert_eq!(
        row_text(session.run("SELECT ADDDATE(d, INTERVAL 5 DAY) FROM t")),
        [["2024-02-05"], ["2025-03-20"], ["NULL"]]
    );

    // Captured: EXTRACT of a simple unit is the same function that unit
    // already names.
    assert_eq!(
        row_text(session.run(
            "SELECT EXTRACT(YEAR FROM created), EXTRACT(MONTH FROM created), \
                 EXTRACT(DAY FROM d), EXTRACT(HOUR FROM created) FROM t"
        )),
        [
            ["2024", "1", "31", "10"],
            ["2025", "3", "15", "23"],
            ["NULL", "NULL", "NULL", "NULL"]
        ]
    );

    // Captured: TIMESTAMPDIFF counts WHOLE units -- January 31 to March 1
    // is 30 days but only 1 whole month, and a month whose day-of-month
    // is reached but whose clock time is not counts as 0.
    assert_eq!(
        row_text(session.run(
            "SELECT TIMESTAMPDIFF(DAY, '2024-01-31', '2024-03-01'), \
                 TIMESTAMPDIFF(MONTH, '2024-01-31', '2024-03-01')"
        )),
        [["30", "1"]]
    );
    assert_eq!(
        row_text(session.run(
            "SELECT TIMESTAMPDIFF(MONTH, '2024-01-31 10:00:00', '2024-02-29 09:00:00'), \
                 TIMESTAMPDIFF(HOUR, '2024-01-31 10:00:00', '2024-02-01 09:00:00')"
        )),
        [["0", "23"]]
    );
    assert_eq!(
        row_text(session.run("SELECT TIMESTAMPDIFF(YEAR, d, created) FROM t")),
        [["0"], ["0"], ["NULL"]]
    );
    assert_eq!(
        row_text(session.run("SELECT TIMESTAMPDIFF(DAY, NULL, '2024-01-01')")),
        [["NULL"]]
    );

    // Captured: a filter is the same expression in predicate position.
    assert_eq!(
        row_text(
            session
                .run("SELECT d FROM t WHERE created >= DATE_SUB('2025-01-01', INTERVAL 1 MONTH)")
        ),
        [["2025-03-15"]]
    );

    // Captured: an unparseable calendar date and a NULL amount are both
    // NULL, not an error.
    assert_eq!(
        row_text(session.run("SELECT DATE_ADD('2024-02-30', INTERVAL 1 DAY)")),
        [["NULL"]]
    );
    assert_eq!(
        row_text(session.run("SELECT DATE_ADD(created, INTERVAL NULL DAY) FROM t LIMIT 1")),
        [["NULL"]]
    );

    // Composite units -- ported from `parseTimeValue`/
    // `ExtractDatetimeNum` (`pkg/types/time.go`); captured against
    // `pkg/executor`: `'2024-01-31 10:20:30' + INTERVAL '1:30'
    // HOUR_MINUTE` is `2024-01-31 11:50:30`, and `EXTRACT(HOUR_MINUTE
    // FROM '2024-01-31 10:20:30')` is `1020`. Both the row path
    // (`time_fn::calendar::date_add`/`extract_composite`) and the chunk
    // rewriter build these now.
    assert_eq!(
        row_text(session.run("SELECT DATE_ADD(created, INTERVAL '1:30' HOUR_MINUTE) FROM t")),
        [["2024-01-31 11:50:30"], ["2025-03-16 01:29:59"], ["NULL"]]
    );
    assert_eq!(
        row_text(session.run("SELECT EXTRACT(HOUR_MINUTE FROM created) FROM t")),
        [["1020"], ["2359"], ["NULL"]]
    );
    assert_eq!(
        row_text(session.run("SELECT EXTRACT(DAY_SECOND FROM created) FROM t")),
        [["31102030"], ["15235959"], ["NULL"]]
    );
}

#[test]
fn date_time_builtins() {
    let mut session = Session::new();
    session.apply_set("SET time_zone = '+00:00'").unwrap();
    session.run("CREATE TABLE t (d VARCHAR(30))").unwrap();
    session
        .run("INSERT INTO t VALUES ('2020-03-05 06:07:08')")
        .unwrap();

    // Captured: the field extractors.
    assert_eq!(
            row_text(session.run(
                "SELECT MONTH(d), DAY(d), YEAR(d), DAYOFWEEK(d), DAYOFYEAR(d), WEEKDAY(d), QUARTER(d) FROM t"
            )),
            [["3", "5", "2020", "5", "65", "3", "1"]]
        );
    assert_eq!(
        row_text(session.run(
            "SELECT MONTHNAME(d), DAYNAME(d), LAST_DAY(d), TO_DAYS(d), TIME_TO_SEC(d) FROM t"
        )),
        [["March", "Thursday", "2020-03-31", "737854", "22028"]]
    );
    assert_eq!(
        row_text(session.run("SELECT WEEK(d), WEEKOFYEAR(d), YEARWEEK(d) FROM t")),
        [["9", "10", "202009"]]
    );
    assert_eq!(
        row_text(session.run("SELECT DATE(d), DATEDIFF(d, '2020-03-01') FROM t")),
        [["2020-03-05", "4"]]
    );
    assert_eq!(
        row_text(session.run("SELECT SEC_TO_TIME(3661), MAKEDATE(2020,10), MAKETIME(1,2,3)")),
        [["01:01:01", "2020-01-10", "01:02:03"]]
    );
    assert_eq!(
        row_text(session.run("SELECT PERIOD_ADD(202001, 2), PERIOD_DIFF(202003, 202001)")),
        [["202003", "2"]]
    );

    // Captured: the statement clock is fixed, so NOW() agrees with
    // itself and prints a full second-resolution datetime.
    assert_eq!(
        row_text(session.run("SELECT NOW() = NOW(), LENGTH(NOW()) = 19")),
        [["1", "1"]]
    );
    assert_eq!(
        row_text(session.run("SELECT CURDATE() = CURDATE(), LENGTH(CURDATE()) = 10")),
        [["1", "1"]]
    );

    // `pkg/expression/builtin.go:722-725` binds NOW, CURRENT_TIMESTAMP,
    // LOCALTIME and LOCALTIMESTAMP to the SAME `nowFunctionClass`, so the
    // four are one function with four spellings -- including the bare
    // keyword forms the parser already accepted and the eval layer refused.
    // Captured: `select localtime(), localtimestamp(), localtime,
    // localtimestamp, now()` prints one value five times, `localtime() =
    // now()` is 1, and `localtimestamp(3)` carries three fractional digits.
    assert_eq!(
        row_text(session.run(
            "SELECT LOCALTIME() = NOW(), LOCALTIMESTAMP() = NOW(), \
             LOCALTIME = NOW(), LOCALTIMESTAMP = NOW()"
        )),
        [["1", "1", "1", "1"]]
    );
    assert_eq!(
        row_text(session.run("SELECT LENGTH(LOCALTIMESTAMP(3)) = 23")),
        [["1"]]
    );

    // The session zone reaches the clock: UTC and a +10 offset differ by
    // ten hours in the hour NOW() reports for the same instant.
    let hour_at = |session: &mut Session, zone: &str| -> i64 {
        session
            .apply_set(&format!("SET time_zone = '{zone}'"))
            .unwrap();
        match session.run("SELECT HOUR(NOW())").unwrap() {
            StmtResult::Rows(rows) => datum_text(&rows[0][0]).unwrap().parse().unwrap(),
            other => panic!("expected rows, got {other:?}"),
        }
    };
    let utc = hour_at(&mut session, "+00:00");
    let plus_ten = hour_at(&mut session, "+10:00");
    assert_eq!((utc + 10) % 24, plus_ten);
}

/// `CAST(expr AS type)` and its `CONVERT`/`BINARY` spellings through the
/// chunk executor, checked against captured TiDB output.
///
/// The target type IS the operation in Go (it picks a
/// `builtinCast*As*Sig` from it), so the rewriter puts the target in the
/// function's result type and evaluation reads it back from there.
///
/// STILL REFUSED, for the reason `cast::eval_cast` already records:
/// `TIME` and `JSON` targets have no value domain in this crate, and the
/// `ARRAY` modifier is a JSON multi-valued index.
#[test]
fn cast_and_convert() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a BIGINT PRIMARY KEY, b VARCHAR(20), c BIGINT)")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,'12abc',10),(2,'zz',20)")
        .unwrap();

    // Captured: a number to CHAR, and the width truncating it.
    assert_eq!(
        row_text(session.run("SELECT CAST(c AS CHAR) FROM t")),
        [["10"], ["20"]]
    );
    assert_eq!(
        row_text(session.run("SELECT CAST(c AS CHAR(1)) FROM t")),
        [["1"], ["2"]]
    );

    // Captured: a string to a number takes the leading digits, or zero.
    assert_eq!(
        row_text(session.run("SELECT CAST(b AS SIGNED) FROM t")),
        [["12"], ["0"]]
    );
    // Captured: the rounding asymmetry -- a string keeps only the integer
    // prefix while a decimal or a float rounds.
    assert_eq!(
        row_text(session.run("SELECT CAST('3.7' AS SIGNED), CAST(3.7 AS SIGNED)")),
        [["3", "4"]]
    );
    // Captured: UNSIGNED wraps a negative rather than clamping it.
    assert_eq!(
        row_text(session.run("SELECT CAST(-1 AS UNSIGNED)")),
        [["18446744073709551615"]]
    );

    // Captured: DECIMAL rounds to the written scale, and pads to it.
    assert_eq!(
        row_text(session.run("SELECT CAST('12.345' AS DECIMAL(6,2))")),
        [["12.35"]]
    );
    assert_eq!(
        row_text(session.run("SELECT CAST(1 AS DECIMAL(6,2))")),
        [["1.00"]]
    );

    // Captured: the temporal targets.
    assert_eq!(
        row_text(session.run("SELECT CAST('2020-01-02' AS DATE)")),
        [["2020-01-02"]]
    );
    assert_eq!(
        row_text(session.run("SELECT CAST('2020-1-2' AS DATE)")),
        [["2020-01-02"]]
    );
    assert_eq!(
        row_text(session.run("SELECT CAST('2020-01-02 03:04:05' AS DATETIME)")),
        [["2020-01-02 03:04:05"]]
    );

    // Captured: BINARY(n) pads with NUL rather than truncating short.
    assert_eq!(
        row_text(session.run("SELECT CAST(b AS BINARY(3)) FROM t")),
        [["12a"], ["zz\u{0}"]]
    );

    // Captured: CONVERT and the BINARY operator are the same node.
    assert_eq!(
        row_text(session.run("SELECT CONVERT(c, CHAR), CONVERT('7', SIGNED) FROM t")),
        [["10", "7"], ["20", "7"]]
    );
    assert_eq!(
        row_text(session.run("SELECT BINARY b FROM t")),
        [["12abc"], ["zz"]]
    );

    // Captured: NULL casts to NULL, and a cast result is an ordinary
    // operand afterwards.
    assert_eq!(
        row_text(session.run("SELECT CAST(NULL AS SIGNED) IS NULL")),
        [["1"]]
    );
    assert_eq!(
        row_text(session.run("SELECT CAST(c AS DOUBLE)/2 FROM t")),
        [["5"], ["10"]]
    );

    // The JSON target produces this tier's canonical JSON text -- see
    // `json_value_functions` for the whole slice and its divergence note.
    assert_eq!(
        row_text(session.run("SELECT CAST(c AS JSON) FROM t")),
        [["10"], ["20"]]
    );

    assert_eq!(
        row_text(session.run("SELECT CAST(c AS TIME) FROM t")),
        [["00:00:10"], ["00:00:20"]]
    );
    assert_eq!(
        row_text(session.run("SELECT CAST('12:59:59.9876' AS TIME(3))")),
        [["12:59:59.988"]]
    );
    assert_eq!(
        row_text(session.run("SELECT CAST(126060 AS TIME)")),
        [["NULL"]]
    );
    assert_eq!(
        warnings_of(&session),
        vec![(1292, "Truncated incorrect time value: '126060'".to_owned(),)]
    );
}

/// LIKE, BETWEEN, CASE and the ordinary builtins through the chunk
/// executor, checked against captured TiDB output.
///
/// These forms all existed in `tidb_expr`'s AST evaluator already; what
/// was missing was the rewriter building them for chunk evaluation, so a
/// query using any of them failed outright.
///
/// STILL REFUSED, each for its own reason recorded at
/// `tidb_expr::result_type::builtin_return_type`: the session-state
/// functions (`DATABASE`, `VERSION`, `CURRENT_USER`, `NOW`) need a
/// resolver carrying session state into the chunk path, `CAST`/`CONVERT`
/// take a target type rather than a value, `GROUP_CONCAT` is an
/// aggregate, and the `DATE_ADD` family takes an `Expr::Interval`.
#[test]
fn like_between_case_and_builtins() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a BIGINT PRIMARY KEY, b VARCHAR(20), c BIGINT, KEY kb (b))")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,'xy',10),(2,'Yz',20),(3,'z',30)")
        .unwrap();

    // Captured: LIKE's wildcards, its negation and its escape.
    assert_eq!(
        row_text(session.run("SELECT a FROM t WHERE b LIKE 'x%'")),
        [["1"]]
    );
    assert_eq!(
        row_text(session.run("SELECT a FROM t WHERE b LIKE '%y%'")),
        [["1"]]
    );
    assert_eq!(
        row_text(session.run("SELECT a FROM t WHERE b LIKE 'x_'")),
        [["1"]]
    );
    assert_eq!(
        row_text(session.run("SELECT a FROM t WHERE b NOT LIKE 'x%'")),
        [["2"], ["3"]]
    );
    assert_eq!(row_text(session.run(r"SELECT 'a%b' LIKE 'a\%b'")), [["1"]]);
    // `b` is covered by `kb(b)`, so this reads the whole INDEX, and the rows
    // therefore leave in index-key order rather than handle order. Captured
    // (v8.5 `gorun`), which is what fixes the order this used to assert:
    //
    // ```text
    // explain SELECT b FROM t WHERE b LIKE '%'
    //   IndexFullScan_8  cop[tikv]  table:t, index:kb(b)  keep order:false, stats:pseudo
    // SELECT group_concat(b) FROM t WHERE b LIKE '%'   ->  Yz,xy,z
    // SELECT group_concat(a) FROM t WHERE b LIKE '%'   ->  2,1,3
    // ```
    assert_eq!(
        row_text(session.run("SELECT b FROM t WHERE b LIKE '%'")),
        [["Yz"], ["xy"], ["z"]]
    );

    // Captured: BETWEEN is inclusive, and its negation is the complement.
    assert_eq!(
        row_text(session.run("SELECT a FROM t WHERE c BETWEEN 10 AND 20")),
        [["1"], ["2"]]
    );
    assert_eq!(
        row_text(session.run("SELECT a FROM t WHERE c NOT BETWEEN 10 AND 20")),
        [["3"]]
    );

    // Captured: the searched CASE, the simple CASE, a NULL condition
    // (which is not a match), and a missing ELSE (which is NULL).
    assert_eq!(
        row_text(session.run("SELECT a, CASE WHEN c > 15 THEN 'hi' ELSE 'lo' END FROM t")),
        [["1", "lo"], ["2", "hi"], ["3", "hi"]]
    );
    assert_eq!(
        row_text(session.run("SELECT CASE c WHEN 10 THEN 'ten' WHEN 20 THEN 'twenty' END FROM t")),
        [["ten"], ["twenty"], ["NULL"]]
    );
    assert_eq!(
        row_text(session.run("SELECT CASE WHEN NULL THEN 'x' ELSE 'y' END")),
        [["y"]]
    );
    assert_eq!(
        row_text(session.run("SELECT CASE WHEN c > 100 THEN 'x' END FROM t")),
        [["NULL"], ["NULL"], ["NULL"]]
    );

    // Captured: the string builtins, including LENGTH counting bytes
    // while CHAR_LENGTH counts characters. Only `b` is read, so this too is
    // a covering read of `kb(b)` and arrives in index order -- captured
    // (v8.5 `gorun`) as `IndexFullScan_6 table:t, index:kb(b)` with
    // `SELECT group_concat(CONCAT(b,'!')) FROM t  ->  Yz!,xy!,z!`.
    assert_eq!(
        row_text(
            session
                .run("SELECT CONCAT(b,'!'), UPPER(b), LOWER(b), LENGTH(b), CHAR_LENGTH(b) FROM t")
        ),
        [
            ["Yz!", "YZ", "yz", "2", "2"],
            ["xy!", "XY", "xy", "2", "2"],
            ["z!", "Z", "z", "1", "1"],
        ]
    );
    assert_eq!(
        row_text(session.run("SELECT LENGTH('héllo'), CHAR_LENGTH('héllo')")),
        [["6", "5"]]
    );

    // Captured: COALESCE and IFNULL over a column and a literal, whose
    // branch types Go merges to one string type.
    assert_eq!(
        row_text(session.run("SELECT COALESCE(NULL, b), IFNULL(b,'n'), IFNULL(NULL,'n') FROM t")),
        // Index order again: only `b` is read, so `kb(b)` covers.
        [["Yz", "Yz", "n"], ["xy", "xy", "n"], ["z", "z", "n"],]
    );

    // Captured: DATABASE() and its SCHEMA() synonym report the current
    // database, and VERSION() reports the same string as @@version.
    assert_eq!(
        row_text(session.run("SELECT DATABASE(), SCHEMA()")),
        [["test", "test"]]
    );
    let version = match session.run("SELECT VERSION()").unwrap() {
        StmtResult::Rows(rows) => datum_text(&rows[0][0]).unwrap(),
        other => panic!("expected rows, got {other:?}"),
    };
    assert_eq!(version, session.vars().get_system("version").unwrap());
    assert!(version.contains("TiDB"), "{version}");
    // Captured: with no database selected, DATABASE() is NULL.
    let mut fresh = Session::new();
    fresh.run("DROP DATABASE test").unwrap();
    assert_eq!(row_text(fresh.run("SELECT DATABASE()")), [["NULL"]]);

    // A session with no authenticated user has no `SessionVars.User`: Go's
    // identity builtins error (`builtinCurrentUserSig` / `builtinUserSig`,
    // "Missing session variable when eval builtin"), and `CURRENT_ROLE()`
    // answers NONE (Go's oracle: ERR, then NONE). A front end that
    // authenticates sets the user (see the server's client test).
    let error = session.run("SELECT CURRENT_USER(), USER()").unwrap_err().to_mysql_error();
    assert_eq!((error.code, error.message.as_str()), (1105, "Missing session variable when eval builtin"));
    assert_eq!(row_text(session.run("SELECT CURRENT_ROLE()")), [["NONE"]]);
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("bob", "10.0.0.1", "bob", "%"));
    // Only CURRENT_USER is bound to `currentUserFunctionClass`
    // (`pkg/expression/builtin.go:823`) and so reports the matched grant
    // identity. USER, SESSION_USER and SYSTEM_USER (`:833`, `:840`, `:841`)
    // all share `userFunctionClass`, whose sig returns `LoginString()`.
    assert_eq!(
        row_text(session.run("SELECT CURRENT_USER(), USER(), SESSION_USER(), SYSTEM_USER()")),
        [["bob@%", "bob@10.0.0.1", "bob@10.0.0.1", "bob@10.0.0.1"]]
    );

    // CONNECTION_ID() is Go's `SessionVars.ConnectionID` (0 for a session
    // without one); a session on the store has its testkit connection ID,
    // as Go's does, and a front end's value keeps reporting on later
    // statements.
    session.set_connection_id(42);
    assert_eq!(row_text(session.run("SELECT CONNECTION_ID()")), [["42"]]);
    assert_eq!(row_text(session.run("SELECT CONNECTION_ID()")), [["42"]]);

    // The refusals above are refusals, not wrong answers. (CAST,
    // GROUP_CONCAT, CURRENT_USER, GROUP_CONCAT's inner ORDER BY, and
    // multi-argument GROUP_CONCAT were each this example in turn; all of
    // them work now.) `COUNT(b, a)` without DISTINCT stays refused, but as
    // a parser-level SQL syntax error, not a driver limitation: captured
    // from TiDB, `COUNT(a, b)` is only valid SQL as `COUNT(DISTINCT a,
    // b)` (see `multi_argument_count` below) -- the grammar itself
    // rejects the non-DISTINCT, multi-argument form.
    assert!(session.run("SELECT COUNT(b, a) FROM t").is_err());
}

/// Go `builtinTiDBIsDDLOwnerSig` reads `DDLOwnerPropReader`, which Go's
/// session installs (`dom.DDL().OwnerManager().IsOwner()`): a node that runs
/// its own DDL answers 1 (Go's oracle on its one mock-store node: 1).
/// The statement context shares the session's database name until a `USE`
/// changes it; every statement after the `USE` reports the new one.
#[test]
fn database_follows_use_from_one_statement_to_the_next() {
    let mut session = Session::new();
    session.run("CREATE DATABASE other_db").unwrap();
    assert_eq!(row_text(session.run("SELECT DATABASE()")), [["test"]]);
    session.run("USE other_db").unwrap();
    assert_eq!(row_text(session.run("SELECT DATABASE()")), [["other_db"]]);
    session.run("USE test").unwrap();
    assert_eq!(row_text(session.run("SELECT DATABASE()")), [["test"]]);
}

/// Statement contexts share the session's handles until the session
/// replaces one; the next statement's context then reaches the new one.
#[test]
fn a_replaced_session_handle_reaches_the_next_statement_context() {
    let mut session = Session::new();
    let before = tidb_executor::stmt_ctx_build::ResetContextOfStmt::statement_context(&session, false);
    let regions: std::sync::Arc<dyn tidb_kv::region_map::RegionStore> =
        std::sync::Arc::new(tidb_kv::region_map::LocalRegionStore::default());
    assert!(!std::sync::Arc::ptr_eq(before.region_store(), &regions));
    drop(before);
    session.set_region_store(std::sync::Arc::clone(&regions));
    let after = tidb_executor::stmt_ctx_build::ResetContextOfStmt::statement_context(&session, false);
    assert!(std::sync::Arc::ptr_eq(after.region_store(), &regions));
}

#[test]
fn tidb_is_ddl_owner_reads_the_nodes_ddl_owner() {
    let mut session = Session::new();
    assert_eq!(row_text(session.run("SELECT TIDB_IS_DDL_OWNER()")), [["1"]]);
}

/// `[NOT] REGEXP` through the chunk (table-scan `WHERE`) path, checked
/// against captured TiDB output. Before this test, the chunk rewriter had
/// no `Expr::Regexp` arm, so `SELECT ... WHERE b REGEXP '...'` failed
/// even though the same expression worked as a bare `SELECT`.
#[test]
fn regexp_through_the_chunk_path() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a BIGINT PRIMARY KEY, b VARCHAR(20))")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,'abc'),(2,'xyz'),(3,NULL)")
        .unwrap();

    // Captured: `abc` matches `^a`, `xyz` and the NULL row do not.
    assert_eq!(
        row_text(session.run("SELECT a FROM t WHERE b REGEXP '^a'")),
        [["1"]]
    );
    // Captured: NOT REGEXP is the complement, still excluding the NULL
    // row -- a NULL operand is never TRUE for either polarity.
    assert_eq!(
        row_text(session.run("SELECT a FROM t WHERE b NOT REGEXP '^a'")),
        [["2"]]
    );
    // Captured: a bare SELECT REGEXP still works (the row path this
    // reused already handled it), so both paths agree.
    assert_eq!(row_text(session.run("SELECT 'abc' REGEXP '^a'")), [["1"]]);
    assert_eq!(
        row_text(session.run("SELECT 'abc' NOT REGEXP '^a'")),
        [["0"]]
    );
    // Captured: NULL propagates from either operand.
    assert_eq!(row_text(session.run("SELECT NULL REGEXP '^a'")), [["NULL"]]);
    assert_eq!(
        row_text(session.run("SELECT 'abc' REGEXP NULL")),
        [["NULL"]]
    );
    // Captured: an invalid pattern is a query error, not a NULL/false
    // result -- `[expression:1139]Got error 'error parsing regexp:
    // missing closing ): `(`' from regexp`.
    assert!(session.run("SELECT 'abc' REGEXP '('").is_err());
}

/// `MAKE_SET` regression, checked against mock TiDB. `1|4` evaluates to
/// the UNSIGNED domain, which used to fall through the builtin's
/// `Datum::Int`-only match and answer NULL instead of `'a,c'`.
#[test]
fn make_set_accepts_a_bitwise_or_result() {
    let mut session = Session::new();
    assert_eq!(
        row_text(session.run("SELECT MAKE_SET(1|4,'a','b','c')")),
        [["a,c"]]
    );
    assert_eq!(
        row_text(session.run("SELECT MAKE_SET(0,'a','b','c')")),
        [[""]]
    );
    assert_eq!(
        row_text(session.run("SELECT MAKE_SET(NULL,'a','b','c')")),
        [["NULL"]]
    );
    // A NULL string argument is skipped, not propagated.
    assert_eq!(
        row_text(session.run("SELECT MAKE_SET(1,'a',NULL,'c')")),
        [["a"]]
    );
    // More set bits than strings simply has nothing left to match.
    assert_eq!(
        row_text(session.run("SELECT MAKE_SET(31,'a','b','c')")),
        [["a,b,c"]]
    );
}

/// Go `resolveType4Extremum` takes GREATEST/LEAST's result type from
/// `aggregateType`, and `AggFieldType` does one thing a pairwise rank cannot:
/// a MIXED-SIGN pair of same-width integers is promoted one rank, and
/// LONGLONG's next rank is DECIMAL (`types/field_type.go:77-97`).
///
/// Without it the pair stayed an ETInt signature, whose comparison is signed
/// (`builtinGreatestIntSig.evalInt` is a plain `v > maxv`), so 2^63 read back
/// as a negative and lost to the literal 1 -- and the printed answer was the
/// clamp `9223372036854775807`.
///
/// Every expectation below is TiDB's own answer, captured with `gorun` over
/// `create table g(a bigint unsigned)` holding `9223372036854775808`.
#[test]
fn greatest_and_least_promote_a_mixed_sign_integer_pair_to_decimal() {
    let mut session = Session::new();
    session.run("CREATE TABLE g (a BIGINT UNSIGNED)").unwrap();
    session
        .run("INSERT INTO g VALUES (9223372036854775808)")
        .unwrap();
    for (sql, expected) in [
        (
            "SELECT GREATEST(CAST(9223372036854775808 AS UNSIGNED), 1)",
            "9223372036854775808",
        ),
        ("SELECT GREATEST(a, 1) FROM g", "9223372036854775808"),
        ("SELECT GREATEST(a, 5) FROM g", "9223372036854775808"),
        // A NEGATIVE literal is the case the signed comparison happened to
        // get right, so it is not on its own evidence -- it is here because
        // the decimal domain has to keep getting it right.
        ("SELECT GREATEST(a, -1) FROM g", "9223372036854775808"),
        (
            "SELECT LEAST(CAST(9223372036854775808 AS UNSIGNED), 1)",
            "1",
        ),
        // NOT mixed sign: both unsigned, so no promotion and the result
        // stays an unsigned integer.
        ("SELECT GREATEST(a, a) FROM g", "9223372036854775808"),
        // NOT mixed sign the other way: two signed literals stay integers.
        ("SELECT GREATEST(1, 2)", "2"),
    ] {
        assert_eq!(
            scalar_text(&mut session, sql).as_deref(),
            Some(expected),
            "{sql}"
        );
    }
}

/// Go's ETDatetime/ETTimestamp arm of `greatestFunctionClass.getFunction`
/// (`builtin_compare.go:546-553`): when every argument is temporal the
/// signature returns a TIME, cast onto the AGGREGATED temporal type, not
/// text. `builtinGreatestTimeSig.evalTime` stamps the winner with that type
/// on the way out (`res.SetType(resTimeTp)`).
///
/// The all-temporal shape used to fall through to the string signature, which
/// answered `2020-01-01` for `LEAST(date, datetime)` where TiDB answers
/// `2020-01-01 00:00:00`, and made arithmetic on the result a string-operand
/// error.
///
/// Captured with `gorun` over
/// `create table td(d date, dt datetime, ts timestamp, tm time)` holding
/// `2020-01-01` / `2020-01-01 10:00:00` / `2020-01-01 10:00:00` / `10:00:00`.
#[test]
fn an_all_temporal_greatest_returns_the_aggregated_temporal_type() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE td (d DATE, dt DATETIME, ts TIMESTAMP, tm TIME)")
        .unwrap();
    session
        .run(
            "INSERT INTO td VALUES \
             ('2020-01-01','2020-01-01 10:00:00','2020-01-01 10:00:00','10:00:00')",
        )
        .unwrap();
    for (sql, expected) in [
        ("SELECT GREATEST(d, dt) FROM td", "2020-01-01 10:00:00"),
        // The one that MOVED: the DATE is widened to midnight of that day and
        // wins as a DATETIME, so it prints with a time part.
        ("SELECT LEAST(d, dt) FROM td", "2020-01-01 00:00:00"),
        ("SELECT GREATEST(dt, ts) FROM td", "2020-01-01 10:00:00"),
        // ALL DATE: the aggregate stays a DATE and no time part appears.
        ("SELECT GREATEST(d, d) FROM td", "2020-01-01"),
        // A DURATION is its own eval type and stays one.
        ("SELECT GREATEST(tm, tm) FROM td", "10:00:00"),
        // The result is a TIME, so arithmetic on it is numeric rather than a
        // string-operand refusal.
        ("SELECT GREATEST(d, dt) + 0 FROM td", "20200101100000"),
    ] {
        assert_eq!(row_text(session.run(sql))[0][0], expected, "{sql}");
    }
}

/// Go's `argTp := resTp` (`builtin_compare.go:504`): GREATEST/LEAST compare in
/// the domain the ARGUMENT TYPES aggregate to, which is fixed before any value
/// exists. Reading the domain off the runtime datum instead answers a
/// different question for every argument whose declared type and datum
/// disagree about a domain -- an ENUM, a SET and a BIT are all such arguments,
/// and each one used to compare as a NUMBER against its ordinal.
///
/// Every expectation is captured with `gorun` over
/// `create table q(e1 enum('{}','[1]','x'), e2 enum('a','b','!'),
/// s1 set('a','b','c'), s2 set('a','b','c'), b64 bit(64), tm time,
/// tm100 time, tm20 time)`
/// holding `'{}'` / `'!'` / `'b'` / `'a'` / `9007199254740993` / `'10:00:00'` /
/// `'100:00:00'` / `'20:00:00'`.
#[test]
fn greatest_and_least_compare_in_the_aggregated_argument_domain() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE q (e1 ENUM('{}','[1]','x'), e2 ENUM('a','b','!'), \
             s1 SET('a','b','c'), s2 SET('a','b','c'), b64 BIT(64), tm TIME, \
             tm100 TIME, tm20 TIME)",
        )
        .unwrap();
    session
        .run(
            "INSERT INTO q VALUES \
             ('{}','!','b','a',9007199254740993,'10:00:00','100:00:00','20:00:00')",
        )
        .unwrap();
    for (sql, expected) in [
        // An ENUM beside an integer aggregates to a string kind, so the `2` is
        // stringified and the NAMES are compared. `'{}'` is ordinal 1 but
        // sorts ABOVE `'2'`, so both answers invert between the two domains.
        ("SELECT GREATEST(e1, 2) FROM q", "{}"),
        ("SELECT LEAST(e1, 2) FROM q", "2"),
        // The MIRROR of that boundary, so the fix cannot be a blanket
        // inversion: `'!'` is ordinal 3 -- ABOVE the literal 2 -- and sorts
        // BELOW `'2'`. The ordinal domain and the name domain disagree here in
        // the opposite direction, and TiDB still answers by name.
        ("SELECT GREATEST(e2, 2) FROM q", "2"),
        ("SELECT LEAST(e2, 2) FROM q", "!"),
        // The EQUAL-ordinal boundary: set member `'b'` has ordinal 2, exactly
        // the literal, so an ordinal comparison finds a tie and keeps the
        // first argument for BOTH -- which is right for GREATEST by accident
        // and wrong for LEAST.
        ("SELECT GREATEST(s1, 2) FROM q", "b"),
        ("SELECT LEAST(s1, 2) FROM q", "2"),
        ("SELECT GREATEST(s2, 2) FROM q", "a"),
        ("SELECT LEAST(s2, 2) FROM q", "2"),
        // A BIT is NOT a string kind: it aggregates into the numeric domain
        // and must keep comparing as a number.
        ("SELECT GREATEST(b64, 2) FROM q", "9007199254740993"),
        ("SELECT LEAST(b64, 2) FROM q", "2"),
        // 2^53 and 2^53+1 are the SAME f64, so a numeric domain that rounds
        // through a double cannot separate them.
        (
            "SELECT GREATEST(b64, 9007199254740992) FROM q",
            "9007199254740993",
        ),
        (
            "SELECT LEAST(b64, 9007199254740992) FROM q",
            "9007199254740992",
        ),
        // OVER-APPLICATION guard. A DURATION aggregate is Go's ETDuration arm,
        // not a string one: sending everything that is neither a number nor a
        // date through the string signature would make this arithmetic a
        // string-operand read of `10:00:00` instead of `100000`.
        ("SELECT GREATEST(tm, tm) + 0 FROM q", "100000"),
        // The same guard where the DECLARED result type cannot cover for it.
        // A duration result column casts a stray string answer straight back
        // into a duration, so it hides a wrong domain unless the two domains
        // ORDER the values differently: `100:00:00` is the larger duration and
        // `20:00:00` is the larger text.
        ("SELECT GREATEST(tm100, tm20) FROM q", "100:00:00"),
        ("SELECT LEAST(tm100, tm20) FROM q", "20:00:00"),
        // The ETString return type is Go's `mysql.TypeVarString`, never an
        // argument's ENUM/SET code -- an ENUM result column declares a
        // name/value cell that `builtinGreatestStringSig`'s plain string
        // cannot fill.
        ("SELECT GREATEST(e1, e1) FROM q", "{}"),
        ("SELECT LEAST(s1, s1) FROM q", "b"),
        // Two DIFFERENT enums aggregate to a VARCHAR, and their ordinals (1
        // and 3) rank the opposite way from their names.
        ("SELECT GREATEST(e1, e2) FROM q", "{}"),
        ("SELECT LEAST(e1, e2) FROM q", "!"),
    ] {
        assert_eq!(row_text(session.run(sql))[0][0], expected, "{sql}");
    }
}

/// Go's `else if resTp == types.ETJson { ...; argTp = types.ETString; resTp =
/// types.ETString }` (`builtin_compare.go:508-512`): a JSON aggregate is the
/// one eval type GREATEST/LEAST refuse to compare in their own domain -- they
/// warn and compare the RENDERED TEXT instead.
///
/// The fixture is chosen so the two domains disagree: as text `'9'` is above
/// `'10'`, as numbers it is below. Captured with `gorun` over
/// `create table jt(a json, b json)` holding `'10'` and `'9'`:
/// `greatest(a,b)` is `9` and `least(a,b)` is `10`.
#[test]
fn a_json_greatest_compares_the_rendered_text() {
    let mut session = Session::new();
    session.run("CREATE TABLE jt (a JSON, b JSON)").unwrap();
    session.run("INSERT INTO jt VALUES ('10','9')").unwrap();
    for (sql, expected) in [
        ("SELECT GREATEST(a, b) FROM jt", "9"),
        ("SELECT LEAST(a, b) FROM jt", "10"),
    ] {
        assert_eq!(row_text(session.run(sql))[0][0], expected, "{sql}");
    }
}

/// `fieldTimeType` is read off the AGGREGATE, not off the arriving times:
/// `builtinGreatestTimeSig`'s `cmpAsDate` is
/// `aggType.GetType() == mysql.TypeDate`, and the winner is converted to that
/// type on the way out.
///
/// An expression can carry a DATETIME type while every value it produces is a
/// pure DATE -- `IFNULL(d, dt)` is exactly that, since `InferType4ControlFuncs`
/// merges the two branches but the branch that runs is the DATE one. The two
/// rules answer differently there and only the aggregate's is TiDB's.
///
/// Captured with `gorun` over `create table td(d date, dt datetime, j json)`
/// holding `2020-01-01` / `2020-01-01 10:00:00` / `[1]`.
#[test]
fn the_temporal_greatest_result_type_follows_the_aggregate_not_the_values() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE td (d DATE, dt DATETIME, j JSON)")
        .unwrap();
    session
        .run("INSERT INTO td VALUES ('2020-01-01','2020-01-01 10:00:00','[1]')")
        .unwrap();
    for (sql, expected) in [
        // Both values are `2020-01-01`, both datum kinds are DATE -- and the
        // aggregate is still a DATETIME, so the answer carries a time part.
        (
            "SELECT GREATEST(d, IFNULL(d, dt)) FROM td",
            "2020-01-01 00:00:00",
        ),
        (
            "SELECT LEAST(d, IFNULL(d, dt)) FROM td",
            "2020-01-01 00:00:00",
        ),
        (
            "SELECT GREATEST(d, COALESCE(d, dt)) FROM td",
            "2020-01-01 00:00:00",
        ),
        // A JSON argument beside a DATE does NOT aggregate to JSON: JSON
        // merges with anything else to a VARCHAR, which is why Go's ETJson
        // arm and its compare-as-time arm can never both apply. Here the DATE
        // selects the compare-as-date signature and `[1]` -- which does not
        // parse -- keeps its own text and wins on `[` sorting above `2`.
        ("SELECT GREATEST(j, d) FROM td", "[1]"),
        ("SELECT LEAST(j, d) FROM td", "2020-01-01"),
        // The temporal scan PREFERS a DATETIME argument over a DATE one
        // wherever they sit in the list, so a string beside both compares as
        // a DATETIME. Taking the first temporal instead would parse all three
        // as DATEs and collapse them onto the same day.
        (
            "SELECT GREATEST(d, dt, '2020-01-01 05:00:00') FROM td",
            "2020-01-01 10:00:00",
        ),
        (
            "SELECT LEAST(d, dt, '2020-01-01 05:00:00') FROM td",
            "2020-01-01 00:00:00",
        ),
    ] {
        assert_eq!(row_text(session.run(sql))[0][0], expected, "{sql}");
    }
}

/// A `DATE 'lit'` / `TIMESTAMP 'lit'` is TEMPORALLY TYPED, exactly like a
/// column of that type -- Go's `dateLiteralFunctionClass.getFunction` calls
/// `setDecimalAndFlenForDate` and its timestamp twin
/// `setDecimalAndFlenForDatetime(tm.Fsp())` -- so `resolveType4Extremum` sees
/// it and every one of these answers changes with it.
///
/// The literal used to fold to a VarString, which made a literal invisible
/// where a COLUMN of the same type was not. The first two rows below are the
/// trap: when the literal happens to WIN, a string compare prints the same
/// text and the bug is invisible; only a row where a NUMBER wins shows it.
///
/// Recorded oracle (`tests/integrationtest/r/expression/issues.result`, the
/// `TestIssue38736`/`greatest` block) for the four SELECTs; the two arithmetic
/// rows are captured with `gorun` and are the pure TYPE proof -- a VarString
/// operand would be read as the leading `2020`, not as the packed number.
///
/// ```text
/// select date '2020-01-01' + 0, timestamp '2020-01-01 10:00:00.5' + 0
///   RS:20200101|20200101100000.5
/// ```
#[test]
fn a_temporal_literal_is_typed_where_a_column_of_that_type_is() {
    let mut session = Session::new();
    for (sql, expected) in [
        // The literal WINS: a string compare prints the same text, so this
        // row alone cannot tell the two rules apart.
        (
            "SELECT GREATEST(date '2005-05-05', 20010101, 20040404, 20030303)",
            "2005-05-05",
        ),
        // A NUMBER wins, and only the typed literal reformats it as a date.
        (
            "SELECT GREATEST(date '1995-05-05', 19910101, 20050505, 19930303)",
            "2005-05-05",
        ),
        (
            "SELECT GREATEST(date'101001', '19990329', 120101)",
            "2012-01-01",
        ),
        // Two literals: `AggFieldType(TypeDate, TypeDatetime)` widens the
        // winning DATE onto midnight rather than printing it bare.
        (
            "SELECT GREATEST(date '21000101', timestamp '2069-12-31 12:00:00')",
            "2100-01-01 00:00:00",
        ),
        ("SELECT date '2020-01-01' + 0", "20200101"),
        (
            "SELECT timestamp '2020-01-01 10:00:00.5' + 0",
            "20200101100000.5",
        ),
    ] {
        assert_eq!(row_text(session.run(sql))[0][0], expected, "{sql}");
    }
}

/// Go's ETDatetime GREATEST/LEAST arm CASTS its arguments before comparing
/// them (`newBaseBuiltinFuncWithTp(ctx, funcName, args, resTp, argTps...)`
/// wraps each in `WrapWithCastAsTime`), and a DURATION's cast is
/// `builtinCastDurationAsTimeSig`: `ConvertToTimeWithTimestamp` mixes the
/// elapsed time into the calendar date of the STATEMENT TIMESTAMP, in the
/// SESSION's zone. `AggFieldType(TypeTime, TypeDatetime)` is `TypeDatetime`,
/// so a `time` column beside a `TIMESTAMP 'lit'` lands here.
///
/// The boundary that matters is which argument WINS. The recorded corpus only
/// has the literal winning (`greatest(c, timestamp '2069-12-31 12:00:00')`),
/// and every wrong conversion still answers 2069 there. These rows put the
/// DURATION on the winning side, where the converted date is the printed
/// answer -- and then move the session zone across the date line, where a
/// conversion done in UTC prints the same day for both.
///
/// Captured with `gorun`, statement clock pinned so the answer is stable:
///
/// ```text
/// SET timestamp=UNIX_TIMESTAMP('2011-11-01 17:48:00');   -- 09:48:00Z
/// create table td(tm time); insert into td values('10:00:00');
/// select greatest(tm, timestamp '2000-01-01 00:00:00')     2011-11-01 10:00:00
/// least   (tm, timestamp '2000-01-01 00:00:00')            2000-01-01 00:00:00
/// greatest(tm, date '2000-01-01')                          2011-11-01 10:00:00
/// greatest(tm, timestamp '2000-01-01 00:00:00.5')          2011-11-01 10:00:00
/// least   (tm, timestamp '2000-01-01 00:00:00.5')          2000-01-01 00:00:00.5
/// time_zone='+13:00'  greatest(tm, timestamp '2000-01-01 00:00:00')
///                                                          2011-11-01 10:00:00
/// time_zone='-11:00'  same statement                       2011-10-31 10:00:00
/// ```
#[test]
fn a_duration_beside_a_temporal_literal_lands_on_the_statement_date() {
    let mut session = Session::new();
    session.run("CREATE TABLE td (tm TIME)").unwrap();
    session.run("INSERT INTO td VALUES ('10:00:00')").unwrap();
    // 2011-11-01 17:48:00 at +08:00, the zone the capture ran under.
    session.run("SET timestamp = 1320140880").unwrap();
    for (sql, expected) in [
        (
            "SELECT GREATEST(tm, timestamp '2000-01-01 00:00:00') FROM td",
            "2011-11-01 10:00:00",
        ),
        (
            "SELECT LEAST(tm, timestamp '2000-01-01 00:00:00') FROM td",
            "2000-01-01 00:00:00",
        ),
        (
            "SELECT GREATEST(tm, date '2000-01-01') FROM td",
            "2011-11-01 10:00:00",
        ),
        (
            "SELECT GREATEST(tm, timestamp '2000-01-01 00:00:00.5') FROM td",
            "2011-11-01 10:00:00",
        ),
        // The LITERAL's own fsp survives the compare and is printed.
        (
            "SELECT LEAST(tm, timestamp '2000-01-01 00:00:00.5') FROM td",
            "2000-01-01 00:00:00.5",
        ),
    ] {
        assert_eq!(row_text(session.run(sql))[0][0], expected, "{sql}");
    }
    // The same instant, two zones on opposite sides of the date line: the
    // calendar day is the SESSION's, not UTC's.
    let sql = "SELECT GREATEST(tm, timestamp '2000-01-01 00:00:00') FROM td";
    session.run("SET time_zone = '+13:00'").unwrap();
    assert_eq!(row_text(session.run(sql))[0][0], "2011-11-01 10:00:00");
    session.run("SET time_zone = '-11:00'").unwrap();
    assert_eq!(row_text(session.run(sql))[0][0], "2011-10-31 10:00:00");
}

/// A YEAR argument NEVER selects GREATEST/LEAST's temporal signature, whatever
/// it stands beside. Go's own merge table settles it: `mysql.TypeYear` against
/// `TypeTimestamp`, `TypeDate`, `TypeTime` and `TypeDatetime` is
/// `mysql.TypeVarchar` in every direction (`types/field_type.go`'s
/// `fieldTypeMergeRules`), so the aggregate is a string kind and the
/// compare-as-time signature runs -- where `2019` does not parse as a time and
/// keeps its own text, sorting lexically.
///
/// This is the measurement that lets `extremum_time` pass NO source type into
/// its argument cast: the YEAR distinction is the ONLY thing that cast reads a
/// source type for, and no YEAR can reach it.
///
/// Captured with `gorun` over `create table ty(y year, dt datetime)` holding
/// `2019` / `2020-01-01 10:00:00`:
///
/// ```text
/// greatest(y, dt)                             2020-01-01 10:00:00
/// least   (y, dt)                             2019
/// greatest(y, timestamp '2018-01-01 00:00:00')  2019
/// least   (y, timestamp '2018-01-01 00:00:00')  2018-01-01 00:00:00
/// greatest(y, date '2018-01-01')                2019
/// least   (y, date '2018-01-01')                2018-01-01
/// cast(y as datetime)                         2019-00-00 00:00:00
/// ```
///
/// The last row is the contrast: the CAST does convert a YEAR, and would have
/// answered `2019-00-00 00:00:00` inside GREATEST too had the signature ever
/// routed one there.
#[test]
fn a_year_never_reaches_the_temporal_greatest_signature() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE ty (y YEAR, dt DATETIME)")
        .unwrap();
    session
        .run("INSERT INTO ty VALUES (2019, '2020-01-01 10:00:00')")
        .unwrap();
    for (sql, expected) in [
        ("SELECT GREATEST(y, dt) FROM ty", "2020-01-01 10:00:00"),
        ("SELECT LEAST(y, dt) FROM ty", "2019"),
        (
            "SELECT GREATEST(y, timestamp '2018-01-01 00:00:00') FROM ty",
            "2019",
        ),
        (
            "SELECT LEAST(y, timestamp '2018-01-01 00:00:00') FROM ty",
            "2018-01-01 00:00:00",
        ),
        ("SELECT GREATEST(y, date '2018-01-01') FROM ty", "2019"),
        ("SELECT LEAST(y, date '2018-01-01') FROM ty", "2018-01-01"),
        ("SELECT CAST(y AS DATETIME) FROM ty", "2019-00-00 00:00:00"),
    ] {
        assert_eq!(row_text(session.run(sql))[0][0], expected, "{sql}");
    }
}

/// The miscellaneous and encryption builtins whose bodies were already ported
/// and unit-tested in `tidb_expr::builtin_ext::{misc,crypto}`, but which live
/// SQL could not reach because `builtin_return_type` had no arm for their
/// names -- the rewriter's gate is the ONLY one, and a miss there is a hard
/// client error with no AST fallback.
///
/// Every expected value is a Go capture (`goeval`, one expression per line):
///
/// ```text
/// password('x')                                        STR:*B69027D44F6E5EDC07F1AEAD1477967B16F28227
/// md5('a')                                             STR:0cc175b9c0f1b6a831c399e269772661
/// tidb_shard(1)                                        UINT:214
/// vitess_hash(123)                                     UINT:1155070131015363447
/// hex(uuid_to_bin('6ccd780c-...-5b8c656024db'))        STR:6CCD780CBABA102695645B8C656024DB
/// bin_to_uuid(unhex('6CCD780C...5B8C656024DB'))        STR:6ccd780c-baba-1026-9564-5b8c656024db
/// uuid_timestamp('6ccd780c-...-5b8c656024db')          DEC:-11129156903.290674
/// name_const('a',5)                                    INT:5
/// hex(encode('abc','k'))                               STR:ED1DFA
/// uncompressed_length(unhex('08000000789C4A84...0DAC0309'))  INT:8
/// uncompress(unhex('08000000789C4A84...0DAC0309'))           STR:aaaaaaaa
/// ```
#[test]
fn misc_and_encryption_builtins_reach_live_sql() {
    let mut session = Session::new();
    // The payload below is exactly what Go's `COMPRESS('aaaaaaaa')` emits
    // (captured: `select hex(compress('aaaaaaaa'))`): a four-byte
    // little-endian original length (8) followed by the zlib stream. COMPRESS
    // itself now has independent round-trip coverage below; this fixed Go
    // vector keeps the inverse functions interoperable with Go output.
    const COMPRESSED_AAAAAAAA: &str = "08000000789C4A840240000000FFFF0DAC0309";
    for (sql, expected) in [
        ("SELECT NAME_CONST('a', 5)", "5"),
        (
            "SELECT HEX(UUID_TO_BIN('6ccd780c-baba-1026-9564-5b8c656024db'))",
            "6CCD780CBABA102695645B8C656024DB",
        ),
        (
            "SELECT BIN_TO_UUID(UNHEX('6CCD780CBABA102695645B8C656024DB'))",
            "6ccd780c-baba-1026-9564-5b8c656024db",
        ),
        (
            "SELECT UUID_TIMESTAMP('6ccd780c-baba-1026-9564-5b8c656024db')",
            "-11129156903.290674",
        ),
        ("SELECT TIDB_SHARD(1)", "214"),
        ("SELECT VITESS_HASH(123)", "1155070131015363447"),
        (
            "SELECT PASSWORD('x')",
            "*B69027D44F6E5EDC07F1AEAD1477967B16F28227",
        ),
        ("SELECT HEX(ENCODE('abc', 'k'))", "ED1DFA"),
        ("SELECT DECODE(ENCODE('abc', 'k'), 'k')", "abc"),
        ("SELECT MD5('a')", "0cc175b9c0f1b6a831c399e269772661"),
    ] {
        assert_eq!(row_text(session.run(sql))[0][0], expected, "{sql}");
    }
    assert_eq!(
        row_text(session.run(&format!(
            "SELECT UNCOMPRESSED_LENGTH(UNHEX('{COMPRESSED_AAAAAAAA}'))"
        )))[0][0],
        "8"
    );
    assert_eq!(
        row_text(session.run(&format!(
            "SELECT UNCOMPRESS(UNHEX('{COMPRESSED_AAAAAAAA}'))"
        )))[0][0],
        "aaaaaaaa"
    );

    assert_eq!(
        row_text(session.run("SELECT HEX(AES_ENCRYPT('pingcap', '1234567890123456'))"))[0][0],
        "697BFE9B3F8C2F289DD82C88C7BC95C4"
    );
}

/// `COMPRESS` is a binary-string builtin: its first four bytes carry the
/// original byte length and the remainder is a zlib stream. Exercise it
/// through SQL so return-type inference, binary data, and both inverse
/// functions stay connected.
#[test]
fn compress_round_trips_binary_payloads_through_live_sql() {
    let mut session = Session::new();
    assert_eq!(
        row_text(session.run(
            "SELECT HEX(LEFT(COMPRESS('hello world'), 4)),\
                    UNCOMPRESS(COMPRESS('hello world')),\
                    UNCOMPRESSED_LENGTH(COMPRESS(UNHEX('610062'))),\
                    HEX(UNCOMPRESS(COMPRESS(UNHEX('610062')))),\
                    HEX(COMPRESS('')),\
                    COMPRESS(NULL) IS NULL",
        )),
        [["0B000000", "hello world", "3", "610062", "", "1"]]
    );
}

/// `SM3` is TiDB's parser-auth digest exposed as an SQL encryption builtin.
/// Exercise the standard source vector through the full rewrite/evaluation
/// path, including NULL propagation.
#[test]
fn sm3_hash_reaches_live_sql() {
    let mut session = Session::new();
    assert_eq!(
        row_text(session.run("SELECT SM3('abc'), SM3(NULL) IS NULL")),
        [[
            "66c7f0f462eeedd9d1f2d46bdc10e4e24167c4875cf2f7a2297da02b8f4ba8e0",
            "1",
        ]]
    );
}

/// `RANDOM_BYTES` is non-deterministic only in value: its length, NULL,
/// binary-string, and range-error contracts are stable SQL behavior.
#[test]
fn random_bytes_reaches_live_sql_with_source_bounds() {
    let mut session = Session::new();
    let StmtOutput::Rows { columns, rows } =
        session.run_with_columns("SELECT RANDOM_BYTES(5)").unwrap()
    else {
        panic!("RANDOM_BYTES must produce a row set")
    };
    assert_eq!(rows[0][0].to_bytes().unwrap().len(), 5);
    let field_type = &columns[0].1;
    assert_eq!(field_type.code(), tidb_datatype::FieldTypeCode::VarString);
    assert_eq!(field_type.flen(), 1024);
    assert_eq!(field_type.charset_name(), "binary");
    assert_eq!(field_type.collation_name(), "binary");
    assert!(field_type.has_flag(tidb_datatype::FieldTypeFlags::BINARY));
    assert!(field_type.has_flag(tidb_datatype::FieldTypeFlags::NOT_NULL));

    assert_eq!(
        row_text(session.run(
            "SELECT LENGTH(RANDOM_BYTES(1)),\
                    LENGTH(RANDOM_BYTES(32)),\
                    LENGTH(RANDOM_BYTES(1024)),\
                    CHAR_LENGTH(RANDOM_BYTES(32)),\
                    RANDOM_BYTES(NULL) IS NULL",
        )),
        [["1", "32", "1024", "32", "1"]]
    );

    session
        .run("CREATE TABLE random_byte_lengths (n BIGINT)")
        .unwrap();
    session
        .run("INSERT INTO random_byte_lengths VALUES (1), (2), (32)")
        .unwrap();
    assert_eq!(
        row_text(session.run("SELECT LENGTH(RANDOM_BYTES(n)) FROM random_byte_lengths ORDER BY n")),
        [["1"], ["2"], ["32"]]
    );

    session
        .run("PREPARE random_bytes_stmt FROM 'SELECT LENGTH(RANDOM_BYTES(3))'")
        .unwrap();
    assert_eq!(row_text(session.run("EXECUTE random_bytes_stmt")), [["3"]]);
    assert_eq!(row_text(session.run("EXECUTE random_bytes_stmt")), [["3"]]);

    for sql in [
        "SELECT RANDOM_BYTES(0)",
        "SELECT RANDOM_BYTES(-1)",
        "SELECT RANDOM_BYTES(1025)",
    ] {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(error.code, 1690, "{sql}");
        assert_eq!(&error.state, b"22003", "{sql}");
        assert_eq!(
            error.message, "length value is out of range in 'random_bytes'",
            "{sql}"
        );
    }

    for sql in ["SELECT RANDOM_BYTES()", "SELECT RANDOM_BYTES(1, 2)"] {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(error.code, 1582, "{sql}");
        assert_eq!(
            error.message,
            "Incorrect parameter count in the call to native function 'random_bytes'",
            "{sql}"
        );
    }
}

/// `AES_ENCRYPT` and `AES_DECRYPT` select their signature from the live
/// `block_encryption_mode` session variable. These are the accepted Go test
/// vectors for every supported mode/key-size pair, exercised through SQL so
/// the session variable, rewriter, evaluator, and binary result all move
/// together.
#[test]
fn aes_modes_reach_live_sql() {
    let mut session = Session::new();
    for (mode, expected) in [
        ("aes-128-ecb", "697BFE9B3F8C2F289DD82C88C7BC95C4"),
        ("aes-192-ecb", "9B139FD002E6496EA2D5C73A2265E661"),
        ("aes-256-ecb", "F80DCDEDDBE5663BDB68F74AEDDB8EE3"),
        ("aes-128-cbc", "2ECA0077C5EA5768A0485AA522774792"),
        ("aes-192-cbc", "516391DB38E908ECA93AAB22870EC787"),
        ("aes-256-cbc", "5D0E22C1E77523AEF5C3E10B65653C8F"),
        ("aes-128-ofb", "0515A36BBF3DE0"),
        ("aes-192-ofb", "FE09DCCF14D458"),
        ("aes-256-ofb", "2E70FCAC0C0834"),
        ("aes-128-cfb", "0515A36BBF3DE0"),
        ("aes-192-cfb", "FE09DCCF14D458"),
        ("aes-256-cfb", "2E70FCAC0C0834"),
    ] {
        session
            .run(&format!("SET block_encryption_mode = '{mode}'"))
            .unwrap();
        let args = if mode.ends_with("-ecb") {
            "'pingcap', '1234567890123456'"
        } else {
            "'pingcap', '1234567890123456', '1234567890123456'"
        };
        assert_eq!(
            row_text(session.run(&format!("SELECT HEX(AES_ENCRYPT({args}))")))[0][0],
            expected,
            "{mode}"
        );
        let decrypt_args = if mode.ends_with("-ecb") {
            format!("UNHEX('{expected}'), '1234567890123456'")
        } else {
            format!("UNHEX('{expected}'), '1234567890123456', '1234567890123456'")
        };
        assert_eq!(
            row_text(session.run(&format!("SELECT AES_DECRYPT({decrypt_args})")))[0][0],
            "pingcap",
            "{mode}"
        );
    }

    for (mode, plain, key, iv, ciphertext, plaintext_hex) in [
        (
            "aes-128-ecb",
            "CONVERT('你好' USING gbk)",
            "'123'",
            None,
            "6AFA9D7BA2C1AED1603E804F75BB0127",
            "C4E3BAC3",
        ),
        (
            "aes-128-ecb",
            "'123'",
            "CONVERT('你好' USING gbk)",
            None,
            "31A2D26529F0E6A38D406379ABD26FA5",
            "313233",
        ),
        (
            "aes-128-ecb",
            "CONVERT('你好' USING gbk)",
            "CONVERT('你好' USING gbk)",
            None,
            "84982910338160D037615D283AD413DE",
            "C4E3BAC3",
        ),
        (
            "aes-128-cbc",
            "CONVERT('你好' USING gbk)",
            "'123'",
            Some("'1234567890123456'"),
            "D4322D091B5DDE0DEB35B1749DA2483C",
            "C4E3BAC3",
        ),
        (
            "aes-128-cbc",
            "'123'",
            "CONVERT('你好' USING gbk)",
            Some("'1234567890123456'"),
            "5A2F8F2C1841CC4E1D1640F1EA2A1A23",
            "313233",
        ),
        (
            "aes-128-cbc",
            "CONVERT('你好' USING gbk)",
            "CONVERT('你好' USING gbk)",
            Some("'1234567890123456'"),
            "61E13E9B00F2E757F4E925D3268227A0",
            "C4E3BAC3",
        ),
    ] {
        session
            .run(&format!("SET block_encryption_mode = '{mode}'"))
            .unwrap();
        let iv_arg = iv.map_or(String::new(), |iv| format!(", {iv}"));
        assert_eq!(
            row_text(session.run(&format!("SELECT HEX(AES_ENCRYPT({plain}, {key}{iv_arg}))")))[0]
                [0],
            ciphertext,
            "{mode}: {plain}, {key}"
        );
        assert_eq!(
            row_text(session.run(&format!(
                "SELECT HEX(AES_DECRYPT(UNHEX('{ciphertext}'), {key}{iv_arg}))"
            )))[0][0],
            plaintext_hex,
            "{mode}: {plain}, {key}"
        );
    }

    session
        .run("SET block_encryption_mode = 'aes-128-ecb'")
        .unwrap();
    for sql in [
        "SELECT AES_ENCRYPT()",
        "SELECT AES_ENCRYPT('pingcap')",
        "SELECT AES_ENCRYPT('pingcap', '123', 'iv', 'extra')",
        "SELECT AES_DECRYPT()",
        "SELECT AES_DECRYPT('cipher')",
        "SELECT AES_DECRYPT('cipher', '123', 'iv', 'extra')",
    ] {
        assert_eq!(
            session.run(sql).unwrap_err().to_mysql_error().code,
            1582,
            "{sql}"
        );
    }
    assert_eq!(
        row_text(session.run("SELECT HEX(AES_ENCRYPT('pingcap', '123', 1 / 0))"))[0][0],
        "996E0CA8688D7AD20819B90B273E01C6"
    );
    // Go folds the division child while rewriting the call, before the ECB
    // signature ignores the third argument at evaluation time. Both warnings
    // therefore survive, in construction/evaluation order.
    assert_eq!(session.warnings().len(), 2);
    assert_eq!(session.warnings()[0].code(), 1365);
    assert_eq!(session.warnings()[1].code(), 1618);
    assert_eq!(session.warnings()[1].message(), "<IV> option ignored");

    for sql in [
        "SELECT AES_ENCRYPT(NULL, 1 / 0)",
        "SELECT AES_DECRYPT(NULL, 1 / 0)",
    ] {
        assert_eq!(row_text(session.run(sql)), [["NULL"]], "{sql}");
        assert_eq!(session.warnings().len(), 1, "{sql}");
        assert_eq!(session.warnings()[0].code(), 1365, "{sql}");
    }

    session
        .run("SET block_encryption_mode = 'aes-128-cbc'")
        .unwrap();
    for sql in [
        "SELECT AES_ENCRYPT(NULL, 1 / 0, 1 / 0)",
        "SELECT AES_DECRYPT(NULL, 1 / 0, 1 / 0)",
    ] {
        assert_eq!(row_text(session.run(sql)), [["NULL"]], "{sql}");
        assert_eq!(session.warnings().len(), 2, "{sql}");
        assert!(session
            .warnings()
            .iter()
            .all(|warning| warning.code() == 1365));
    }
    for sql in [
        "SELECT AES_ENCRYPT('pingcap', NULL, 1 / 0)",
        "SELECT AES_DECRYPT('cipher', NULL, 1 / 0)",
    ] {
        assert_eq!(row_text(session.run(sql)), [["NULL"]], "{sql}");
        assert_eq!(session.warnings().len(), 1, "{sql}");
        assert_eq!(session.warnings()[0].code(), 1365, "{sql}");
    }
    let short_iv = session
        .run("SELECT AES_ENCRYPT('pingcap', '123', 'short')")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(short_iv.code, 1210);
    assert_eq!(
        short_iv.message,
        "The initialization vector supplied to aes_encrypt is too short. Must be at least 16 bytes long"
    );
    assert_eq!(
        session
            .run("SELECT AES_ENCRYPT('pingcap', '123')")
            .unwrap_err()
            .to_mysql_error()
            .code,
        1582
    );
    assert_eq!(
        session
            .run("SELECT AES_DECRYPT('cipher', '123', '1234567890123456', 'extra')")
            .unwrap_err()
            .to_mysql_error()
            .code,
        1582
    );
}

/// A string operand of an arithmetic, bitwise or unary operator, end to end
/// through the chunk tier. `WHERE varchar_col + 0 = ...` is an everyday idiom
/// and used to be a hard statement error.
///
/// Go never lets a string reach an arithmetic signature: each `getFunction`
/// reads `numericContextResultType` (`pkg/expression/builtin_arithmetic.go:80`)
/// for both arguments and `newBaseBuiltinFuncWithTp` wraps every argument in
/// the cast the chosen signature's `argTps` name. A string's numeric context is
/// always `ETReal` (`:94-100`), so the cast is fixed by the OPERATOR: `ETInt`
/// for the bitwise family, `ETDecimal` for `DIV` (unless both sides are
/// already `ETInt`), `ETReal` for everything else.
///
/// Every expectation is a Go capture (`goeval`, one expression per line):
///
/// ```text
/// '3' + 1      FLOAT:4      '3' - 1     FLOAT:2     '3' * 2   FLOAT:6
/// '3' / 2      FLOAT:1.5    '3' div 2   INT:1       '3' % 2   FLOAT:1
/// '3' & 1      UINT:1       '3' | 4     UINT:7      '3' ^ 1   UINT:2
/// '3' << 2     UINT:12      '3.7' + 1   FLOAT:4.7   '3' + 1.5 FLOAT:4.5
/// 1.5 & '3'    UINT:2       'abc' + 1   FLOAT:1     '12abc'+1 FLOAT:13
/// -'3'         FLOAT:-3     +'3'        STR:3       ~'3'      UINT:18446744073709551612
/// '1e3' + 1    FLOAT:1001   '  7 ' + 1  FLOAT:8     '3.7' & 1 UINT:1
/// '3.5' & 1    UINT:1       '-3' & 1    UINT:1      '7.9' div 2 INT:3
/// 'abc' & 1    UINT:0       'abc' div 2 INT:0       '3.7' << 1  UINT:6
/// ```
#[test]
fn string_operands_take_go_s_per_operator_numeric_cast() {
    let mut session = Session::new();
    for (sql, expected) in [
        ("SELECT '3' + 1", "4"),
        ("SELECT '3' - 1", "2"),
        ("SELECT '3' * 2", "6"),
        ("SELECT '3' / 2", "1.5"),
        // DIV takes the DECIMAL cast, so the fraction is truncated, not
        // rounded through a float.
        ("SELECT '3' div 2", "1"),
        ("SELECT '7.9' div 2", "3"),
        // The row that TELLS the DIV cast apart from the ETReal one: a
        // 17-digit string is exact as a DECIMAL and rounds to 1e17 as a
        // double. Captured: `'99999999999999999' div 1` -> 99999999999999999
        // while `'99999999999999999' + 0` -> 100000000000000000.
        ("SELECT '99999999999999999' div 1", "99999999999999999"),
        ("SELECT '99999999999999999' + 0", "100000000000000000"),
        ("SELECT '3' % 2", "1"),
        // The bitwise family takes the INT cast, which is `StrToInt`'s
        // truncating integer prefix -- '3.7' is 3, never a rounded 4.
        ("SELECT '3' & 1", "1"),
        ("SELECT '3' | 4", "7"),
        ("SELECT '3' ^ 1", "2"),
        ("SELECT '3' << 2", "12"),
        ("SELECT '3.7' & 1", "1"),
        ("SELECT '3.5' & 1", "1"),
        ("SELECT '3.7' << 1", "6"),
        ("SELECT '-3' & 1", "1"),
        ("SELECT 'abc' & 1", "0"),
        ("SELECT 'abc' div 2", "0"),
        // A numeric partner promotes through the ordinary hierarchy; only the
        // string is converted here, and the answer still matches Go's
        // cast-both-arguments build.
        ("SELECT '3.7' + 1", "4.7"),
        ("SELECT '3' + 1.5", "4.5"),
        ("SELECT 1.5 & '3'", "2"),
        // The numeric PREFIX rule, including the empty prefix.
        ("SELECT 'abc' + 1", "1"),
        ("SELECT '12abc' + 1", "13"),
        ("SELECT '1e3' + 1", "1001"),
        ("SELECT '  7 ' + 1", "8"),
        // Two strings: an arithmetic operator over them is NOT a collation
        // comparison, so both take the same cast.
        ("SELECT '1231' % '12'", "7"),
        // Unary. UNARY PLUS is not a function class in TiDB at all -- the
        // parser hands the operand back untouched -- so it stays a STRING.
        ("SELECT -'3'", "-3"),
        ("SELECT +'3'", "3"),
        ("SELECT ~'3'", "18446744073709551612"),
    ] {
        assert_eq!(row_text(session.run(sql))[0][0], expected, "{sql}");
    }

    // The truncation warning is worded from the CAST the operator chose, not
    // from the operand: DIV's is DECIMAL where `+`'s is DOUBLE. Captured:
    // `select 'abc' div 2` warns `1292 Truncated incorrect DECIMAL value:
    // 'abc'`.
    let mut warned = Session::new();
    warned.run("SELECT 'abc' div 2").unwrap();
    assert_eq!(
        warned
            .warnings()
            .iter()
            .map(|w| (w.code(), w.message().to_owned()))
            .collect::<Vec<_>>(),
        [(1292, "Truncated incorrect DECIMAL value: 'abc'".to_owned())]
    );
    warned.run("SELECT 'abc' + 2").unwrap();
    assert_eq!(
        warned
            .warnings()
            .iter()
            .map(|w| (w.code(), w.message().to_owned()))
            .collect::<Vec<_>>(),
        [(1292, "Truncated incorrect DOUBLE value: 'abc'".to_owned())]
    );

    // The everyday idiom this unblocks, over a real VARCHAR column.
    session
        .run("CREATE TABLE s (a INT PRIMARY KEY, b VARCHAR(20))")
        .unwrap();
    session
        .run("INSERT INTO s VALUES (1,'10'),(2,'20'),(3,'x')")
        .unwrap();
    assert_eq!(
        row_text(session.run("SELECT a FROM s WHERE b + 0 = 20")),
        [["2"]]
    );
    assert_eq!(
        row_text(session.run("SELECT b + 0 FROM s ORDER BY a")),
        [["10"], ["20"], ["0"]]
    );
}

/// `ADDTIME` over TYPED temporal columns, which is where Go's twelve-way
/// `addTimeFunctionClass.getFunction` switch is actually observable: the
/// same values answer differently depending on whether the column is
/// DATETIME, DATE, TIME or VARCHAR, and a DATETIME second argument makes
/// the whole call NULL.
///
/// Every expected value was captured from a real TiDB session (mock store)
/// running exactly these statements.
#[test]
fn addtime_selects_its_signature_from_the_column_types() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE w(dt DATETIME(3), tm TIME(4), dt6 DATETIME(6), \
             tm6 TIME(6), d0 DATETIME, t0 TIME, dd DATE, s VARCHAR(50))",
        )
        .unwrap();
    session
        .run(
            "INSERT INTO w VALUES('2020-01-01 10:00:00.123','01:02:03.4567',\
             '2020-01-01 10:00:00.123456','01:02:03.456789','2020-01-01 10:00:00',\
             '01:02:03','2020-01-01','2020-01-01 10:00:00')",
        )
        .unwrap();
    let StmtOutput::Rows { columns, .. } = session
        .run_with_columns(
            "SELECT ADDTIME(dt, tm), ADDTIME(tm, tm6), ADDTIME(dd, tm), \
                    SUBTIME(dt, tm) FROM w",
        )
        .unwrap()
    else {
        panic!("typed ADDTIME query did not return rows")
    };
    assert_eq!(columns[0].1.code(), tidb_datatype::FieldTypeCode::Datetime);
    assert_eq!(columns[0].1.flen(), 24);
    assert_eq!(columns[0].1.decimal(), 4);
    assert_eq!(columns[1].1.code(), tidb_datatype::FieldTypeCode::Duration);
    assert_eq!(columns[1].1.flen(), 17);
    assert_eq!(columns[1].1.decimal(), 6);
    assert_eq!(columns[2].1.code(), tidb_datatype::FieldTypeCode::String);
    assert_eq!(columns[2].1.flen(), 26);
    assert_eq!(columns[2].1.decimal(), tidb_datatype::UNSPECIFIED_LENGTH);
    assert_eq!(columns[3].1.code(), tidb_datatype::FieldTypeCode::Datetime);
    for (expr, want) in [
        // DATETIME + TIME: the result's fsp is the DATETIME's own, because
        // the vectorized arm hands `Time.Add` a `Duration{Fsp: -1}`. The
        // microsecond field is exact (`.579789`) and TRUNCATED to print.
        ("addtime(dt, tm)", "2020-01-01 11:02:03.579"),
        ("addtime(dt6, tm6)", "2020-01-01 11:02:03.580245"),
        ("addtime(dt, tm6)", "2020-01-01 11:02:03.579"),
        ("addtime(dt6, tm)", "2020-01-01 11:02:03.580156"),
        ("addtime(d0, tm)", "2020-01-01 11:02:03"),
        ("addtime(dt, t0)", "2020-01-01 11:02:03.123"),
        // DATE + TIME: the DATE reads as midnight and its own fsp is 0, so
        // the DURATION's fsp decides -- the opposite operand from above.
        ("addtime(dd, tm)", "2020-01-01 01:02:03.4567"),
        // TIME + TIME: the larger of the two fsps.
        ("addtime(tm, tm)", "02:04:06.9134"),
        ("addtime(tm, tm6)", "02:04:06.913489"),
        ("addtime(t0, tm)", "02:04:06.4567"),
        ("subtime(dt, tm)", "2020-01-01 08:57:56.666"),
        // A VARCHAR first argument sniffs its own text at RUNTIME, and the
        // VECTORIZED body has no `<digits>-<rest>` guard, so this is the one
        // that differs from the constant-folded spelling (which is NULL).
        ("addtime(s, s)", "2020-01-01 20:00:00"),
        ("addtime(s, tm)", "2020-01-01 11:02:03.456700"),
    ] {
        assert_eq!(
            row_text(session.run(&format!("SELECT {expr} FROM w"))),
            [[want]],
            "{expr}"
        );
    }
    // Every `...Null` signature: a DATETIME/TIMESTAMP second argument.
    for expr in [
        "addtime(dt, dt)",
        "addtime(dd, dt)",
        "addtime(tm, dt)",
        "addtime(s, dt)",
    ] {
        assert_eq!(
            session.run(&format!("SELECT {expr} FROM w")).unwrap(),
            StmtResult::Rows(vec![vec![Datum::Null]]),
            "{expr}"
        );
    }
}

#[test]
fn timestamp_returns_native_datetime() {
    let mut session = Session::new();
    let StmtOutput::Rows { columns, rows, .. } = session
        .run_with_columns(
            "SELECT TIMESTAMP('2024-01-02 03:04:05.123'), \
                    TIMESTAMP('2024-01-02 03:04:05.123', '00:00:00.000456')",
        )
        .unwrap()
    else {
        panic!("TIMESTAMP did not return rows")
    };
    assert_eq!(columns[0].1.code(), tidb_datatype::FieldTypeCode::Datetime);
    assert_eq!(columns[0].1.flen(), 23);
    assert_eq!(columns[0].1.decimal(), 3);
    assert_eq!(columns[1].1.code(), tidb_datatype::FieldTypeCode::Datetime);
    assert_eq!(columns[1].1.flen(), 26);
    assert_eq!(columns[1].1.decimal(), 6);
    assert_eq!(
        rows.into_iter()
            .map(|row| row
                .into_iter()
                .map(|value| value.sql_string().unwrap())
                .collect())
            .collect::<Vec<Vec<_>>>(),
        [["2024-01-02 03:04:05.123", "2024-01-02 03:04:05.123456"]]
    );
}

/// With `tidb_sysdate_is_now=OFF`, `SYSDATE` calls `time.Now()` per
/// evaluation while `NOW` returns the fixed statement timestamp.
#[test]
fn sysdate_reads_the_wall_clock_and_not_the_statement_timestamp() {
    let mut session = Session::new();
    session.run("SET time_zone = '+00:00'").unwrap();
    session.run("SET timestamp = 1").unwrap();
    session.run("SET tidb_sysdate_is_now = OFF").unwrap();
    let StmtOutput::Rows { columns, rows, .. } = session
        .run_with_columns("SELECT SYSDATE(), SYSDATE(3), SYSDATE() = NOW()")
        .unwrap()
    else {
        panic!("SYSDATE did not produce rows")
    };
    assert_eq!(columns[0].1.code(), tidb_datatype::FieldTypeCode::Datetime);
    assert_eq!(columns[0].1.flen(), 19);
    assert_eq!(columns[0].1.decimal(), 0);
    assert_eq!(columns[1].1.code(), tidb_datatype::FieldTypeCode::Datetime);
    assert_eq!(columns[1].1.flen(), 23);
    assert_eq!(columns[1].1.decimal(), 3);
    let text = |value: &Datum| match value {
        Datum::Time(value) => value.to_string(),
        other => panic!("SYSDATE did not produce a datetime: {other:?}"),
    };
    let plain = text(&rows[0][0]);
    let with_fsp = text(&rows[0][1]);
    assert_eq!(plain.len(), 19, "SYSDATE() width: {plain}");
    assert_eq!(with_fsp.len(), 23, "SYSDATE(3) width: {with_fsp}");
    assert_eq!(&with_fsp[19..20], ".", "SYSDATE(3) fraction: {with_fsp}");
    assert_eq!(rows[0][2], Datum::Int(0));
}

#[test]
fn sysdate_is_now_uses_the_statement_clock() {
    let mut session = Session::new();
    session.run("SET time_zone = '+00:00'").unwrap();
    session.run("SET timestamp = 1700000000.654321").unwrap();
    session.run("SET tidb_sysdate_is_now = ON").unwrap();

    assert_eq!(
        row_text(session.run("SELECT SYSDATE(), NOW(), SYSDATE(3), NOW(3), SYSDATE(6), NOW(6)")),
        [[
            "2023-11-14 22:13:20",
            "2023-11-14 22:13:20",
            "2023-11-14 22:13:20.654",
            "2023-11-14 22:13:20.654",
            "2023-11-14 22:13:20.654320",
            "2023-11-14 22:13:20.654320",
        ]]
    );

    session.run("CREATE TABLE t (ts DATETIME(6))").unwrap();
    session.run("INSERT INTO t VALUES (SYSDATE(6))").unwrap();
    assert_eq!(
        row_text(session.run("SELECT ts FROM t")),
        [["2023-11-14 22:13:20.654320"]]
    );

    session.run("SET tidb_sysdate_is_now = OFF").unwrap();
    assert_eq!(row_text(session.run("SELECT SYSDATE() = NOW()")), [["0"]]);
}

/// Go `builtinConvSig.evalString`: a BIT argument -- which
/// `convFunctionClass` casts to a (binary) string -- is read by its bits
/// (expression/builtin's `conv(b, 2, 2)`), as is an explicit binary cast of
/// one; `CAST(b AS CHAR)` first casts the BIT to binary
/// (`castAsStringFunctionClass`), so CONV reads its text.
#[test]
fn conv_reads_a_bit_argument_by_its_bits() {
    let mut session = Session::new();
    session.run("create table bit(b bit(10))").unwrap();
    session
        .run("insert into bit values (0b0000010101), (NULL), (0b1111111111), (0b0000100000)")
        .unwrap();
    assert_eq!(
        row_text(session.run("select conv(b, 2, 2) from `bit`")),
        [["10101"], ["NULL"], ["1111111111"], ["100000"]]
    );
    assert_eq!(
        row_text(session.run("select conv(cast(b as binary), 2, 10) from `bit` limit 1")),
        [["21"]]
    );
    assert_eq!(
        row_text(session.run("select conv(cast(b as char), 2, 10) from `bit` limit 1")),
        [["0"]]
    );
}

/// Go `convFunctionClass` casts its first argument to a string, and
/// `builtinConvSig.evalString` reads a binary literal, or the argument under
/// that cast when it is hybrid-typed or a binary literal, by its bits; an
/// ENUM is a string already and is read as its text. Captured from Go.
#[test]
fn conv_reads_hybrid_and_binary_literal_arguments_through_the_class_cast() {
    let mut session = Session::new();
    session
        .run("create table t(b bit(8), e enum('a','b'), s varchar(10), i int)")
        .unwrap();
    session.run("insert into t values (b'1010', 'b', '1010', 10)").unwrap();
    assert_eq!(
        row_text(session.run(
            "select conv(b, 2, 10), conv(b,10,2), conv(b'1010',2,10), conv(0x0a,10,2), \
             conv(e,10,2), conv(s,2,10), conv(i,10,2), conv(b+0,10,2) from t"
        )),
        [["10", "1010", "10", "1010", "0", "10", "1010", "1010"]]
    );
    assert_eq!(
        row_text(session.run(
            "select conv(b'1010'+0,10,2), conv(cast(b as char),2,10), conv(x'31303130',2,10) from t"
        )),
        [["1010", "0", "825241904"]]
    );
}

/// Go `randFunctionClass` and `calculateDecimal4RoundAndTruncate` ask whether
/// the cast argument is a `*Constant`, and that cast's 1292 is raised once.
/// Captured from Go.
#[test]
fn a_constant_seed_or_scale_is_cast_once() {
    let mut session = Session::new();
    assert_eq!(row_text(session.run("select rand('1.5x') is not null")), [["1"]]);
    assert_eq!(
        row_text(session.run("show warnings")),
        [["Warning", "1292", "Truncated incorrect INTEGER value: '1.5x'"]]
    );
    assert_eq!(row_text(session.run("select round(3.14, '2x')")), [["3.14"]]);
    assert_eq!(
        row_text(session.run("show warnings")),
        [["Warning", "1292", "Truncated incorrect INTEGER value: '2x'"]]
    );
    assert_eq!(row_text(session.run("select rand(1) = rand(1)")), [["1"]]);
}

/// Go `builtinRandSig` owns the generator a constant argument seeded, so the
/// rows of one statement walk one sequence. Captured from Go.
#[test]
fn rand_of_a_constant_seed_walks_one_sequence_over_the_rows() {
    let mut session = Session::new();
    session.run("create table t(a int)").unwrap();
    session.run("insert into t values (1),(2),(3)").unwrap();
    let mut rows = row_text(session.run("select rand(1) from t"));
    rows.sort();
    assert_eq!(
        rows,
        [["0.1418603212962489"], ["0.40540353712197724"], ["0.8716141803857071"]]
    );
}

/// Go `builtinInetAtonSig` and `builtinInet6AtonSig`: `vecEval*` answers NULL for an address
/// `net.ParseIP` rejects, `evalString` answers `errWrongValueForType`, which
/// also keeps the constant from folding. Captured from Go.
#[test]
fn inet_aton_of_a_bad_address_is_null_in_a_projection_and_an_error_in_a_row_evaluation() {
    let mut session = Session::new();
    session.run("create table t(a varbinary(20))").unwrap();
    session.run("insert into t values ('x'),('y'),('z')").unwrap();
    assert_eq!(
        row_text(session.run("select inet6_aton(a) from t")),
        [["NULL"], ["NULL"], ["NULL"]]
    );
    // Go 786bc8f76fd (gorun-master): each bad address warns 1411.
    assert_eq!(row_text(session.run("show warnings")).len(), 3);
    assert_eq!(row_text(session.run("select inet6_aton('1')")), [["NULL"]]);
    assert_eq!(
        row_text(session.run("show warnings")),
        [["Warning", "1411", "Incorrect string value: '1' for function inet6_aton"]]
    );
    assert_eq!(
        row_text(session.run("select inet_aton(a), inet_aton('1.') from t")),
        [["NULL", "NULL"], ["NULL", "NULL"], ["NULL", "NULL"]]
    );
    assert_eq!(
        row_text(session.run(
            "select coercibility(schema()), coercibility(session_user()), \
             coercibility(system_user()), coercibility(user()), coercibility(database())"
        )),
        [["4", "4", "4", "3", "3"]]
    );
    for sql in [
        "insert into t values (inet6_aton('1'))",
        "insert into t values (inet_aton('1.'))",
        "set @a = inet_aton('x')",
    ] {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(error.code, 1411, "{sql}");
    }
    assert_eq!(
        session
            .run("insert into t values (inet6_aton('1'))")
            .unwrap_err()
            .to_mysql_error()
            .message,
        "Incorrect string value: '1' for function inet6_aton"
    );
    // A SET evaluates with truncation ignored: NULL, no warning.
    session.run("set @a = inet6_aton('')").unwrap();
    assert!(row_text(session.run("show warnings")).is_empty());
    assert_eq!(row_text(session.run("select @a")), [["NULL"]]);
}

/// Go's preprocessor refuses a CAST target out of range and a NAME_CONST
/// whose value is not a literal, for a statement and for PREPARE alike; the
/// TIME target is the rewriter's check. Go capture (`gorun`, each statement
/// followed by `SHOW WARNINGS`):
///
/// ```text
/// SELECT NAME_CONST('a', CAST(1 AS DOUBLE))             Error|1210|Incorrect arguments to NAME_CONST
/// PREPARE s FROM 'SELECT NAME_CONST(''a'', CAST(1 AS DOUBLE))'  (same)
/// SELECT CAST(1 AS DECIMAL(70))                         Error|1426|Too-big precision 70 specified for '1'. Maximum is 65.
/// PREPARE s2 FROM 'SELECT CAST(1 AS DATETIME(7))'       Error|1426|Too-big precision 7 specified for 'CAST'. Maximum is 6.
/// SELECT CAST(1 AS TIME(7))                             Error|1426|Too-big precision 7 specified for 'CAST'. Maximum is 6.
/// ```
#[test]
fn preprocessor_refuses_casts_and_name_const_before_planning() {
    let mut session = Session::new();
    for (sql, code, message) in [
        ("SELECT NAME_CONST('a', CAST(1 AS DOUBLE))", 1210, "Incorrect arguments to NAME_CONST"),
        (
            "PREPARE s FROM 'SELECT NAME_CONST(''a'', CAST(1 AS DOUBLE))'",
            1210,
            "Incorrect arguments to NAME_CONST",
        ),
        ("SELECT CAST(1 AS DECIMAL(70))", 1426, "Too-big precision 70 specified for '1'. Maximum is 65."),
        (
            "PREPARE s2 FROM 'SELECT CAST(1 AS DATETIME(7))'",
            1426,
            "Too-big precision 7 specified for 'CAST'. Maximum is 6.",
        ),
        ("SELECT CAST(1 AS TIME(7))", 1426, "Too-big precision 7 specified for 'CAST'. Maximum is 6."),
    ] {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(error.code, code, "{sql}");
        assert_eq!(error.message, message, "{sql}");
    }
}
