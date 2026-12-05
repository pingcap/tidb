#![cfg(test)]

use crate::tests_support::*;
use crate::*;

/// Go `builtinJSONMemberOfSig`: the left operand is a JSON value (an SQL
/// string stays a JSON string), while the right operand is parsed as a JSON
/// document and may be either an array or a scalar.
#[test]
fn member_of_reaches_the_sql_expression_path() {
    let mut session = Session::new();
    assert_eq!(
        session
            .run(
                "SELECT 1 MEMBER OF('[1,2]'), \
                        '1' MEMBER OF('[1]'), \
                        '1' MEMBER OF('[\"1\"]'), \
                        1 MEMBER OF('1'), \
                        NULL MEMBER OF('[1]')",
            )
            .unwrap(),
        StmtResult::Rows(vec![vec![
            Datum::Int(1),
            Datum::Int(0),
            Datum::Int(1),
            Datum::Int(1),
            Datum::Null,
        ]])
    );
}

/// Go `builtinJSONContainsPathSig` and `builtinJSONOverlapsSig`, through the
/// ordinary SQL function-call path rather than direct evaluator helpers.
#[test]
fn json_path_and_overlap_predicates_reach_chunk_evaluation() {
    let mut session = Session::new();
    assert_eq!(
        session
            .run(
                r#"SELECT JSON_CONTAINS_PATH('{"a":1,"c":{"d":2}}', 'one', '$.missing', '$.c.d'),
                          JSON_CONTAINS_PATH('{"a":1,"c":{"d":2}}', 'all', '$.a', '$.missing'),
                          JSON_CONTAINS_PATH('{"a":1,"c":{"d":2}}', 'all', '$.a', '$.c'),
                          JSON_OVERLAPS('[1,2]', '[2,3]'),
                          JSON_OVERLAPS('{"a":1}', '{"a":2}'),
                          JSON_OVERLAPS(NULL, '[1]')"#,
            )
            .unwrap(),
        StmtResult::Rows(vec![vec![
            Datum::Int(1),
            Datum::Int(0),
            Datum::Int(1),
            Datum::Int(1),
            Datum::Int(0),
            Datum::Null,
        ]])
    );
}

/// Go `builtinJSONStorage{Free,Size}Sig`, including the exact BinaryJSON
/// byte sizes pinned by `TestJSONStorageSize` in `builtin_json_test.go`.
#[test]
fn json_storage_functions_reach_chunk_evaluation() {
    let mut session = Session::new();
    assert_eq!(
        session
            .run(
                r#"SELECT JSON_STORAGE_FREE('null'),
                          JSON_STORAGE_FREE('{\"a\":1}'),
                          JSON_STORAGE_FREE(NULL),
                          JSON_STORAGE_SIZE('null'),
                          JSON_STORAGE_SIZE('true'),
                          JSON_STORAGE_SIZE('1'),
                          JSON_STORAGE_SIZE('\"1\"'),
                          JSON_STORAGE_SIZE('{}'),
                          JSON_STORAGE_SIZE('{\"a\":1}'),
                          JSON_STORAGE_SIZE('[{\"a\":{\"a\":1},\"b\":2}]'),
                          JSON_STORAGE_SIZE('{\"a\": 1000, \"b\": \"wxyz\", \"c\": \"[1, 3, 5, 7]\"}'),
                          JSON_STORAGE_SIZE(NULL)"#,
            )
            .unwrap(),
        StmtResult::Rows(vec![vec![
            Datum::Int(0),
            Datum::Int(0),
            Datum::Null,
            Datum::Int(2),
            Datum::Int(2),
            Datum::Int(9),
            Datum::Int(3),
            Datum::Int(9),
            Datum::Int(29),
            Datum::Int(82),
            Datum::Int(71),
            Datum::Null,
        ]])
    );

    assert!(session.run("SELECT JSON_STORAGE_SIZE('not json')").is_err());
    assert!(session.run("SELECT JSON_STORAGE_FREE('not json')").is_err());
}

/// Go's parser rejects JSON_TABLE, including FOR ORDINALITY syntax.
#[test]
fn json_table_is_unsupported_upstream() {
    let mut session = Session::new();
    assert!(
        session
            .run(r#"SELECT * FROM JSON_TABLE('[1]', '$[*]' COLUMNS (v INT PATH '$')) t"#)
            .is_err(),
        "JSON_TABLE does not parse in Go either -- it must stay refused"
    );
    assert!(
            session
                .run(
                    r#"SELECT * FROM JSON_TABLE('[{"a":1}]', '$[*]' COLUMNS (o FOR ORDINALITY, a INT PATH '$.a')) AS jt"#
                )
                .is_err(),
            "FOR ORDINALITY form is a Go parse error too"
        );
}

/// `JSON_ARRAYAGG` / `JSON_OBJECTAGG` / `APPROX_COUNT_DISTINCT` /
/// `APPROX_PERCENTILE`, as GROUP BY aggregates and as window functions.
///
/// Every expectation is captured from TiDB (`pkg/executor`, mock store).
#[test]
fn json_and_approximate_aggregates() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (id BIGINT, g BIGINT, i BIGINT, s VARCHAR(20), j JSON)")
        .unwrap();
    session
        .run(
            "INSERT INTO t VALUES \
                 (1,1,10,'a','[1,2]'),(2,1,20,'b','{\"k\":1}'),(3,1,NULL,NULL,NULL),\
                 (4,2,30,'a','\"str\"'),(5,2,30,'a','1'),(6,2,40,'c','null')",
        )
        .unwrap();

    // JSON_ARRAYAGG keeps ROW ORDER and includes a NULL input as JSON
    // `null` -- it does not skip the row the way SUM/COUNT do.
    assert_eq!(
        row_text(session.run("SELECT JSON_ARRAYAGG(i) FROM t")),
        [["[10, 20, null, 30, 30, 40]"]]
    );
    assert_eq!(
        row_text(session.run("SELECT JSON_ARRAYAGG(s) FROM t")),
        [["[\"a\", \"b\", null, \"a\", \"a\", \"c\"]"]]
    );
    // A JSON column's own value is carried through unchanged, including
    // the JSON `null` document, which is indistinguishable from the
    // SQL NULL row here.
    assert_eq!(
        row_text(session.run("SELECT JSON_ARRAYAGG(j) FROM t")),
        [["[[1, 2], {\"k\": 1}, null, \"str\", 1, null]"]]
    );
    assert_eq!(
        row_text(session.run("SELECT g, JSON_ARRAYAGG(i) FROM t GROUP BY g ORDER BY g")),
        [["1", "[10, 20, null]"], ["2", "[30, 30, 40]"]]
    );
    // An empty group is SQL NULL, not `[]`.
    assert_eq!(
        row_text(session.run("SELECT JSON_ARRAYAGG(i) FROM t WHERE id < 0")),
        [["NULL"]]
    );

    // JSON_OBJECTAGG: a repeated key keeps the LAST row's value (`a` is
    // written by id 1 then overwritten by id 4 and again by id 5), and
    // the encoded object sorts its keys.
    assert_eq!(
        row_text(session.run("SELECT JSON_OBJECTAGG(s, i) FROM t WHERE s IS NOT NULL")),
        [["{\"a\": 30, \"b\": 20, \"c\": 40}"]]
    );
    assert_eq!(
        row_text(session.run(
            "SELECT g, JSON_OBJECTAGG(s, i) FROM t WHERE s IS NOT NULL \
                 GROUP BY g ORDER BY g"
        )),
        [
            ["1", "{\"a\": 10, \"b\": 20}"],
            ["2", "{\"a\": 30, \"c\": 40}"]
        ]
    );
    // A non-string key is stringified, and a NULL VALUE is kept as JSON
    // `null` (only a NULL KEY is an error).
    assert_eq!(
        row_text(session.run("SELECT JSON_OBJECTAGG(id, j) FROM t")),
        [[
            "{\"1\": [1, 2], \"2\": {\"k\": 1}, \"3\": null, \"4\": \"str\", \
               \"5\": 1, \"6\": null}"
        ]]
    );
    assert_eq!(
        row_text(session.run("SELECT JSON_OBJECTAGG(s, i) FROM t WHERE id < 0")),
        [["NULL"]]
    );
    // Captured: "[json:3158]JSON documents may not contain NULL member
    // names." -- raised while folding the group, so it fails the
    // statement even though one non-NULL key was already written.
    assert_eq!(
        crate::tests_support::err_code(session.run("SELECT JSON_OBJECTAGG(s, i) FROM t")),
        3158
    );
    crate::tests_support::assert_err(
        session.run("SELECT JSON_OBJECTAGG(s, i) FROM t WHERE id IN (1,3)"),
        3158,
        "JSON documents may not contain NULL member names.",
    );
    // Neither JSON aggregate accepts DISTINCT -- Go's parser rejects it.
    crate::tests_support::assert_err(session.run("SELECT JSON_ARRAYAGG(DISTINCT i) FROM t"), 1064, "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 31 near \"i) FROM t\" ");
    crate::tests_support::assert_err(session.run("SELECT JSON_OBJECTAGG(DISTINCT s, i) FROM t"), 1064, "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 32 near \"s, i) FROM t\" ");

    // APPROX_COUNT_DISTINCT is EXACT at this cardinality: Go's BJKST
    // sketch discards nothing below 65536 distinct values.
    assert_eq!(
        row_text(session.run("SELECT APPROX_COUNT_DISTINCT(i) FROM t")),
        [["4"]]
    );
    assert_eq!(
        row_text(session.run("SELECT APPROX_COUNT_DISTINCT(s) FROM t")),
        [["3"]]
    );
    // The multi-argument form counts distinct TUPLES, dropping a row
    // with any NULL argument.
    assert_eq!(
        row_text(session.run("SELECT APPROX_COUNT_DISTINCT(i, s) FROM t")),
        [["4"]]
    );
    assert_eq!(
        row_text(session.run("SELECT g, APPROX_COUNT_DISTINCT(i) FROM t GROUP BY g ORDER BY g")),
        [["1", "2"], ["2", "2"]]
    );
    // An empty (or all-NULL) input is 0, never NULL -- the result column
    // is NOT NULL, like COUNT's.
    assert_eq!(
        row_text(session.run("SELECT APPROX_COUNT_DISTINCT(i) FROM t WHERE id < 0")),
        [["0"]]
    );
    assert_eq!(
        row_text(session.run("SELECT APPROX_COUNT_DISTINCT(DISTINCT i) FROM t")),
        [["4"]]
    );

    // APPROX_PERCENTILE ranks the group's values at ordinal rank
    // ceil(pct/100 * N) and returns THAT element: over (1,2,3,4) the
    // median is 2, not 2.5.
    session
        .run("CREATE TABLE p (g BIGINT, i BIGINT, d DOUBLE, s VARCHAR(20))")
        .unwrap();
    session
        .run(
            "INSERT INTO p VALUES (1,1,1.0,'x'),(1,2,2.0,'y'),(1,3,3.0,'z'),(1,4,4.0,'w'),\
                 (2,10,10.0,'a'),(2,20,20.0,'b'),(2,30,30.0,'c')",
        )
        .unwrap();
    for (pct, even, odd) in [
        (1, "1", "10"),
        (25, "1", "10"),
        (50, "2", "20"),
        (75, "3", "30"),
        (99, "4", "30"),
        (100, "4", "30"),
    ] {
        assert_eq!(
            row_text(session.run(&format!(
                "SELECT APPROX_PERCENTILE(i, {pct}) FROM p WHERE g = 1"
            ))),
            [[even]],
            "even-sized group at {pct}%"
        );
        assert_eq!(
            row_text(session.run(&format!(
                "SELECT APPROX_PERCENTILE(i, {pct}) FROM p WHERE g = 2"
            ))),
            [[odd]],
            "odd-sized group at {pct}%"
        );
    }
    assert_eq!(
        row_text(session.run("SELECT APPROX_PERCENTILE(d, 50) FROM p WHERE g = 1")),
        [["2"]]
    );
    // A STRING argument gets Go's no-op accumulator: always NULL.
    assert_eq!(
        row_text(session.run("SELECT APPROX_PERCENTILE(s, 50) FROM p WHERE g = 1")),
        [["NULL"]]
    );
    assert_eq!(
        row_text(session.run("SELECT APPROX_PERCENTILE(i, 50) FROM p WHERE g = 99")),
        [["NULL"]]
    );
    assert_eq!(
        row_text(session.run("SELECT APPROX_PERCENTILE(DISTINCT i, 50) FROM p WHERE g = 1")),
        [["2"]]
    );
    // The percentage is validated at PLAN time, against [1, 100].
    crate::tests_support::assert_err(
        session.run("SELECT APPROX_PERCENTILE(i, 0) FROM p"),
        1105,
        "Percentage value 0 is out of range [1, 100]",
    );
    crate::tests_support::assert_err(
        session.run("SELECT APPROX_PERCENTILE(i, 101) FROM p"),
        1105,
        "Percentage value 101 is out of range [1, 100]",
    );
    crate::tests_support::assert_err(
        session.run("SELECT APPROX_PERCENTILE(i, -1) FROM p"),
        1105,
        "Percentage value -1 is out of range [1, 100]",
    );
    // A DECIMAL literal reads as 0 and a FLOAT literal as its IEEE-754
    // bit pattern, because Go's `Constant.EvalInt` reads the datum's
    // int64 field UNCONVERTED for both (captured verbatim).
    crate::tests_support::assert_err(
        session.run("SELECT APPROX_PERCENTILE(i, 50.5) FROM p"),
        1105,
        "Percentage value 0 is out of range [1, 100]",
    );
    crate::tests_support::assert_err(
        session.run("SELECT APPROX_PERCENTILE(i, 50e0) FROM p"),
        1105,
        "Percentage value 4632233691727265792 is out of range [1, 100]",
    );
    // A STRING literal, though, takes Go's converting branch.
    assert_eq!(
        row_text(session.run("SELECT APPROX_PERCENTILE(i, '50') FROM p")),
        [["4"]]
    );
    crate::tests_support::assert_err(
        session.run("SELECT APPROX_PERCENTILE(i, NULL) FROM p"),
        1105,
        "APPROX_PERCENTILE: Percentage value cannot be NULL",
    );
    crate::tests_support::assert_err(
        session.run("SELECT APPROX_PERCENTILE(i) FROM p"),
        1105,
        "APPROX_PERCENTILE should take 2 arguments",
    );
    crate::tests_support::assert_err(
        session.run("SELECT APPROX_PERCENTILE(i, i) FROM p"),
        1105,
        "APPROX_PERCENTILE should take a constant expression as percentage argument",
    );

    // JSON aggregates support windows, including their frames.
    assert_eq!(
        row_text(session.run("SELECT id, JSON_ARRAYAGG(i) OVER (ORDER BY id) FROM t ORDER BY id")),
        [
            ["1", "[10]"],
            ["2", "[10, 20]"],
            ["3", "[10, 20, null]"],
            ["4", "[10, 20, null, 30]"],
            ["5", "[10, 20, null, 30, 30]"],
            ["6", "[10, 20, null, 30, 30, 40]"],
        ]
    );
    assert_eq!(
        row_text(session.run(
            "SELECT id, JSON_ARRAYAGG(i) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING \
                 AND CURRENT ROW) FROM t ORDER BY id"
        )),
        [
            ["1", "[10]"],
            ["2", "[10, 20]"],
            ["3", "[20, null]"],
            ["4", "[null, 30]"],
            ["5", "[30, 30]"],
            ["6", "[30, 40]"],
        ]
    );
    // The default RANGE frame ends at the last PEER, so tied ORDER BY
    // keys all see the whole peer group (id 4 and 5 share i = 30).
    assert_eq!(
        row_text(session.run(
            "SELECT id, JSON_ARRAYAGG(i) OVER (PARTITION BY g ORDER BY i) FROM t \
                 WHERE g = 2 ORDER BY id"
        )),
        [["4", "[30, 30]"], ["5", "[30, 30]"], ["6", "[30, 30, 40]"],]
    );
    assert_eq!(
        row_text(session.run(
            "SELECT id, JSON_OBJECTAGG(s, i) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING \
                 AND CURRENT ROW) FROM t WHERE s IS NOT NULL ORDER BY id"
        )),
        [
            ["1", "{\"a\": 10}"],
            ["2", "{\"a\": 10, \"b\": 20}"],
            ["4", "{\"a\": 30, \"b\": 20}"],
            ["5", "{\"a\": 30}"],
            ["6", "{\"a\": 30, \"c\": 40}"],
        ]
    );
    for pipeline in [0, 1] {
        session
            .run(&format!(
                "SET tidb_enable_pipelined_window_function={pipeline}"
            ))
            .unwrap();
        assert_eq!(
            row_text(
                session.run(
                    "SELECT id, APPROX_COUNT_DISTINCT(i) OVER (ORDER BY id) FROM t ORDER BY id"
                )
            ),
            [
                ["1", "1"],
                ["2", "2"],
                ["3", "2"],
                ["4", "3"],
                ["5", "3"],
                ["6", "4"]
            ]
        );
        assert_eq!(
            row_text(session.run("SELECT id, APPROX_COUNT_DISTINCT(i) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t ORDER BY id")),
            [["1", "1"], ["2", "2"], ["3", "1"], ["4", "1"], ["5", "1"], ["6", "2"]]
        );
        assert_eq!(
            row_text(session.run("SELECT i, APPROX_PERCENTILE(i, 50) OVER (PARTITION BY g ORDER BY i) FROM p WHERE g = 1 ORDER BY i")),
            [["1", "1"], ["2", "1"], ["3", "2"], ["4", "2"]]
        );
        assert_eq!(
            row_text(session.run("SELECT i, APPROX_PERCENTILE(i, 50) OVER (PARTITION BY g ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM p WHERE g = 1 ORDER BY i")),
            [["1", "1"], ["2", "1"], ["3", "2"], ["4", "3"]]
        );
        assert_eq!(
            row_text(session.run("SELECT i, APPROX_PERCENTILE(i, 50) OVER (ORDER BY i ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM p WHERE g = 1 ORDER BY i")),
            [["1", "2"], ["2", "3"], ["3", "4"], ["4", "NULL"]]
        );
        assert_eq!(
            row_text(session.run("SELECT i, APPROX_PERCENTILE(s, 50) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM p WHERE g = 1 ORDER BY i")),
            [["1", "NULL"], ["2", "NULL"], ["3", "NULL"], ["4", "NULL"]]
        );
    }
    crate::tests_support::assert_err(
        session.run("SELECT APPROX_COUNT_DISTINCT(DISTINCT i) OVER () FROM t"),
        1235,
        "This version of TiDB doesn't yet support '<window function>(DISTINCT ..)'",
    );
}

#[test]
fn approximate_aggregate_distinct_modifier_matches_go_builder() {
    let mut session = Session::new();
    session.run("CREATE TABLE duplicates(v INT)").unwrap();
    session
        .run("INSERT INTO duplicates VALUES (1),(1),(1),(9)")
        .unwrap();
    session
        .run("CREATE TABLE letters(v VARCHAR(8) COLLATE utf8mb4_general_ci)")
        .unwrap();
    session
        .run("INSERT INTO letters VALUES ('a'),('A')")
        .unwrap();
    assert_eq!(
        row_text(
            session.run(
                "SELECT APPROX_COUNT_DISTINCT(v),APPROX_COUNT_DISTINCT(DISTINCT v) FROM letters"
            )
        ),
        [["1", "1"]]
    );
    // Go's percentile builder ignores HasDistinct and counts every input row.
    assert_eq!(
        row_text(session.run(
            "SELECT APPROX_PERCENTILE(v,75),APPROX_PERCENTILE(DISTINCT v,75) FROM duplicates"
        )),
        [["1", "1"]]
    );
}

/// `JSON_ARRAYAGG`/`JSON_OBJECTAGG` over a BINARY-charset value: Go wraps it
/// in a JSON `Opaque` value (rendered `"base64:type<N>:<data>"`) tagged with
/// the source column's own MySQL type code, rather than an ordinary JSON
/// string. A BINARY-charset KEY is rejected with 3144. Every expectation is
/// captured verbatim from a real TiDB server (`zz_dump_opaque_test.go`,
/// `TestZZDumpOpaque`).
#[test]
fn json_aggregates_wrap_binary_charset_values_as_opaque() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE t (\
                 c_varbin VARBINARY(10), c_bin BINARY(3), c_tinyblob TINYBLOB, \
                 c_blob BLOB, c_mediumblob MEDIUMBLOB, c_longblob LONGBLOB)",
        )
        .unwrap();
    session
        .run("INSERT INTO t VALUES ('ab','ab','ab','ab','ab','ab')")
        .unwrap();

    // mysql.TypeVarchar (15).
    assert_eq!(
        row_text(session.run("SELECT JSON_ARRAYAGG(c_varbin) FROM t")),
        [["[\"base64:type15:YWI=\"]"]]
    );
    // mysql.TypeString (254), fixed-length and zero-padded to `flen` before
    // encoding -- `YWIA` decodes to `61 62 00` (`ab\0`), the tailing pad
    // byte included.
    assert_eq!(
        row_text(session.run("SELECT JSON_ARRAYAGG(c_bin) FROM t")),
        [["[\"base64:type254:YWIA\"]"]]
    );
    // mysql.Type{Tiny,Medium,Long}Blob / mysql.TypeBlob (249/250/251/252).
    assert_eq!(
        row_text(session.run("SELECT JSON_ARRAYAGG(c_tinyblob) FROM t")),
        [["[\"base64:type249:YWI=\"]"]]
    );
    assert_eq!(
        row_text(session.run("SELECT JSON_ARRAYAGG(c_blob) FROM t")),
        [["[\"base64:type252:YWI=\"]"]]
    );
    assert_eq!(
        row_text(session.run("SELECT JSON_ARRAYAGG(c_mediumblob) FROM t")),
        [["[\"base64:type250:YWI=\"]"]]
    );
    assert_eq!(
        row_text(session.run("SELECT JSON_ARRAYAGG(c_longblob) FROM t")),
        [["[\"base64:type251:YWI=\"]"]]
    );

    // JSON_OBJECTAGG's VALUE side follows the same rule.
    assert_eq!(
        row_text(session.run("SELECT JSON_OBJECTAGG('k', c_varbin) FROM t")),
        [["{\"k\": \"base64:type15:YWI=\"}"]]
    );
    assert_eq!(
        row_text(session.run("SELECT JSON_OBJECTAGG('k', c_bin) FROM t")),
        [["{\"k\": \"base64:type254:YWIA\"}"]]
    );

    // A BINARY-charset KEY fails the statement with 3144 -- captured:
    // "[json:3144]Cannot create a JSON value from a string with CHARACTER
    // SET 'binary'.".
    assert_eq!(
        crate::tests_support::err_code(session.run("SELECT JSON_OBJECTAGG(c_varbin, 1) FROM t")),
        3144
    );
}

#[test]
fn approx_percentile_constant_arguments_preserve_mysql_diagnostics() {
    let mut session = Session::new();
    session.run("CREATE TABLE pct (i INT)").unwrap();
    session
        .run("INSERT INTO pct VALUES (1), (2), (3), (4)")
        .unwrap();
    for percentage in ["'50'", "25+25"] {
        assert_eq!(
            row_text(session.run(&format!(
                "SELECT APPROX_PERCENTILE(i, {percentage}) FROM pct"
            ))),
            [["2"]]
        );
    }
    for (percentage, message) in [
        ("0", "Percentage value 0 is out of range [1, 100]"),
        ("101", "Percentage value 101 is out of range [1, 100]"),
        ("50.5", "Percentage value 0 is out of range [1, 100]"),
        (
            "50e0",
            "Percentage value 4632233691727265792 is out of range [1, 100]",
        ),
        (
            "18446744073709551615",
            "Percentage value -1 is out of range [1, 100]",
        ),
        ("NULL", "APPROX_PERCENTILE: Percentage value cannot be NULL"),
        (
            "i",
            "APPROX_PERCENTILE should take a constant expression as percentage argument",
        ),
    ] {
        let error = session
            .run(&format!(
                "SELECT APPROX_PERCENTILE(i, {percentage}) FROM pct"
            ))
            .unwrap_err()
            .to_mysql_error();
        assert_eq!(error.code, 1105, "{percentage}");
        assert_eq!(error.state, *b"HY000", "{percentage}");
        assert_eq!(error.message, message, "{percentage}");
    }
}

/// `APPROX_COUNT_DISTINCT` past the 65536-distinct-value threshold, where
/// Go's `BJKST` sketch (`func_count_distinct.go`) starts discarding samples
/// and extrapolating rather than counting exactly.
///
/// Captured from Go (`testkit.CreateMockStore`,
/// `pkg/executor/zz_dump_approxcount_test.go`, `-tags=intest`): a `BIGINT`
/// column loaded with 0..100000 (then, over the same table, 0..70000 via
/// `WHERE v < 70000`) distinct values, `SELECT APPROX_COUNT_DISTINCT(v)
/// FROM t`. Go answered 101048 and 70697; matching bit for bit end to end
/// (through the real row path -- `appendInt64`'s encoding, FarmHash, and
/// the sketch's skip/resize/rehash arithmetic all in series) is the proof
/// the port is faithful rather than merely plausible.
#[test]
fn approx_count_distinct_matches_go_above_the_sketch_threshold() {
    let mut session = Session::new();
    session.run("CREATE TABLE big (v BIGINT)").unwrap();
    const TOTAL: i64 = 100_000;
    const BATCH: i64 = 1000;
    let mut start = 0;
    while start < TOTAL {
        let end = (start + BATCH).min(TOTAL);
        let values: Vec<String> = (start..end).map(|i| format!("({i})")).collect();
        session
            .run(&format!("INSERT INTO big VALUES {}", values.join(",")))
            .unwrap();
        start = end;
    }

    assert_eq!(
        row_text(session.run("SELECT APPROX_COUNT_DISTINCT(v) FROM big")),
        [["101048"]]
    );
    assert_eq!(
        row_text(session.run("SELECT APPROX_COUNT_DISTINCT(v) FROM big WHERE v < 70000")),
        [["70697"]]
    );
}

/// JSON scalar values follow Go's BinaryJSON semantics and shared result rendering.
/// Object keys print in byte order and duplicate JSON_OBJECT keys keep the last value.
#[test]
fn json_value_functions() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a BIGINT PRIMARY KEY, j VARCHAR(200))")
        .unwrap();
    session
        .run(r#"INSERT INTO t VALUES (1, '{"b":1,"aa":2,"c":{"d q":"v"}}')"#)
        .unwrap();

    macro_rules! check {
        ($sql:expr, $want:expr) => {
            assert_eq!(
                row_text(session.run($sql)),
                vec![vec![($want).to_owned()]],
                "{}",
                $sql
            );
        };
    }

    // Unique SQL vectors from the retired string-only integration carriers.
    for (sql, expected, json_result) in [
        (
            "select json_object('a', 1, 'b', 'x')",
            vec!["{\"a\": 1, \"b\": \"x\"}"],
            true,
        ),
        (
            "select json_array(1, 'x', true)",
            vec!["[1, \"x\", true]"],
            true,
        ),
        ("select json_type(json_array(1))", vec!["ARRAY"], false),
        (
            "select json_extract('{\"a\": {\"b\": 7}}', '$.a.b')",
            vec!["7"],
            true,
        ),
        (
            "select json_valid('{\"a\":1}'), json_valid('nope')",
            vec!["1", "0"],
            false,
        ),
        (
            "select json_extract('{\"a\": 1, \"b\": 2}', '$.a', '$.b')",
            vec!["[1, 2]"],
            true,
        ),
        (
            "select json_extract('{\"a\": 1}', '$.a', '$.zz')",
            vec!["[1]"],
            true,
        ),
        (
            "select json_extract('{\"a\": 1}', '$.x', '$.y')",
            vec!["NULL"],
            true,
        ),
        (
            "select json_extract('[10, 20, 30]', '$[1]')",
            vec!["20"],
            true,
        ),
        (
            "select json_keys('{\"a\": 1, \"b\": 2}')",
            vec!["[\"a\", \"b\"]"],
            true,
        ),
        ("select json_unquote('\"hi\"')", vec!["hi"], false),
        (
            "select json_unquote(json_extract('{\"a\": \"x\\\\ty\"}', '$.a'))",
            vec!["x\ty"],
            false,
        ),
        (
            "select json_overlaps('[1, 2, 3]', '[3, 4]')",
            vec!["1"],
            false,
        ),
        ("select json_overlaps('[1, 2]', '[5]')", vec!["0"], false),
        ("select 2 member of ('[1, 2, 3]')", vec!["1"], false),
        ("select json_type('{\"a\": 1}')", vec!["OBJECT"], false),
        (
            "select json_contains_path('{\"a\": 1, \"b\": 2}', 'one', '$.a')",
            vec!["1"],
            false,
        ),
        (
            "select json_contains_path('{\"a\": 1}', 'all', '$.x', '$.y')",
            vec!["0"],
            false,
        ),
    ] {
        let StmtOutput::Rows { columns, rows } = session.run_with_columns(sql).unwrap() else {
            panic!("expected rows for {sql}");
        };
        if json_result {
            assert_eq!(
                columns[0].1.code(),
                tidb_datatype::FieldTypeCode::Json,
                "{sql}"
            );
            assert!(
                matches!(&rows[0][0], Datum::Json(_) | Datum::Null),
                "{sql}: {:?}",
                rows[0][0]
            );
        }
        assert_eq!(
            row_text(Ok(StmtResult::Rows(rows))),
            vec![expected],
            "{sql}"
        );
    }

    // JSON_EXTRACT: one path returns the element, several wrap in an
    // array, an unmatched path is NULL, and a wildcard always wraps.
    check!(r#"SELECT JSON_EXTRACT('{"a":1,"b":"x"}', '$.a')"#, "1");
    check!(r#"SELECT JSON_EXTRACT('{"a":1,"b":"x"}', '$.b')"#, r#""x""#);
    check!(
        r#"SELECT JSON_EXTRACT('{"a":1,"b":"x"}', '$.a', '$.b')"#,
        r#"[1, "x"]"#
    );
    check!(r#"SELECT JSON_EXTRACT('{"a":1}', '$.zzz')"#, "NULL");
    check!("SELECT JSON_EXTRACT('[1,2,3]', '$[*]')", "[1, 2, 3]");
    check!("SELECT JSON_EXTRACT('[1,2,3]', '$[1]')", "2");
    check!(r#"SELECT JSON_EXTRACT('{"a":1,"b":2}', '$.*')"#, "[1, 2]");
    // A scalar auto-wraps for `$[0]`, and `**` walks recursively.
    check!("SELECT JSON_EXTRACT('3', '$[0]')", "3");
    check!(
        r#"SELECT JSON_EXTRACT('{"a":{"b":[1,2]}}', '$**.b')"#,
        "[[1, 2]]"
    );
    check!(r#"SELECT JSON_EXTRACT('{"a b":1}', '$."a b"')"#, "1");
    check!("SELECT JSON_EXTRACT(NULL, '$.a')", "NULL");
    check!(r#"SELECT JSON_EXTRACT('{"a":1}', NULL)"#, "NULL");

    // `->` is JSON_EXTRACT and `->>` wraps it in JSON_UNQUOTE, so `->>`
    // differs ONLY when the extracted value is a JSON string.
    check!("SELECT j->'$.b' FROM t", "1");
    check!("SELECT j->>'$.b' FROM t", "1");
    check!("SELECT j->'$.c' FROM t", r#"{"d q": "v"}"#);
    check!("SELECT j->>'$.c' FROM t", r#"{"d q": "v"}"#);
    check!(r#"SELECT j->'$.c."d q"' FROM t"#, r#""v""#);
    check!(r#"SELECT j->>'$.c."d q"' FROM t"#, "v");
    check!("SELECT j->'$.zz' FROM t", "NULL");
    check!("SELECT j->>'$.zz' FROM t", "NULL");
    check!(
        "SELECT j->'$' FROM t",
        r#"{"aa": 2, "b": 1, "c": {"d q": "v"}}"#
    );

    // JSON_TYPE names the BinaryJSON kind, which is why `1.0` is DOUBLE
    // and a value past int64 is UNSIGNED INTEGER.
    for (document, want) in [
        ("1", "INTEGER"),
        ("1.0", "DOUBLE"),
        ("-1", "INTEGER"),
        ("1e3", "DOUBLE"),
        (r#""s""#, "STRING"),
        ("true", "BOOLEAN"),
        ("false", "BOOLEAN"),
        ("null", "NULL"),
        ("{}", "OBJECT"),
        ("[]", "ARRAY"),
        ("18446744073709551615", "UNSIGNED INTEGER"),
        (r#"  {"a":1}  "#, "OBJECT"),
    ] {
        let sql = format!("SELECT JSON_TYPE('{document}')");
        assert_eq!(
            row_text(session.run(&sql)),
            vec![vec![want.to_owned()]],
            "{sql}"
        );
    }
    check!("SELECT JSON_TYPE(NULL)", "NULL");

    // JSON_OBJECT / JSON_ARRAY. The duplicate key keeps the LAST value
    // and the printed key order is plain byte order.
    check!("SELECT JSON_OBJECT('k',1,'k',2)", r#"{"k": 2}"#);
    check!("SELECT JSON_OBJECT('k',1,'k',2,'k',3)", r#"{"k": 3}"#);
    check!(
        "SELECT JSON_OBJECT('b',1,'aa',2,'c',3)",
        r#"{"aa": 2, "b": 1, "c": 3}"#
    );
    check!("SELECT JSON_OBJECT('k',NULL)", r#"{"k": null}"#);
    check!("SELECT JSON_OBJECT()", "{}");
    check!("SELECT JSON_OBJECT(1,1)", r#"{"1": 1}"#);
    check!(
        "SELECT JSON_ARRAY(1,'x',NULL,1.5)",
        r#"[1, "x", null, 1.5]"#
    );
    check!("SELECT JSON_ARRAY()", "[]");

    // JSON_QUOTE / JSON_UNQUOTE. Only a fully double-quoted document is
    // unquoted; anything else comes back unchanged.
    check!(r#"SELECT JSON_QUOTE('a"b')"#, r#""a\"b""#);
    check!("SELECT JSON_QUOTE('中')", r#""中""#);
    check!("SELECT JSON_QUOTE(NULL)", "NULL");
    check!(r#"SELECT JSON_UNQUOTE('"a\\"b"')"#, r#"a"b"#);
    check!(r#"SELECT JSON_UNQUOTE('"\\u4e2d"')"#, "中");
    check!(r#"SELECT JSON_UNQUOTE('"a\\/b"')"#, "a/b");
    check!("SELECT JSON_UNQUOTE('abc')", "abc");
    check!("SELECT JSON_UNQUOTE('[1,2]')", "[1,2]");
    check!(r#"SELECT JSON_UNQUOTE('"x')"#, r#""x"#);
    check!(r#"SELECT JSON_UNQUOTE(JSON_QUOTE('a"b'))"#, r#"a"b"#);
    check!("SELECT JSON_UNQUOTE(NULL)", "NULL");

    // JSON_CONTAINS: containment, not equality, plus the optional path.
    check!("SELECT JSON_CONTAINS('[1,2,3]','2')", "1");
    check!("SELECT JSON_CONTAINS('[1,2,3]','[1,3]')", "1");
    check!(r#"SELECT JSON_CONTAINS('{"a":1,"b":2}','{"a":1}')"#, "1");
    check!(r#"SELECT JSON_CONTAINS('{"a":{"b":1}}','1','$.a.b')"#, "1");
    check!(r#"SELECT JSON_CONTAINS('{"a":[1,2]}','2','$.a')"#, "1");
    check!("SELECT JSON_CONTAINS('[[1,2]]','[1]')", "1");
    check!("SELECT JSON_CONTAINS('1','1')", "1");
    check!("SELECT JSON_CONTAINS('[1]','2')", "0");
    check!("SELECT JSON_CONTAINS(NULL,'1')", "NULL");
    check!(r#"SELECT JSON_CONTAINS('{"a":1}','1','$.zz')"#, "NULL");

    // JSON_LENGTH / JSON_KEYS / JSON_DEPTH. Every scalar has length one
    // and depth one; JSON_KEYS is NULL for a non-object.
    check!(r#"SELECT JSON_LENGTH('{"a":1,"b":2}')"#, "2");
    check!("SELECT JSON_LENGTH('[1,2,3]')", "3");
    check!("SELECT JSON_LENGTH('1')", "1");
    check!("SELECT JSON_LENGTH('null')", "1");
    check!("SELECT JSON_LENGTH(NULL)", "NULL");
    check!(r#"SELECT JSON_LENGTH('{"a":{"b":1,"c":2}}','$.a')"#, "2");
    check!(r#"SELECT JSON_LENGTH('{"a":1}','$.zz')"#, "NULL");
    check!(
        r#"SELECT JSON_KEYS('{"z":1,"B":2,"a":3,"A":4,"_":5,"0":6}')"#,
        r#"["0", "A", "B", "_", "a", "z"]"#
    );
    check!(
        r#"SELECT JSON_KEYS('{"bb":1,"a":2,"ccc":3,"dd":4}')"#,
        r#"["a", "bb", "ccc", "dd"]"#
    );
    check!("SELECT JSON_KEYS('{}')", "[]");
    check!("SELECT JSON_KEYS('[1,2]')", "NULL");
    check!("SELECT JSON_KEYS('1')", "NULL");
    check!(
        r#"SELECT JSON_KEYS('{"a":{"z":1,"y":2}}','$.a')"#,
        r#"["y", "z"]"#
    );
    check!("SELECT JSON_DEPTH('1')", "1");
    check!("SELECT JSON_DEPTH('[]')", "1");
    check!("SELECT JSON_DEPTH('{}')", "1");
    check!("SELECT JSON_DEPTH('[1,[2,[3]]]')", "4");
    check!(r#"SELECT JSON_DEPTH('{"a":{"b":{"c":1}}}')"#, "4");
    check!("SELECT JSON_DEPTH(NULL)", "NULL");

    // JSON_VALID never raises: a malformed document, and every non-string
    // SQL value, is simply zero.
    check!("SELECT JSON_VALID('{}')", "1");
    check!("SELECT JSON_VALID('{')", "0");
    check!("SELECT JSON_VALID('abc')", "0");
    check!("SELECT JSON_VALID(' ')", "0");
    check!("SELECT JSON_VALID(1)", "0");
    check!("SELECT JSON_VALID(NULL)", "NULL");

    // CAST(x AS JSON): only the STRING signature parses, so `'abc'` is
    // error 3140 rather than the JSON string "abc" (asserted below).
    check!(
        r#"SELECT CAST('{"b":1,"aa":2,"c":3,"a":4}' AS JSON)"#,
        r#"{"a": 4, "aa": 2, "b": 1, "c": 3}"#
    );
    check!("SELECT CAST(1 AS JSON)", "1");
    check!("SELECT CAST(1.5 AS JSON)", "1.5");
    check!("SELECT CAST(NULL AS JSON)", "NULL");
    // `marshalFloat64To`'s cutoffs: at least one fractional digit inside
    // [1e-15, 1e15), a bare exponent outside it.
    check!(
        "SELECT CAST('[1.0, 1.5, 1e3, 100000000000000000000, -0.0]' AS JSON)",
        "[1.0, 1.5, 1000.0, 1e20, -0.0]"
    );
    check!(
        "SELECT CAST('[0.1,2.5e-10,1e100,3,-3,1.7976931348623157e308]' AS JSON)",
        "[0.1, 0.00000000025, 1e100, 3, -3, 1.7976931348623157e308]"
    );

    // The `json` error class reaches the wire with TiDB's own code.
    let mut code = |sql: &str| match session.run(sql) {
        Err(error) => error.to_mysql_error().code,
        Ok(output) => panic!("expected an error from {sql}, got {output:?}"),
    };
    assert_eq!(code("SELECT JSON_EXTRACT('x','$.a')"), 3140);
    assert_eq!(code("SELECT CAST('abc' AS JSON)"), 3140);
    assert_eq!(code("SELECT JSON_LENGTH('nope')"), 3140);
    assert_eq!(code(r#"SELECT JSON_EXTRACT('{"a":1}','xx')"#), 3143);
    assert_eq!(code(r#"SELECT JSON_EXTRACT('{"a":1}','$.')"#), 3143);
    assert_eq!(code("SELECT JSON_CONTAINS('[1,2]','1','$[*]')"), 3149);
    assert_eq!(code("SELECT JSON_TYPE(1)"), 3146);
    assert_eq!(code("SELECT JSON_QUOTE(1)"), 3064);
    assert_eq!(code("SELECT JSON_OBJECT(NULL,1)"), 3158);
    assert_eq!(
        session
            .run(r#"SELECT JSON_EXTRACT('{"a":1}','xx')"#)
            .unwrap_err()
            .to_mysql_error()
            .message,
        "Invalid JSON path expression. The error is around character position 1."
    );
}

/// The JSON MUTATION family, captured from real TiDB through
/// `testkit.CreateMockStore`.
///
/// The rule that is easiest to get wrong -- and that many cases below
/// exist to pin -- is that a mutation's path/value pairs are applied
/// SEQUENTIALLY to the document the previous pair produced, not all
/// against the original. `JSON_REMOVE('[1,2,3]','$[0]','$[0]')` therefore
/// removes two DIFFERENT elements and leaves `[3]`.
///
#[test]
fn json_mutation_functions() {
    let mut session = Session::new();
    macro_rules! check {
        ($sql:expr, $want:expr) => {
            assert_eq!(
                row_text(session.run($sql)),
                vec![vec![($want).to_owned()]],
                "{}",
                $sql
            );
        };
    }

    // Unique SQL vectors from the retired string-only integration carriers.
    for (sql, expected, json_result) in [
        (
            "select json_array_insert('[1, 3]', '$[1]', 2)",
            vec!["[1, 2, 3]"],
            true,
        ),
        (
            "select json_merge_preserve('[1]', '[2, 3]')",
            vec!["[1, 2, 3]"],
            true,
        ),
        (
            "select json_merge_preserve('{\"a\": {\"x\": 1}}', '{\"a\": {\"y\": 2}}')",
            vec!["{\"a\": {\"x\": 1, \"y\": 2}}"],
            true,
        ),
        (
            "select json_merge_preserve('[1]', '2')",
            vec!["[1, 2]"],
            true,
        ),
        (
            "select json_replace('{\"a\": 1}', '$.a', 9)",
            vec!["{\"a\": 9}"],
            true,
        ),
        (
            "select json_remove('{\"a\": 1, \"b\": 2}', '$.b')",
            vec!["{\"a\": 1}"],
            true,
        ),
        (
            "select json_merge_patch('{\"a\": 1, \"b\": 2}', '{\"b\": null, \"c\": 3}')",
            vec!["{\"a\": 1, \"c\": 3}"],
            true,
        ),
    ] {
        let StmtOutput::Rows { columns, rows } = session.run_with_columns(sql).unwrap() else {
            panic!("expected rows for {sql}");
        };
        if json_result {
            assert_eq!(
                columns[0].1.code(),
                tidb_datatype::FieldTypeCode::Json,
                "{sql}"
            );
            assert!(
                matches!(&rows[0][0], Datum::Json(_) | Datum::Null),
                "{sql}: {:?}",
                rows[0][0]
            );
        }
        assert_eq!(
            row_text(Ok(StmtResult::Rows(rows))),
            vec![expected],
            "{sql}"
        );
    }

    // JSON_SET replaces an existing path and creates a missing one;
    // JSON_INSERT only creates; JSON_REPLACE only replaces.
    check!(r#"SELECT JSON_SET('{"a":1}','$.a',2)"#, r#"{"a": 2}"#);
    check!(
        r#"SELECT JSON_SET('{"a":1}','$.b',2)"#,
        r#"{"a": 1, "b": 2}"#
    );
    check!(r#"SELECT JSON_INSERT('{"a":1}','$.a',2)"#, r#"{"a": 1}"#);
    check!(
        r#"SELECT JSON_INSERT('{"a":1}','$.b',2)"#,
        r#"{"a": 1, "b": 2}"#
    );
    check!(r#"SELECT JSON_REPLACE('{"a":1}','$.a',2)"#, r#"{"a": 2}"#);
    check!(r#"SELECT JSON_REPLACE('{"a":1}','$.b',2)"#, r#"{"a": 1}"#);
    // `$` alone replaces the whole document.
    check!(r#"SELECT JSON_SET('{"a":1}','$',2)"#, "2");
    // A VALUE argument does NOT carry ParseToJSONFlag, so an SQL string
    // becomes a JSON STRING rather than a parsed document.
    check!(
        r#"SELECT JSON_SET('{}','$.a','{"x":1}')"#,
        r#"{"a": "{\"x\":1}"}"#
    );
    // A JSON-typed CAST remains structured when used as a mutation value.
    check!(
        r#"SELECT JSON_SET('{}','$.a',CAST('{"x":1}' AS JSON))"#,
        r#"{"a": {"x": 1}}"#
    );
    // A boolean-flagged value is stored as the JSON boolean, not the
    // integer 1: `TRUE` reaches `json_argument` carrying `IsBooleanFlag`
    // (every `booleanFunctions` name stamps it, and so does the `TRUE`
    // literal), which is exactly the rule `builtinCastIntAsJSONSig.evalJSON`
    // applies. The recording proves it -- `tests/integrationtest/r/expression/
    // json.result:353`, `json_extract(json_set(b, '$.b', false), '$.b')` is
    // `false`, and the `json_insert`/`json_replace` rows just below it agree.
    check!(r#"SELECT JSON_SET('{"a":1}','$.a',TRUE)"#, r#"{"a": true}"#);
    check!(r#"SELECT JSON_SET('{"a":1}','$.a',1.5)"#, r#"{"a": 1.5}"#);
    // An out-of-range array index appends rather than padding.
    check!("SELECT JSON_SET('[1,2,3]','$[5]',9)", "[1, 2, 3, 9]");
    // A scalar document indexes as a one-element array.
    check!("SELECT JSON_SET('1','$.a',2)", "1");
    check!("SELECT JSON_SET('1','$[0]',2)", "2");
    // A missing INTERMEDIATE leg is a no-op: only the LAST leg is
    // created, never a whole missing branch.
    check!(
        r#"SELECT JSON_SET('{"a":{"b":1}}','$.a.c.d',1)"#,
        r#"{"a": {"b": 1}}"#
    );

    // SEQUENTIAL evaluation: the second pair sees the first pair's
    // document. `$.b` does not exist for the first pair, so `$.b.c` is
    // reachable only because the first pair created `$.b` -- and when it
    // created a SCALAR there, `$.b.c` finds no object and does nothing.
    check!(
        r#"SELECT JSON_SET('{"a":1}','$.b',2,'$.b.c',3)"#,
        r#"{"a": 1, "b": 2}"#
    );
    check!("SELECT JSON_SET('[1,2]','$[0]',9,'$[0][0]',8)", "[8, 2]");

    // JSON_REMOVE, whose paths are also sequential: two identical `$[0]`
    // paths remove the FIRST and then the SECOND original element.
    check!("SELECT JSON_REMOVE('[1,2,3]','$[0]')", "[2, 3]");
    check!("SELECT JSON_REMOVE('[1,2,3]','$[0]','$[0]')", "[3]");
    check!("SELECT JSON_REMOVE('[1,2,3]','$[0]','$[1]')", "[2]");
    check!(r#"SELECT JSON_REMOVE('{"a":1,"b":2}','$.a','$.b')"#, "{}");
    check!(r#"SELECT JSON_REMOVE('{"a":1}','$.zz')"#, r#"{"a": 1}"#);
    check!("SELECT JSON_REMOVE('[1,2,3]','$[9]')", "[1, 2, 3]");

    // JSON_ARRAY_APPEND wraps a non-array target in an array first;
    // JSON_ARRAY_INSERT needs an existing array CELL.
    check!("SELECT JSON_ARRAY_APPEND('[1,2]','$',3)", "[1, 2, 3]");
    check!(
        r#"SELECT JSON_ARRAY_APPEND('{"a":[1]}','$.a',2)"#,
        r#"{"a": [1, 2]}"#
    );
    check!(
        r#"SELECT JSON_ARRAY_APPEND('{"a":1}','$.a',2)"#,
        r#"{"a": [1, 2]}"#
    );
    check!("SELECT JSON_ARRAY_APPEND('1','$',2)", "[1, 2]");
    check!(
        "SELECT JSON_ARRAY_APPEND('[[1],[2]]','$[0]',9)",
        "[[1, 9], [2]]"
    );
    check!(
        r#"SELECT JSON_ARRAY_APPEND('{"a":1}','$.zz',2)"#,
        r#"{"a": 1}"#
    );
    // Sequential again: `$` appended 3 first, and `$[0]` then wrapped
    // the ORIGINAL first element.
    check!(
        "SELECT JSON_ARRAY_APPEND('[1,2]','$',3,'$[0]',4)",
        "[[1, 4], 2, 3]"
    );
    check!(
        "SELECT JSON_ARRAY_INSERT('[1,2,3]','$[1]',9)",
        "[1, 9, 2, 3]"
    );
    check!(
        "SELECT JSON_ARRAY_INSERT('[1,2,3]','$[0]',9,'$[0]',8)",
        "[8, 9, 1, 2, 3]"
    );
    check!(
        "SELECT JSON_ARRAY_INSERT('[1,2,3]','$[9]',9)",
        "[1, 2, 3, 9]"
    );
    check!(
        "SELECT JSON_ARRAY_INSERT('[[1,2]]','$[0][1]',9)",
        "[[1, 9, 2]]"
    );

    // MERGE_PATCH deletes a key whose patch value is JSON null;
    // MERGE_PRESERVE wraps two values for the same key in an array.
    check!(
        r#"SELECT JSON_MERGE_PATCH('{"a":1,"b":2}','{"a":null}')"#,
        r#"{"b": 2}"#
    );
    check!(
        r#"SELECT JSON_MERGE_PATCH('{"a":1}','{"b":2}')"#,
        r#"{"a": 1, "b": 2}"#
    );
    check!("SELECT JSON_MERGE_PATCH('[1,2]','[3]')", "[3]");
    check!("SELECT JSON_MERGE_PRESERVE('[1,2]','[3]')", "[1, 2, 3]");
    check!(
        r#"SELECT JSON_MERGE_PRESERVE('{"a":1}','{"a":2}')"#,
        r#"{"a": [1, 2]}"#
    );
    // A MERGE argument IS parsed (unlike a mutation VALUE argument).
    check!("SELECT JSON_MERGE_PRESERVE('1','2')", "[1, 2]");
    check!(
        r#"SELECT JSON_MERGE('{"a":1}','{"b":2}')"#,
        r#"{"a": 1, "b": 2}"#
    );

    // NULL propagation, which differs PER ARGUMENT ROLE:
    //  * a NULL DOCUMENT or a NULL PATH makes the whole call NULL;
    //  * a NULL VALUE is the JSON null scalar and is stored;
    //  * JSON_MERGE* is NULL as soon as ANY argument is NULL.
    check!("SELECT JSON_SET(NULL,'$.a',1)", "NULL");
    check!(r#"SELECT JSON_SET('{"a":1}',NULL,1)"#, "NULL");
    check!(r#"SELECT JSON_SET('{"a":1}','$.a',NULL)"#, r#"{"a": null}"#);
    check!(
        r#"SELECT JSON_INSERT('{"a":1}','$.b',NULL)"#,
        r#"{"a": 1, "b": null}"#
    );
    check!(
        r#"SELECT JSON_REPLACE('{"a":1}','$.a',NULL)"#,
        r#"{"a": null}"#
    );
    check!("SELECT JSON_REMOVE(NULL,'$.a')", "NULL");
    check!(r#"SELECT JSON_REMOVE('{"a":1}',NULL)"#, "NULL");
    check!("SELECT JSON_ARRAY_APPEND(NULL,'$',1)", "NULL");
    check!("SELECT JSON_ARRAY_APPEND('[1]',NULL,1)", "NULL");
    check!("SELECT JSON_ARRAY_APPEND('[1]','$',NULL)", "[1, null]");
    check!("SELECT JSON_ARRAY_INSERT('[1]','$[0]',NULL)", "[null, 1]");
    check!("SELECT JSON_ARRAY_INSERT('[1]',NULL,1)", "NULL");
    check!("SELECT JSON_MERGE(NULL,'[1]')", "NULL");
    check!(r#"SELECT JSON_MERGE_PATCH('{"a":1}',NULL)"#, "NULL");
    check!(r#"SELECT JSON_MERGE_PATCH(NULL,'{"a":1}')"#, "NULL");
    check!(
        r#"SELECT JSON_MERGE_PATCH('{"a":1}',NULL,'{"b":2}')"#,
        "NULL"
    );
    check!(r#"SELECT JSON_MERGE_PRESERVE('{"a":1}',NULL)"#, "NULL");

    // The `json` error class, with TiDB's own codes.
    let mut code = |sql: &str| match session.run(sql) {
        Err(error) => error.to_mysql_error().code,
        Ok(output) => panic!("expected an error from {sql}, got {output:?}"),
    };
    assert_eq!(code(r#"SELECT JSON_SET('{"a":1}','xx',1)"#), 3143);
    assert_eq!(code(r#"SELECT JSON_SET('{"a":1}','$[*]',1)"#), 3149);
    assert_eq!(code(r#"SELECT JSON_SET('{"a":1}','$.*',1)"#), 3149);
    assert_eq!(code(r#"SELECT JSON_SET('{"a":1}','$**.a',1)"#), 3149);
    assert_eq!(code("SELECT JSON_REMOVE('[1]','$[*]')"), 3149);
    assert_eq!(code("SELECT JSON_ARRAY_APPEND('[1]','$[*]',1)"), 3149);
    // `$` is vacuous for REMOVE and not an array cell for ARRAY_INSERT.
    assert_eq!(code(r#"SELECT JSON_REMOVE('{"a":1}','$')"#), 3153);
    assert_eq!(code("SELECT JSON_ARRAY_INSERT('[1]','$',1)"), 3165);
    assert_eq!(code(r#"SELECT JSON_ARRAY_INSERT('{"a":1}','$.a',2)"#), 3165);
    assert_eq!(code(r#"SELECT JSON_SET('nope','$.a',1)"#), 3140);
    assert_eq!(code(r#"SELECT JSON_MERGE_PATCH('nope','{}')"#), 3140);
    // A MERGE argument must be a JSON string or a JSON value.
    assert_eq!(code("SELECT JSON_MERGE_PRESERVE('[1]',3)"), 3146);
    assert_eq!(code(r#"SELECT JSON_MERGE_PATCH('{"a":1}',3)"#), 3146);
    let wildcard_error = session
        .run(r#"select json_array_append('{"a": [1], "b": [2]}', '$[*]', 9)"#)
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(wildcard_error.code, 3149);
    assert_eq!(
        wildcard_error.message,
        "In this situation, path expressions may not contain the * and ** tokens or an array range."
    );

    // JSON_MERGE is deprecated: it computes the same value as
    // JSON_MERGE_PRESERVE and adds warning 1681.
    assert_eq!(
        row_text(session.run("SELECT JSON_MERGE('[1]','[2]')")),
        vec![vec!["[1, 2]".to_owned()]]
    );
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        vec![vec![
            "Warning".to_owned(),
            "1681".to_owned(),
            "JSON_MERGE is deprecated and will be removed in a future release.".to_owned(),
        ]]
    );
    // A NULL argument returns before Go appends the warning.
    assert_eq!(
        row_text(session.run("SELECT JSON_MERGE(NULL,'[1]')")),
        vec![vec!["NULL".to_owned()]]
    );
    assert!(row_text(session.run("SHOW WARNINGS")).is_empty());
}

/// JSON columns retain BinaryJSON, type JSON (245) and the binary charset.
/// Go table.CastValue parses and canonicalizes written JSON text.
#[test]
fn json_column_type() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE tj (id BIGINT PRIMARY KEY, j JSON)")
        .unwrap();
    for sql in [
        r#"INSERT INTO tj VALUES (1,'{"b":2,"a":1}')"#,
        "INSERT INTO tj VALUES (2,'[1,2,3]')",
        "INSERT INTO tj VALUES (3,NULL)",
        "INSERT INTO tj VALUES (4,'null')",
        r#"INSERT INTO tj VALUES (5,'"str"')"#,
        // A non-string SQL value becomes its own JSON scalar; TRUE is
        // the INTEGER 1, not the JSON boolean.
        "INSERT INTO tj VALUES (6, 7)",
        "INSERT INTO tj VALUES (7, TRUE)",
        "INSERT INTO tj VALUES (8, 1.5)",
    ] {
        session.run(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }

    session
        .run("CREATE TABLE arrow_json (id INT PRIMARY KEY, j JSON)")
        .unwrap();
    session
        .run(r#"INSERT INTO arrow_json VALUES (1, '{"a":5,"b":"hi","k":"str","n":42}')"#)
        .unwrap();
    for (sql, expected, json_result) in [
        ("SELECT j -> '$.a' FROM arrow_json", "5", true),
        ("SELECT j ->> '$.b' FROM arrow_json", "hi", false),
        ("SELECT j->>'$.k' FROM arrow_json", "str", false),
        ("SELECT j->'$.k' FROM arrow_json", "\"str\"", true),
        (
            "SELECT id FROM arrow_json WHERE j->>'$.n' = '42'",
            "1",
            false,
        ),
    ] {
        let StmtOutput::Rows { columns, rows } = session.run_with_columns(sql).unwrap() else {
            panic!("expected rows for {sql}");
        };
        if json_result {
            assert_eq!(
                columns[0].1.code(),
                tidb_datatype::FieldTypeCode::Json,
                "{sql}"
            );
            assert!(
                matches!(&rows[0][0], Datum::Json(_)),
                "{sql}: {:?}",
                rows[0][0]
            );
        }
        assert_eq!(row_text(Ok(StmtResult::Rows(rows))), [[expected]], "{sql}");
    }

    assert_eq!(
        row_text(session.run("SELECT id, j FROM tj ORDER BY id")),
        vec![
            vec!["1".to_owned(), r#"{"a": 1, "b": 2}"#.to_owned()],
            vec!["2".to_owned(), "[1, 2, 3]".to_owned()],
            vec!["3".to_owned(), "NULL".to_owned()],
            vec!["4".to_owned(), "null".to_owned()],
            vec!["5".to_owned(), r#""str""#.to_owned()],
            vec!["6".to_owned(), "7".to_owned()],
            vec!["7".to_owned(), "1".to_owned()],
            vec!["8".to_owned(), "1.5".to_owned()],
        ]
    );
    assert_eq!(
        row_text(session.run("SELECT JSON_TYPE(j) FROM tj ORDER BY id")),
        ["OBJECT", "ARRAY", "NULL", "NULL", "STRING", "INTEGER", "INTEGER", "DOUBLE",]
            .map(|t| vec![t.to_owned()])
            .to_vec()
    );
    // A JSON column feeds the JSON builtins as a document.
    assert_eq!(
        row_text(session.run(r#"SELECT JSON_SET(j,'$.c',3) FROM tj WHERE id=1"#)),
        vec![vec![r#"{"a": 1, "b": 2, "c": 3}"#.to_owned()]]
    );
    assert_eq!(
        row_text(session.run(r#"SELECT JSON_EXTRACT(j,'$.a') FROM tj WHERE id=1"#)),
        vec![vec!["1".to_owned()]]
    );
    // A JSON column used as a mutation value keeps its structure.
    assert_eq!(
        row_text(session.run(r#"SELECT JSON_SET('{}','$.a',j) FROM tj WHERE id=1"#)),
        vec![vec![r#"{"a": {"a": 1, "b": 2}}"#.to_owned()]]
    );
    assert_eq!(
        row_text(session.run(r#"SELECT id FROM tj WHERE JSON_EXTRACT(j,'$.a') = 1"#)),
        vec![vec!["1".to_owned()]]
    );
    assert_eq!(
        row_text(session.run("SELECT id FROM tj WHERE j IS NULL")),
        vec![vec!["3".to_owned()]]
    );

    // The wire type: `JSON` (245), binary charset, like TiDB.
    let StmtOutput::Rows { columns, .. } = session
        .run_with_columns("SELECT j FROM tj WHERE id=1")
        .unwrap()
    else {
        panic!("expected rows");
    };
    assert_eq!(columns[0].1.code(), tidb_datatype::FieldTypeCode::Json);
    assert_eq!(columns[0].1.charset_name(), "binary");

    // A malformed document is the PARSER's own 3140, not the generic
    // 1366 every other bad column value reports -- and it stays an
    // error, because there is no truncated document to store.
    macro_rules! failure {
        ($sql:expr) => {
            match session.run($sql) {
                Err(error) => error.to_mysql_error(),
                Ok(output) => panic!("expected an error from {}, got {output:?}", $sql),
            }
        };
    }
    assert_eq!(failure!("INSERT INTO tj VALUES (9,'nope')").code, 3140);
    assert_eq!(
        failure!("INSERT INTO tj VALUES (10,'')").message,
        "Invalid JSON text: The document is empty"
    );
    // A JSON column can be neither indexed nor given a default.
    assert_eq!(failure!("CREATE TABLE tj3 (j JSON, KEY(j))").code, 3152);
    assert_eq!(failure!("CREATE TABLE tj4 (j JSON PRIMARY KEY)").code, 3152);
    assert_eq!(
        failure!(r#"CREATE TABLE tj9 (j JSON DEFAULT '{}')"#).code,
        1101
    );
    // DEFAULT NULL is the one default a JSON column may carry.
    session
        .run("CREATE TABLE tj2 (j JSON DEFAULT NULL, k JSON NOT NULL)")
        .unwrap();

    // UPDATE writes a mutated document back through the same cast.
    session
        .run(r#"UPDATE tj SET j = JSON_SET(j,'$.z',1) WHERE id=1"#)
        .unwrap();
    assert_eq!(
        row_text(session.run("SELECT j FROM tj WHERE id=1")),
        vec![vec![r#"{"a": 1, "b": 2, "z": 1}"#.to_owned()]]
    );

    // SHOW reports the declared type.
    assert_eq!(
        row_text(session.run("SHOW COLUMNS FROM tj"))[1][..2],
        ["j".to_owned(), "json".to_owned()]
    );
    assert!(row_text(session.run("SHOW CREATE TABLE tj"))[0][1].contains("`j` json DEFAULT NULL"));
}

/// `json_schema_valid` is in Go's `GAFunction4ExpressionIndex`
/// (`pkg/sessionctx/variable/varsutil.go`) and is evaluated with TiDB's
/// qri-io draft-2019-09 schema contract at both the SELECT and expression-
/// index doors.
#[test]
fn json_schema_valid_is_evaluated_at_both_expression_index_doors() {
    let mut session = Session::new();
    assert_eq!(
        row_text(session.run("SELECT json_schema_valid('{\"type\":\"object\"}', '{}')")),
        vec![vec!["1".to_owned()]],
    );

    session.run("CREATE TABLE t (j JSON)").unwrap();
    session
        .run("CREATE INDEX i ON t ((json_schema_valid('{\"type\":\"object\"}', j)))")
        .unwrap();
    // A name Go does not allow still reports the distinct allowlist error.
    crate::tests_support::assert_err(
        session.run("CREATE INDEX i2 ON t ((json_depth(j) + length(cast(j as char))))"),
        8200,
        "Unsupported creating expression index containing unsafe functions without \
         allow-expression-index in config",
    );
}

/// Both schema validation functions are in Go's `booleanFunctions`, so their
/// integer results render as JSON booleans when nested in `JSON_ARRAY`.
#[test]
fn json_validation_results_render_as_json_booleans() {
    let mut session = Session::new();
    assert_eq!(
        row_text(session.run(
            "SELECT JSON_ARRAY(json_valid('{}'), json_valid('not json'), \
             json_schema_valid('{}', '{}'))",
        )),
        vec![vec!["[true, false, true]".to_owned()]],
    );
}

/// CAST preserves Go's binary JSON type names. Unsigned integers retain
/// UNSIGNED INTEGER, temporal values retain their type and MaxFsp rules,
/// and binary literals produce Opaque JSON reported as BLOB.
#[test]
fn cast_as_json_keeps_gos_typed_names() {
    let mut session = Session::new();
    let text = |session: &mut Session, sql: &str| match session.run(sql) {
        Ok(StmtResult::Rows(rows)) => Ok(datum_text(&rows[0][0]).unwrap()),
        Ok(other) => panic!("expected rows, got {other:?}"),
        Err(error) => Err(format!("{error:?}")),
    };

    assert_eq!(
        text(
            &mut session,
            "SELECT json_type(cast(cast(1 as unsigned) as json))"
        ),
        Ok("UNSIGNED INTEGER".to_owned())
    );
    // The typed arms, name and printed document both matching Go.
    for (sql, expected) in [
        (
            "SELECT json_type(cast(cast('2020-01-01' as date) as json))",
            "DATE",
        ),
        (
            "SELECT json_type(cast(cast('2020-01-01 00:00:00' as datetime) as json))",
            "DATETIME",
        ),
        (
            "SELECT json_type(cast(cast('12:30:00' as time) as json))",
            "TIME",
        ),
        ("SELECT json_type(cast(x'aabb' as json))", "BLOB"),
        (
            "SELECT cast(cast('2020-01-01' as date) as json)",
            "\"2020-01-01\"",
        ),
        (
            "SELECT cast(cast('2020-01-01 00:00:00' as datetime) as json)",
            "\"2020-01-01 00:00:00.000000\"",
        ),
        (
            "SELECT cast(cast('12:30:00' as time) as json)",
            "\"12:30:00.000000\"",
        ),
        ("SELECT cast(x'aabb' as json)", "\"base64:type253:qrs=\""),
    ] {
        assert_eq!(text(&mut session, sql), Ok(expected.to_owned()), "{sql}");
    }
    // The paths that do NOT go through a typed literal agree with Go.
    assert_eq!(
        text(&mut session, "SELECT json_type('1')"),
        Ok("INTEGER".to_owned())
    );
    assert_eq!(
        text(&mut session, "SELECT json_type('[1,2]')"),
        Ok("ARRAY".to_owned())
    );
    assert_eq!(
        text(&mut session, "SELECT json_type('{\"a\":1}')"),
        Ok("OBJECT".to_owned())
    );
}

/// `planner/core/integration.test`'s TestApproxCountDistinctInPartitionTable:
/// with `tidb_opt_agg_push_down` the aggregate is split across the static
/// partition union, each partition's HashAgg running Go's
/// `approxCountDistinctPartial1` (its output is the `Serialize`d sketch) and
/// the top one `approxCountDistinctFinal` (merging those sketches). The port
/// ran every mode as the complete aggregate, so the partial count landed in
/// the sketch column and the statement panicked; the answer is TiDB's.
#[test]
fn approx_count_distinct_merges_partial_sketches_across_a_partition_union() {
    let mut session = Session::new();
    session
        .run(
            "create table t(a int(11), b int) partition by range (a) \
             (partition p0 values less than (3), partition p1 values less than maxvalue)",
        )
        .unwrap();
    session
        .run("insert into t values(1, 1), (2, 1), (3, 1), (4, 2), (4, 2)")
        .unwrap();
    session.run("set session tidb_opt_agg_push_down=1").unwrap();
    session.run("set @@tidb_partition_prune_mode='static'").unwrap();
    assert_eq!(
        row_text(session.run(
            "select approx_count_distinct(a), b from t group by b order by b desc"
        )),
        vec![vec!["1", "2"], vec!["3", "1"]]
    );
}

/// One cell, or the MySQL error code the statement fails with.
fn json_answer(session: &mut Session, sql: &str) -> String {
    match session.run(sql) {
        Ok(_) => row_text(session.run(sql))[0][0].clone(),
        Err(error) => format!("ERR {}", error.to_mysql_error().code),
    }
}

fn json_args_session() -> Session {
    let mut session = Session::new();
    session
        .run("create table t (a int, b varbinary(10), c varchar(10), j json)")
        .unwrap();
    session
        .run("insert into t values (1, 'x', '{}', '{}')")
        .unwrap();
    session
}

/// Go's build-time `verifyJSONArgsType`, for the 13 function classes that
/// call it, and `json_object`'s binary-key refusal; every answer captured
/// from Go on this branch. Only those classes refuse a non-JSON argument:
/// the modify family casts an integer document to a JSON number.
#[test]
fn json_argument_types_are_verified_like_go() {
    let mut session = json_args_session();
    for (sql, want) in [
        ("select json_set(1, '$', 2)", "2"),
        ("select json_remove(1, '$[0]')", "1"),
        ("select json_insert(1, '$.a', 2)", "1"),
        ("select json_length(1)", "1"),
        ("select json_extract(1, '$')", "ERR 3146"),
        ("select json_extract(a, '$') from t", "ERR 3146"),
        ("select a->'$' from t", "ERR 3146"),
        ("select json_type(1)", "ERR 3146"),
        ("select json_unquote(1)", "ERR 3064"),
        ("select json_unquote(b) from t", "ERR 3144"),
        ("select json_contains_path(1, 'one', '$.a')", "ERR 3146"),
        (
            "select json_contains_path(b, 'one', '$.a') from t",
            "ERR 3144",
        ),
        ("select json_search(1, 'one', '$.a')", "ERR 3146"),
        ("select json_keys(b) from t", "ERR 3144"),
        ("select json_contains('{}', 123)", "ERR 3146"),
        ("select json_overlaps('[]', b) from t", "ERR 3144"),
        ("select 1 member of (1)", "ERR 3146"),
        ("select 1 member of (b) from t", "ERR 3144"),
        ("select json_schema_valid('{}', 1)", "ERR 3146"),
        ("select json_merge_preserve('{}', 1)", "ERR 3146"),
        ("select json_merge('{}', b) from t", "ERR 3144"),
        ("select json_object(b, a) from t", "ERR 3144"),
        (
            r#"select json_object('k', b) from t"#,
            r#"{"k": "base64:type15:eA=="}"#,
        ),
        ("select json_schema_valid(NULL, concat('x', 1 / 0))", "NULL"),
    ] {
        assert_eq!(json_answer(&mut session, sql), want, "{sql}");
    }
    // The NULL schema has taken the DECIMAL document's type
    // (`typeInferForNull`) before the check, so Go names argument 1.
    let error = session
        .run("select json_schema_valid(NULL, 1 / 0)")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 3146);
    assert!(error.message.contains("argument 1"), "{}", error.message);
}

/// A binary-string document is Go's opaque JSON value (`WrapWithCastAsJSON`),
/// and the readers and modifiers run on `BinaryJSON` as Go's do.
#[test]
fn binary_documents_and_modifiers_answer_like_go() {
    let mut session = json_args_session();
    for (sql, want) in [
        ("select json_length(b) from t", "1"),
        ("select json_depth(b) from t", "1"),
        ("select json_pretty(b) from t", r#""base64:type15:eA==""#),
        ("select json_storage_size(b) from t", "4"),
        ("select json_valid(b) from t", "0"),
        ("select json_set(b, '$', 1) from t", "1"),
        (
            "select json_set(b, '$.a', 2) from t",
            r#""base64:type15:eA==""#,
        ),
        ("select json_replace(b, '$', 2) from t", "2"),
        (
            "select json_array_append(b, '$', 1) from t",
            r#"["base64:type15:eA==", 1]"#,
        ),
        (
            "select json_array_insert(b, '$[0]', 1) from t",
            r#""base64:type15:eA==""#,
        ),
        (
            "select json_remove(b, '$[0]') from t",
            r#""base64:type15:eA==""#,
        ),
        (
            "select cast(binary 'aa' as json)",
            r#""base64:type254:YWE=""#,
        ),
        ("select json_type(cast(binary 'aa' as json))", "BLOB"),
        (
            "select json_objectagg('a', b'010101')",
            r#"{"a": "base64:type253:FQ=="}"#,
        ),
        (
            "select json_type(json_extract(json_objectagg('a', b'010101'), '$.a'))",
            "BLOB",
        ),
        (
            "select json_array_append('[1]', '$', json_array(2, 3))",
            "[1, [2, 3]]",
        ),
        (
            "select json_array_append('[1]', '$', '[2]')",
            r#"[1, "[2]"]"#,
        ),
        (
            r#"select json_array_append('{"a":1}', '$', 2)"#,
            r#"[{"a": 1}, 2]"#,
        ),
        ("select json_insert('[1]', '$[5]', 2)", "[1, 2]"),
        ("select json_remove('[1,2,3]', '$[0]', '$[0]')", "[3]"),
        (r#"select json_remove('{"a":1}', '$', '$[')"#, "ERR 3143"),
        ("select json_set('{}', '$.a', 1, '$.*', 2)", "ERR 3149"),
        ("select json_array_insert('[1]', '$.a', 2)", "ERR 3165"),
        (
            "select json_array_insert('[1,2]', '$[last-1]', 9)",
            "[9, 1, 2]",
        ),
        (
            "select json_set('[1]', concat('$', repeat('[0]', 101)), 1)",
            "[1]",
        ),
        (r#"select json_storage_size('{"a": 1}')"#, "29"),
        (
            r#"select json_extract('{"*": 1, "a": 2}', '$."*"')"#,
            "[1, 2]",
        ),
        // Go master e86b42ec9cf: `to` must be followed by whitespace.
        ("select json_extract('[1,2]', '$[0 to]')", "ERR 3143"),
        ("select json_extract('[1,2,3]', '$[1')", "ERR 3143"),
    ] {
        assert_eq!(json_answer(&mut session, sql), want, "{sql}");
    }
}

/// Go refuses a document nested deeper than 100 with 3157, whether it was
/// built or parsed, and decides validity with `encoding/json`'s scanner, which
/// has no 128-level limit.
#[test]
fn json_depth_limits_answer_like_go() {
    let mut session = Session::new();
    for (sql, want) in [
        (
            "select json_valid(concat(repeat('[', 200), repeat(']', 200)))",
            "1",
        ),
        (
            "select cast(concat(repeat('[', 200), repeat(']', 200)) as json)",
            "ERR 3157",
        ),
        (
            "select cast(concat(repeat('[', 200), repeat(']', 199)) as json)",
            "ERR 3140",
        ),
        (
            "select json_depth(cast(concat(repeat('[', 101), repeat(']', 101)) as json))",
            "101",
        ),
        (
            r#"select json_schema_valid(concat('{"foo": ', repeat('[', 1000), repeat(']', 1000), '}'), json_object())"#,
            "ERR 3157",
        ),
        (r#"select json_valid('"\ud800"')"#, "1"),
    ] {
        assert_eq!(json_answer(&mut session, sql), want, "{sql}");
    }
    session.run("create table t (a json)").unwrap();
    let cte = |depth: usize| {
        format!(
            "insert into t with recursive c1 as (select cast(1 as signed) c, json_array(1) as a \
             union select c + 1, json_array_insert(a, concat('$', repeat('[0]', c)), json_array(1)) \
             from c1 where c < {depth}) select a from c1 where c > {}",
            depth - 1
        )
    };
    assert_eq!(json_answer(&mut session, &cte(101)), "ERR 3157");
    session.run(&cte(100)).unwrap();
    assert_eq!(
        json_answer(&mut session, "select json_depth(a) from t"),
        "101"
    );
}

/// A malformed path is `ErrInvalidJSONPath` (3143) where Go evaluates the
/// function itself, and the coprocessor's generic 1105 where the function
/// runs in TiKV -- a pushed-down `json_extract` projection or predicate over
/// a JSON column. Every code captured from Go on this branch.
#[test]
fn json_path_errors_carry_the_code_of_where_they_are_evaluated() {
    let mut session = Session::new();
    session
        .run("create table t (a json, c varchar(10))")
        .unwrap();
    session
        .run(r#"insert into t values ('{"a":1}', '[1]')"#)
        .unwrap();
    for (sql, want) in [
        ("select json_extract(a, 1) from t", "ERR 1105"),
        ("select json_extract(a, '$[') from t", "ERR 1105"),
        (
            "select * from t where json_extract(a, '$[') is null",
            "ERR 1105",
        ),
        ("select json_extract(c, '$[') from t", "ERR 3143"),
        ("select json_remove(a, '$[') from t", "ERR 3143"),
        ("select json_set(a, '$[', 1) from t", "ERR 3143"),
        (r#"select json_remove('{"a":1}', '$', '$[')"#, "ERR 3143"),
        ("select json_extract('[1,2,3]', '$[1 TO 2]')", "ERR 3143"),
    ] {
        assert_eq!(json_answer(&mut session, sql), want, "{sql}");
    }
    // A malformed constant path fails only when the function is evaluated:
    // EXPLAIN succeeds, and an unevaluated call (no rows) never fails.
    session
        .run("explain format='brief' select json_extract('[1,2,3]', '$[1')")
        .unwrap();
    session.run("create table e (a int)").unwrap();
    assert!(row_text(session.run("select json_extract('[1,2,3]', '$[1') from e")).is_empty());
}

/// `JSON_QUOTE` is Go's `encoding/json` encoder (U+2028 escaped, an invalid
/// byte read as U+FFFD) and `JSON_UNQUOTE` checks a quoted argument with
/// `json.Valid` before `types.UnquoteString`, whose own failures are plain Go
/// errors (1105). Every answer captured from Go on this branch.
#[test]
fn json_quote_and_unquote_answer_like_go() {
    let mut session = Session::new();
    for (sql, want) in [
        (
            "select hex(json_quote(concat('a', char(0xE280A8 using utf8mb4), 'b')))",
            "22615C75323032386222",
        ),
        (
            "select json_quote(concat('x', char(8), char(12), char(1), '<>&'))",
            r#""x\b\f\u0001<>&""#,
        ),
        ("select hex(json_quote(x'ff41'))", "22EFBFBD4122"),
        (r#"select json_unquote('"a" "b"')"#, "ERR 3140"),
        (r#"select json_unquote('"\\x"')"#, "ERR 3140"),
        (r#"select json_unquote('"abc')"#, r#""abc"#),
        (r#"select json_unquote('"a\\tb"')"#, "a\tb"),
        (
            r#"select json_unquote(cast('[1, "a"]' as json))"#,
            r#"[1, "a"]"#,
        ),
    ] {
        assert_eq!(json_answer(&mut session, sql), want, "{sql}");
    }
    let error = session
        .run(r#"select json_unquote('"\\ud800"')"#)
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(
        (error.code, error.message.as_str()),
        (1105, "Invalid unicode: d800")
    );
}

/// Go `newBaseBuiltinFuncWithTp`'s argument casts are part of the expression
/// tree, so EXPLAIN prints them: a string argument of a JSON function is cast
/// to JSON (`WrapWithCastAsJSON`), a JSON argument of a string function or of
/// `isnull` to a string. gorun, `explain format='brief'`, each projection.
#[test]
fn json_argument_casts_are_in_the_expression_tree_like_go() {
    let mut session = Session::new();
    session.run("create table t(a varchar(20), j json, i int)").unwrap();
    for (sql, projected) in [
        ("select json_extract(a, '$') from t", "json_extract(cast(test.t.a, json BINARY), $)->Column#6"),
        ("select isnull(j) from t", "isnull(cast(test.t.j, var_string(4294967295)))->Column#6"),
        ("select json_length(a) from t", "json_length(cast(test.t.a, json BINARY))->Column#6"),
        ("select j is null from t", "isnull(cast(test.t.j, var_string(4294967295)))->Column#6"),
        ("select json_unquote(j) from t", "json_unquote(cast(test.t.j, var_string(4294967295)))->Column#6"),
        ("select concat(j, 'x') from t", "concat(cast(test.t.j, var_string(4294967295)), x)->Column#6"),
    ] {
        let rows = crate::tests_support::row_text(session.run(&format!("explain format='brief' {sql}")));
        assert!(rows.iter().any(|row| row.last().is_some_and(|info| info == projected)), "{sql}: {rows:?}");
    }
}

/// Go `ErrJSONObjectKeyTooLong` (8129): the binary encoders refuse an object
/// key longer than `math.MaxUint16` bytes, for `JSON_OBJECT`
/// (`buildBinaryJSONObject`) and `JSON_OBJECTAGG` (`CreateBinaryJSONWithCheck`,
/// `executor/aggregate`) alike.
#[test]
fn a_json_object_key_of_65536_bytes_is_refused_like_go() {
    let mut session = Session::new();
    let refused = |session: &mut Session, sql: &str| {
        let error = session.run(sql).expect_err(sql).to_mysql_error();
        (error.code, error.message)
    };
    let expected = (
        8129,
        "TiDB does not yet support JSON objects with the key length >= 65536".to_owned(),
    );
    assert_eq!(refused(&mut session, "select json_object(repeat('a', 65536), 1)"), expected);
    session.run("create table t_json_objectagg (a mediumtext, b int)").unwrap();
    session
        .run("insert into t_json_objectagg values (repeat('a', 65535), 1), (repeat('b', 65536), 2)")
        .unwrap();
    assert_eq!(
        refused(&mut session, "select json_objectagg(a, b) from t_json_objectagg"),
        expected
    );
}

/// Go `TestIssue41778` (`executor/issues`): an expression the coprocessor
/// cannot take fails the plan with `plannererrors.ErrInternal` (1815),
/// "expression %v cannot be pushed down".
#[test]
fn an_expression_that_cannot_be_pushed_down_is_error_1815_like_go() {
    let mut session = Session::new();
    for sql in [
        "CREATE TABLE ta (a1 json DEFAULT NULL, a2 decimal(31, 1) DEFAULT '0')",
        "CREATE TABLE tb (b1 smallint(6) DEFAULT '-11385', b2 decimal(63, 14) DEFAULT '-6197127648752447138876497216172307937317445669286.98661563645110')",
        "CREATE TABLE tc (c1 text DEFAULT NULL, c2 float NOT NULL DEFAULT '1.8132474', PRIMARY KEY (c2) /*T![clustered_index] CLUSTERED */)",
        "insert into ta values (NULL, 1228.0)",
        "insert into ta values ('\"json string1\"', 623.8)",
        "insert into ta values (NULL, 1337.0)",
    ] {
        session.run(sql).unwrap();
    }
    let sql = "select count(*)from ta where not ( ta.a1 in ( select b2 from tb where not ( ta.a1 in ( select c1 from tc where ta.a2 in ( select b2 from tb where IsNull(ta.a1) ) ) ) ) )";
    let error = session.run(sql).expect_err(sql).to_mysql_error();
    assert_eq!(
        (error.code, error.message.as_str()),
        (
            1815,
            "expression isnull(cast(test.ta.a1, var_string(4294967295))) cannot be pushed down"
        )
    );
}

/// Go `collation_agg_func`: MIN/MAX over a JSON column is a TopN whose
/// coprocessor key order is `Datum.Compare` (`cophandler/topn.go`), which
/// compares JSON documents (`CompareBinaryJSON`).
#[test]
fn min_and_max_over_json_order_documents_like_go() {
    let mut session = Session::new();
    session.run("create table tt(d json)").unwrap();
    for key in ["a", "A", "b", "B", "c", "C"] {
        session
            .run(&format!("insert into tt values (JSON_OBJECT('{key}', '{key}'))"))
            .unwrap();
    }
    let scalar = |session: &mut Session, sql: &str| {
        let (_, rows) = query_text(session, sql);
        rows[0][0].clone()
    };
    assert_eq!(scalar(&mut session, "select min(d) from tt"), r#"{"A": "A"}"#);
    assert_eq!(scalar(&mut session, "select max(d) from tt"), r#"{"c": "c"}"#);
}
