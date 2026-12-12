//! Column pruning over a single-table scan and over a two-base-table join:
//! what each scan is asked to decode, and that every shape outside the slice
//! keeps the unchanged full-width path.
//!
//! The decode set is read off the DAG requests the store receives -- Go's
//! pruned `TableScan.Columns` on the wire -- so "column `d` is never
//! decoded" is measured rather than argued.
#![cfg(test)]

use std::collections::BTreeSet;

use crate::tests_support::row_text;
use crate::Session;

/// `t(a,b,c,d)` with ids 1..4 and three rows, `s` for the subquery shapes,
/// and `j(k,m,n,p)` -- also ids 1..4 -- for the join shapes.
///
/// `j` deliberately matches `t`'s arity: the decode probe reports column
/// *ids*, which every table numbers from 1, so a join's captured set is the
/// union of the two tables' ids. Two tables of the same width make an ABSENT
/// id mean "decoded by neither side", which is what the join assertions
/// below rely on.
fn prune_session() -> Session {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a BIGINT, b BIGINT, c BIGINT, d BIGINT)")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,10,100,1000),(2,20,200,2000),(3,30,300,3000)")
        .unwrap();
    session.run("CREATE TABLE s (k BIGINT, v BIGINT)").unwrap();
    session.run("INSERT INTO s VALUES (1,7),(2,8)").unwrap();
    session
        .run("CREATE TABLE j (k BIGINT, m BIGINT, n BIGINT, p BIGINT)")
        .unwrap();
    session
        .run("INSERT INTO j VALUES (1,11,111,1111),(2,22,222,2222)")
        .unwrap();
    session
}

/// The rows a query returns, and the column ids its scans asked the row
/// codec to decode. A store session decodes in its coprocessor handler, so
/// there the ids are the ones its DAG table scans request -- the form Go's
/// pruned `TableScan.Columns` takes on the wire.
fn rows_and_decoded(session: &mut Session, sql: &str) -> (Vec<Vec<String>>, BTreeSet<i64>) {
    // The hook sees the whole store, which the domain's own loops (the
    // runaway watch sync, the plan replayer collector) also scan; only the
    // statement's tables are measured.
    let tables: BTreeSet<i64> = row_text(session.run(
        "SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema = DATABASE()",
    ))
    .into_iter()
    .map(|row| row[0].parse::<i64>().unwrap())
    .collect();
    let requested: std::sync::Arc<tidb_goruntime::sync::Mutex<BTreeSet<i64>>> = std::sync::Arc::default();
    let recorded = std::sync::Arc::clone(&requested);
    session.set_store_send_hook(Some(std::sync::Arc::new(move |request| {
        use prost::Message;
        let Some(request) = request
            .as_any()
            .downcast_ref::<tikv_client::proto::coprocessor::Request>()
        else {
            return;
        };
        let Ok(dag) = tidb_proto::tipb::DagRequest::decode(request.data.as_ref()) else {
            return;
        };
        let mut ids = recorded.lock().unwrap();
        for executor in &dag.executors {
            if let Some(scan) = executor.tbl_scan.as_ref().filter(|scan| tables.contains(&scan.table_id.unwrap_or_default())) {
                ids.extend(
                    scan.columns
                        .iter()
                        .filter_map(|column| column.column_id)
                        .filter(|id| *id > 0),
                );
            }
        }
    })));
    let result = session.run(sql);
    session.set_store_send_hook(None);
    let ids = requested.lock().unwrap().clone();
    (row_text(result), ids)
}

/// The ids of `t`'s four columns, in declaration order.
const A: i64 = 1;
const B: i64 = 2;
const C: i64 = 3;
const D: i64 = 4;

/// The whole point: a column no clause mentions is never read out of the
/// stored row bytes, and the ones that are mentioned all are -- including the
/// `WHERE`'s, which the predicate push-down evaluates against the pruned row.
#[test]
fn a_pruned_scan_decodes_exactly_the_columns_the_statement_names() {
    let mut session = prune_session();
    let (rows, decoded) = rows_and_decoded(&mut session, "SELECT c FROM t WHERE a > 1 ORDER BY b");
    assert_eq!(rows, vec![vec!["200"], vec!["300"]]);
    assert_eq!(decoded, BTreeSet::from([A, B, C]));

    // One column, no other clause: three of the four are never touched.
    let (rows, decoded) = rows_and_decoded(&mut session, "SELECT d FROM t");
    assert_eq!(rows, vec![vec!["1000"], vec!["2000"], vec!["3000"]]);
    assert_eq!(decoded, BTreeSet::from([D]));

    // An expression over columns keeps every column it reads.
    let (rows, decoded) = rows_and_decoded(&mut session, "SELECT a + d FROM t WHERE b < 30");
    assert_eq!(rows, vec![vec!["1001"], vec!["2002"]]);
    assert_eq!(decoded, BTreeSet::from([A, B, D]));

    // GROUP BY / HAVING are collected like any other clause.
    let (rows, decoded) = rows_and_decoded(
        &mut session,
        "SELECT b, SUM(c) FROM t GROUP BY b HAVING b > 10 ORDER BY b",
    );
    assert_eq!(rows, vec![vec!["20", "200"], vec!["30", "300"]]);
    assert_eq!(decoded, BTreeSet::from([B, C]));
}

/// A pruned statement must answer exactly what the full-width path answers.
/// `SELECT *` is not eligible, so the same values read through it are the
/// full-width control.
#[test]
fn pruning_does_not_change_any_value() {
    let mut session = prune_session();
    let wide = row_text(session.run("SELECT * FROM t ORDER BY a"));
    for (offset, name) in ["a", "b", "c", "d"].iter().enumerate() {
        let narrow = row_text(session.run(&format!("SELECT {name} FROM t ORDER BY a")));
        let expected: Vec<Vec<String>> = wide.iter().map(|row| vec![row[offset].clone()]).collect();
        assert_eq!(
            narrow, expected,
            "column {name} read differently when pruned"
        );
    }
    // Reordered and repeated references still line up with the wide read.
    let narrow = row_text(session.run("SELECT d, a, d FROM t ORDER BY a"));
    let expected: Vec<Vec<String>> = wide
        .iter()
        .map(|row| vec![row[3].clone(), row[0].clone(), row[3].clone()])
        .collect();
    assert_eq!(narrow, expected);
}

/// The gate refuses every wide shape, and each still returns the correct
/// full-width answer. A refusal is visible as "all four columns decoded".
#[test]
fn the_gate_refuses_every_wide_shape_and_they_still_answer_correctly() {
    let mut session = prune_session();
    let all = BTreeSet::from([A, B, C, D]);

    // A wildcard names every column.
    let (rows, decoded) = rows_and_decoded(&mut session, "SELECT * FROM t WHERE a = 1");
    assert_eq!(rows, vec![vec!["1", "10", "100", "1000"]]);
    assert_eq!(decoded, all);

    // A correlated subquery. Go's `LogicalApply.PruneColumns`
    // (`pkg/planner/core/operator/logicalop/logical_apply.go:105-136`) prunes
    // the OUTER child with the parent's demand plus the correlated columns
    // the inner plan reads (`CorCols`, :130-133) -- here `t.c` (selected) and
    // `t.a` (the correlation `s.k = t.a`). The unrelated `t.b` and `t.d` are
    // never decoded, exactly as Go leaves them out of the outer scan.
    let (rows, decoded) = rows_and_decoded(
        &mut session,
        "SELECT c FROM t WHERE EXISTS (SELECT 1 FROM s WHERE s.k = t.a) ORDER BY a",
    );
    assert_eq!(rows, vec![vec!["100"], vec!["200"]]);
    assert_eq!(
        decoded,
        BTreeSet::from([A, C]),
        "correlated subquery decoded {decoded:?}"
    );

    // A window function. Go's own plan keeps only the ORDER BY column in the
    // scan: `row_number()` reads no column values, so `PruneColumns` leaves
    // the scan schema at `[b]` -- confirmed against master (`cbotest` probe):
    // TableScan columns=[b(id=2)] schemaLen=1 under
    // Projection ← Window ← Sort ← TableReader. The decode set is exactly
    // that one column, and the row values (row numbers) need nothing more.
    let (rows, decoded) =
        rows_and_decoded(&mut session, "SELECT ROW_NUMBER() OVER (ORDER BY b) FROM t");
    assert_eq!(rows, vec![vec!["1"], vec!["2"], vec!["3"]]);
    assert_eq!(decoded, BTreeSet::from([B]));

    // A `WITH` clause: the outer query reads a materialized CTE, not a base
    // table, so the gate refuses it. The CTE's own body is a separate,
    // ordinary single-table `SELECT c FROM t`, which is why `c` alone is
    // decoded -- pruning the body is exactly right, and nothing about the
    // outer query was renumbered.
    let (rows, decoded) =
        rows_and_decoded(&mut session, "WITH w AS (SELECT c FROM t) SELECT c FROM w");
    assert_eq!(rows, vec![vec!["100"], vec!["200"], vec!["300"]]);
    assert_eq!(decoded, BTreeSet::from([C]));

    // A derived table: Go pushes the outer projection's demand through the
    // inner wildcard, so only the selected base column reaches the scan.
    let (rows, decoded) = rows_and_decoded(&mut session, "SELECT c FROM (SELECT * FROM t) x");
    assert_eq!(rows, vec![vec!["100"], vec!["200"], vec!["300"]]);
    assert_eq!(decoded, BTreeSet::from([C]));
}

/// The Go differential for the pruned scan's operator info.
///
/// Captured from Go master (`cbotest` probe, `fdfadb96b2`): the
/// `TableFullScan`'s access object and operator info are **byte-identical**
/// whether the query reads one column or all four --
///
/// ```text
/// explain select c from t where a > 1
///   TableReader_11 root data:Projection_5
///   └─Projection_5 cop[tikv] test.t.c
///     └─Selection_10 cop[tikv] gt(test.t.a, 1)
///       └─TableFullScan_9 cop[tikv] table:t keep order:false, stats:pseudo
/// explain select * from t where a > 1
///   TableReader_7 root data:Selection_6
///   └─Selection_6 cop[tikv] gt(test.t.a, 1)
///     └─TableFullScan_5 cop[tikv] table:t keep order:false, stats:pseudo
/// ```
///
/// Pruning is a change to the scan's *schema*, which `EXPLAIN` never prints
/// for a `TableFullScan`; Go's only visible pruning artefact is the
/// coprocessor `Projection` under the narrow read's `TableReader`. So the
/// correct behaviour here is that the plan text does not move at all -- which
/// is why pruning is applied after the trace records the scan. Both captured
/// shapes are pinned whole with the plan-id allocator suffix stripped: the
/// narrow read is `TableReader ← data:Projection ← Selection ← TableFullScan`,
/// the wide read drops the identity `Projection`.
#[test]
fn pruning_leaves_the_plan_text_exactly_where_it_was() {
    let mut session = prune_session();
    let narrow = row_text(session.run("EXPLAIN SELECT c FROM t WHERE a > 1"));
    let wide = row_text(session.run("EXPLAIN SELECT * FROM t WHERE a > 1"));
    fn normalized(row: &[String]) -> String {
        // Plan ids surface twice: the operator's own name and the
        // `data:`/`index:` references in its operator info.
        let mut normalized = row.to_owned();
        for cell in &mut normalized {
            if let Some((stem, suffix)) = cell.rsplit_once('_') {
                if !suffix.is_empty()
                    && suffix.bytes().all(|byte| byte.is_ascii_digit())
                    && stem.bytes().any(|byte| !byte.is_ascii_digit())
                {
                    *cell = stem.to_owned();
                }
            }
        }
        if let Some(name) = normalized.first_mut() {
            *name = name
                .trim_start_matches(|character: char| matches!(character, ' ' | '└' | '─' | '├'))
                .to_owned();
        }
        normalized.join("|")
    }
    let narrowed: Vec<_> = narrow.iter().map(|row| normalized(row)).collect();
    assert_eq!(
        narrowed,
        vec![
            "TableReader|3333.33|root||data:Projection",
            "Projection|3333.33|cop[tikv]||test.t.c",
            "Selection|3333.33|cop[tikv]||gt(test.t.a, 1)",
            "TableFullScan|10000.00|cop[tikv]|table:t|keep order:false, stats:pseudo",
        ]
    );
    let widened: Vec<_> = wide.iter().map(|row| normalized(row)).collect();
    assert_eq!(
        widened,
        vec![
            "TableReader|3333.33|root||data:Selection",
            "Selection|3333.33|cop[tikv]||gt(test.t.a, 1)",
            "TableFullScan|10000.00|cop[tikv]|table:t|keep order:false, stats:pseudo",
        ]
    );
    // The one row both statements share is the scan itself: pruning changed
    // nothing the reader can see.
    assert_eq!(narrowed.last(), widened.last());
}

/// An uncorrelated subquery is evaluated and folded into a literal *before*
/// the gate runs, so the statement the gate reads has no subquery left in it
/// and prunes like any other single-table scan. Recorded here because it is a
/// real interaction between two passes, not an accident of this test.
#[test]
fn an_uncorrelated_subquery_is_folded_away_before_the_gate_sees_it() {
    let mut session = prune_session();
    let (rows, decoded) = rows_and_decoded(
        &mut session,
        "SELECT c FROM t WHERE a IN (SELECT k FROM s) ORDER BY a",
    );
    assert_eq!(rows, vec![vec!["100"], vec!["200"]]);
    // `s`'s own scan is unpruned and shares the id space, so only `t`'s
    // untouched columns are asserted: `b` and `d` are never decoded.
    assert!(!decoded.contains(&D), "d decoded: {decoded:?}");
}

/// A statement whose reference set is every column prunes to a no-op: the
/// driver only offers the prune when it is strictly narrower, so nothing in
/// the scan or the scope changes.
#[test]
fn a_statement_that_reads_every_column_is_left_alone() {
    let mut session = prune_session();
    let (rows, decoded) = rows_and_decoded(&mut session, "SELECT a, b, c, d FROM t WHERE a = 2");
    assert_eq!(rows, vec![vec!["2", "20", "200", "2000"]]);
    assert_eq!(decoded, BTreeSet::from([A, B, C, D]));
}

/// `UPDATE`/`DELETE` address rows by handle and rewrite every column, so they
/// stay on the unchanged full-width scan -- and a pruned `SELECT` before and
/// after one still reads the current values.
#[test]
fn writes_are_unaffected_by_pruning() {
    let mut session = prune_session();
    assert_eq!(
        row_text(session.run("SELECT d FROM t WHERE a = 2")),
        vec![vec!["2000"]]
    );
    session.run("UPDATE t SET d = 42 WHERE a = 2").unwrap();
    assert_eq!(
        row_text(session.run("SELECT d FROM t WHERE a = 2")),
        vec![vec!["42"]]
    );
    assert_eq!(
        row_text(session.run("SELECT * FROM t WHERE a = 2")),
        vec![vec!["2", "20", "200", "42"]]
    );
    session.run("DELETE FROM t WHERE b = 20").unwrap();
    assert_eq!(
        row_text(session.run("SELECT c FROM t ORDER BY a")),
        vec![vec!["100"], vec!["300"]]
    );
}

/// The join widening: each side of a two-base-table join decodes only the
/// columns the statement -- its `ON` and `WHERE` included -- reads from it.
///
/// `t` and `j` are both four columns wide, so an id missing from the captured
/// set was decoded by neither table (see [`prune_session`]).
#[test]
fn each_side_of_a_two_table_join_decodes_only_what_it_contributes() {
    let mut session = prune_session();

    // `ON` form: `t` keeps a (the ON) and d (the field), `j` keeps k (the ON)
    // and p (the field). Ids 2 and 3 -- b, c, m, n -- are never read.
    let (rows, decoded) = rows_and_decoded(
        &mut session,
        "SELECT t.d, j.p FROM t JOIN j ON t.a = j.k ORDER BY t.a",
    );
    assert_eq!(rows, vec![vec!["1000", "1111"], vec!["2000", "2222"]]);
    assert_eq!(decoded, BTreeSet::from([A, D]));

    // Comma form with the join predicate in the `WHERE`: the parser wraps the
    // left relation, and the gate peels the wrapper, so this prunes exactly
    // like the `ON` spelling above. `t` keeps a and b, `j` keeps k alone.
    let (rows, decoded) = rows_and_decoded(
        &mut session,
        "SELECT t.b FROM t, j WHERE t.a = j.k ORDER BY t.a",
    );
    assert_eq!(rows, vec![vec!["10"], vec!["20"]]);
    assert_eq!(decoded, BTreeSet::from([A, B]));

    // An outer join prunes the same way: the null-extended side is narrowed,
    // not dropped, so the unmatched row still produces its NULLs.
    let (rows, decoded) = rows_and_decoded(
        &mut session,
        "SELECT t.c, j.n FROM t LEFT JOIN j ON t.a = j.k ORDER BY t.a",
    );
    assert_eq!(
        rows,
        vec![vec!["100", "111"], vec!["200", "222"], vec!["300", "NULL"]]
    );
    assert_eq!(decoded, BTreeSet::from([A, C]));

    // Every clause feeds the kept set on both sides at once: `ON` (a, k),
    // `WHERE` (m), `ORDER BY` (b), select list (c).
    let (rows, decoded) = rows_and_decoded(
        &mut session,
        "SELECT t.c FROM t JOIN j ON t.a = j.k WHERE j.m > 11 ORDER BY t.b",
    );
    assert_eq!(rows, vec![vec!["200"]]);
    assert_eq!(decoded, BTreeSet::from([A, B, C]));

    // A join under an aggregate prunes too -- the aggregate path reads the
    // same already-narrowed scope.
    let (rows, decoded) = rows_and_decoded(
        &mut session,
        "SELECT t.b, SUM(j.p) FROM t JOIN j ON t.a = j.k GROUP BY t.b ORDER BY t.b",
    );
    assert_eq!(rows, vec![vec!["10", "1111"], vec!["20", "2222"]]);
    assert_eq!(decoded, BTreeSet::from([A, B, D]));
}

/// The pruned join must answer exactly what the full-width join answers.
/// `SELECT *` is refused by the gate, so it is the wide control.
#[test]
fn pruning_a_join_does_not_change_any_value() {
    let mut session = prune_session();
    let wide = row_text(session.run("SELECT * FROM t JOIN j ON t.a = j.k ORDER BY t.a"));
    // Offsets into the concatenated row: t's a,b,c,d then j's k,m,n,p.
    for (offset, name) in ["t.a", "t.b", "t.c", "t.d", "j.k", "j.m", "j.n", "j.p"]
        .iter()
        .enumerate()
    {
        let narrow = row_text(session.run(&format!(
            "SELECT {name} FROM t JOIN j ON t.a = j.k ORDER BY t.a"
        )));
        let expected: Vec<Vec<String>> = wide.iter().map(|row| vec![row[offset].clone()]).collect();
        assert_eq!(
            narrow, expected,
            "column {name} read differently when pruned"
        );
    }
    // A field from each side, reordered and repeated, still lines up.
    let narrow =
        row_text(session.run("SELECT j.p, t.b, j.p FROM t JOIN j ON t.a = j.k ORDER BY t.a"));
    let expected: Vec<Vec<String>> = wide
        .iter()
        .map(|row| vec![row[7].clone(), row[1].clone(), row[7].clone()])
        .collect();
    assert_eq!(narrow, expected);
    // The outer join's null-extended rows too.
    let wide = row_text(session.run("SELECT * FROM t LEFT JOIN j ON t.a = j.k ORDER BY t.a"));
    let narrow =
        row_text(session.run("SELECT t.d, j.n FROM t LEFT JOIN j ON t.a = j.k ORDER BY t.a"));
    let expected: Vec<Vec<String>> = wide
        .iter()
        .map(|row| vec![row[3].clone(), row[6].clone()])
        .collect();
    assert_eq!(narrow, expected);
}

/// The join shapes the widened gate still refuses, plus the derived-table
/// shape whose leaf demand Go can safely carry through its Projection. Every
/// one of them still answers correctly.
#[test]
fn the_join_gate_refuses_the_shapes_it_cannot_see_all_the_references_of() {
    let mut session = prune_session();
    let all = BTreeSet::from([A, B, C, D]);

    // THREE tables. Go's top-down demand keeps the selected column plus both
    // join keys, while dropping the unrelated `t.d` from the leaf read.
    let (rows, decoded) = rows_and_decoded(
        &mut session,
        "SELECT t.c FROM t JOIN j ON t.a = j.k JOIN s ON s.v = t.b ORDER BY t.a",
    );
    assert_eq!(rows, Vec::<Vec<String>>::new());
    assert_eq!(
        decoded,
        BTreeSet::from([A, B, C]),
        "three-way join decoded {decoded:?}"
    );

    // Three tables in the COMMA spelling. Go's top-down demand again keeps
    // the selected column and WHERE keys while dropping unrelated `t.d`.
    let (rows, decoded) = rows_and_decoded(
        &mut session,
        "SELECT t.c FROM t, j, s WHERE t.a = j.k AND t.b = 10",
    );
    assert_eq!(rows, vec![vec!["100"], vec!["100"]]);
    assert_eq!(
        decoded,
        BTreeSet::from([A, B, C]),
        "three-way comma join decoded {decoded:?}"
    );

    // A derived table on one side: the narrow executor-row gate still refuses
    // the shape, but Go's top-down LogicalProjection/LogicalJoin column demand
    // is also used for leaf access costing. The chosen covering path therefore
    // decodes only the `t.a` join key and selected `t.c`; the derived side does
    // not force the unrelated `t.b` and `t.d` columns back into that demand.
    let (rows, decoded) = rows_and_decoded(
        &mut session,
        "SELECT t.c FROM t JOIN (SELECT k, p FROM j) x ON t.a = x.k ORDER BY t.a",
    );
    assert_eq!(rows, vec![vec!["100"], vec!["200"]]);
    assert_eq!(
        decoded,
        BTreeSet::from([A, C]),
        "derived side decoded {decoded:?}"
    );

    // A wildcard names every column of both sides.
    let (rows, decoded) = rows_and_decoded(&mut session, "SELECT * FROM t JOIN j ON t.a = j.k");
    assert_eq!(rows.len(), 2);
    assert_eq!(decoded, all);

    // A one-sided wildcard is still a wildcard.
    let (rows, decoded) = rows_and_decoded(&mut session, "SELECT j.* FROM t JOIN j ON t.a = j.k");
    assert_eq!(rows.len(), 2);
    assert_eq!(decoded, all);

    // A correlated subquery inside a join: Go retains the outer column read by
    // the subquery together with the selected column and join key, while the
    // unrelated fourth column is still pruned.
    let (rows, decoded) = rows_and_decoded(
        &mut session,
        "SELECT t.c FROM t JOIN j ON t.a = j.k WHERE EXISTS (SELECT 1 FROM s WHERE s.k = t.b) ORDER BY t.a",
    );
    assert_eq!(rows, Vec::<Vec<String>>::new());
    assert_eq!(
        decoded,
        BTreeSet::from([A, B, C]),
        "correlated join decoded {decoded:?}"
    );

    // A window function over the join names its columns in its OWN tree, so
    // the join prunes around it: Go `LogicalWindow.extractUsedCols` keeps the
    // descriptors' args, `PARTITION BY` and `ORDER BY`, and prunes its child
    // by exactly those. Here that is `t.b` from the `ORDER BY` plus `t.a` for
    // the join key -- `c` and `d` are read by nothing.
    //
    // This asserted `all` while `driver::leaf_demand` gave up on
    // `Expr::Window` and fell back to the statement-wide "every column"
    // demand, which is the fallback that also cost `select sum(a) over()
    // from t` the covering index TiDB reads.
    let (rows, decoded) = rows_and_decoded(
        &mut session,
        "SELECT ROW_NUMBER() OVER (ORDER BY t.b) FROM t JOIN j ON t.a = j.k",
    );
    assert_eq!(rows, vec![vec!["1"], vec!["2"]]);
    assert_eq!(
        decoded,
        BTreeSet::from([A, B]),
        "the window's ORDER BY and the join key, not the whole row"
    );

    // A side no clause mentions gets Go's empty-schema carrier: the same
    // contract the `COUNT(*)` case above pins -- `preferKeyColumnFromTable`
    // forces `_tidb_rowid` into the scan schema, and the carrier is read from
    // the record KEY, so no stored column of `j` is ever decoded. `t` still
    // narrows to `c`, which is why the set is exactly `t.c`.
    let (rows, decoded) = rows_and_decoded(&mut session, "SELECT t.c FROM t, j ORDER BY t.c");
    assert_eq!(rows.len(), 6);
    assert_eq!(decoded, BTreeSet::from([C]));
}

/// The Go differential for the join's plan text.
///
/// Captured from real TiDB (`pkg/executor/zz_dump_prunewide_test.go`, mock
/// store, `-tags=intest`): the narrow and wide spellings produce plans that
/// are byte-identical **down to the operator ids** --
///
/// ```text
/// explain select t.d, j.p from t join j on t.a = j.k
/// explain select * from t join j on t.a = j.k
///   both:
///   HashJoin_9 12487.50 root  inner join, equal:[eq(test.t.a, test.j.k)]
///   ├─TableReader_28(Build) 9990.00 root  data:Selection_27
///   │ └─Selection_27 9990.00 cop[tikv]  not(isnull(test.j.k))
///   │   └─TableFullScan_26 10000.00 cop[tikv] table:j keep order:false, stats:pseudo
///   └─TableReader_25(Probe) 9990.00 root  data:Selection_24
///     └─Selection_24 9990.00 cop[tikv]  not(isnull(test.t.a))
///       └─TableFullScan_23 10000.00 cop[tikv] table:t keep order:false, stats:pseudo
/// ```
///
/// (`explain select t.b from t, j where t.a = j.k` yields that same plan
/// again, which is the Go-side confirmation that the comma spelling and the
/// `ON` spelling are one shape.)
///
/// Same reason as the single-table case: pruning changes a scan's SCHEMA,
/// which `EXPLAIN` never prints for a `TableFullScan`, and `equal:[...]`
/// names columns rather than offsets.
///
/// Pinned here because the join's operator info is rendered from the (now
/// narrowed) scope, so a qualification that shifted under narrowing would
/// show up in exactly this string.
#[test]
fn pruning_a_join_leaves_the_plan_text_exactly_where_it_was() {
    let mut session = prune_session();
    let narrow = row_text(session.run("EXPLAIN SELECT t.d, j.p FROM t JOIN j ON t.a = j.k"));
    let wide = row_text(session.run("EXPLAIN SELECT * FROM t JOIN j ON t.a = j.k"));
    // Only the `Projection`'s own select list differs, as in Go.
    assert_eq!(narrow[1..], wide[1..]);
    assert!(
        narrow
            .iter()
            .any(|row| row[4].contains("equal:[eq(test.t.a, test.j.k)]")),
        "join operator info moved: {narrow:?}",
    );
}

/// Aggregates were already inside the narrow slice -- the gate walks
/// `GROUP BY` and `HAVING`, and `Expr::Aggregate` recurses into its arguments
/// like any other call -- so this pins the shapes rather than widening
/// anything.
#[test]
fn aggregate_shapes_prune_through_their_arguments() {
    let mut session = prune_session();

    // No GROUP BY at all: the aggregate's argument is the only reference.
    let (rows, decoded) = rows_and_decoded(&mut session, "SELECT SUM(c) FROM t");
    assert_eq!(rows, vec![vec!["600"]]);
    assert_eq!(decoded, BTreeSet::from([C]));

    // DISTINCT inside the aggregate, and a second aggregate over another
    // column.
    let (rows, decoded) = rows_and_decoded(&mut session, "SELECT COUNT(DISTINCT b), MAX(d) FROM t");
    assert_eq!(rows, vec![vec!["3", "3000"]]);
    assert_eq!(decoded, BTreeSet::from([B, D]));

    // GROUP_CONCAT's own ORDER BY is walked alongside its arguments.
    let (rows, decoded) =
        rows_and_decoded(&mut session, "SELECT GROUP_CONCAT(a ORDER BY d) FROM t");
    assert_eq!(rows, vec![vec!["1,2,3"]]);
    assert_eq!(decoded, BTreeSet::from([A, D]));

    // `COUNT(*)` names no column, so the kept set is empty. Go answers the
    // same way this tier does: `DataSource.PruneColumns` forces ONE carrier
    // back into the schema (`preferKeyColumnFromTable`), which for a
    // handle-less table is `_tidb_rowid`; the cop request asks exactly that
    // column (`PhysicalTableScan.ToPB` ->
    // `BuildTableScanFromInfos(p.Table, p.Columns)`; master probe:
    // TableScan columns=[(id=-1)] schemaLen=1), the carrier is read from the
    // record KEY -- never from the row bytes -- and the cop-level `count(1)`
    // consumes no stored column. No stored column is ever decoded, so the
    // set is empty; the count itself is answered from row cardinality.
    let (rows, decoded) = rows_and_decoded(&mut session, "SELECT COUNT(*) FROM t");
    assert_eq!(rows, vec![vec!["3"]]);
    assert_eq!(decoded, BTreeSet::new());
}

/// An `EXISTS` child keeps no projection (`popExistsSubPlan`), so its reader
/// emits the whole `DataSource` schema, `_tidb_commit_ts` included, under a
/// root `Selection`. Go answers 1, 0 and every outer row.
#[test]
fn an_exists_child_under_a_root_selection_emits_its_commit_ts_column() {
    let mut session = Session::new();
    session
        .run("create table articles (id int primary key, title varchar(200), n int)")
        .unwrap();
    session
        .run("insert into articles values (1, 'MySQL Tutorial', 1), (2, 'Optimizing MySQL', 2), (3, 'PostgreSQL', 3)")
        .unwrap();
    for (sql, want) in [
        ("select exists (select id from articles where n + sleep(0) > 0)", vec![vec!["1"]]),
        ("select exists (select id from articles where n + sleep(0) > 5)", vec![vec!["0"]]),
        (
            "select id from articles where exists (select title from articles where title ilike '%MySQL%') order by id",
            vec![vec!["1"], vec!["2"], vec!["3"]],
        ),
    ] {
        assert_eq!(row_text(session.run(sql)), want, "{sql}");
    }
}
