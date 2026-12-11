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

//! `mysql.expr_pushdown_blacklist`, `mysql.opt_rule_blacklist` and the
//! `ADMIN RELOAD` that publishes each.
//!
//! Queries are the source corpus's own:
//! `tests/integrationtest/t/black_list.test`.

use crate::tests_support::row_text;
use crate::Session;

/// The plan an `EXPLAIN` prints, one operator per line.
fn plan(session: &mut Session, sql: &str) -> String {
    row_text(session.run(&format!("EXPLAIN {sql}")))
        .into_iter()
        .map(|row| row.join(" | "))
        .collect::<Vec<_>>()
        .join("\n")
}

fn enum_fixture() -> Session {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t(a enum('a','b','c'), b enum('a','b','c'), c int, index idx(b,a))")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,1,1),(2,2,2),(3,3,3)")
        .unwrap();
    session
}

/// Both tables exist for a fresh store, and both accept ordinary DML.
///
/// Go creates them in `doDDLWorks` and leaves them EMPTY: only an upgrade
/// from a pre-v4 cluster seeds `expr_pushdown_blacklist`
/// (`writeDefaultExprPushDownBlacklist`).
#[test]
fn a_fresh_store_has_both_blacklist_tables_and_they_start_empty() {
    let mut session = Session::new();

    assert!(row_text(session.run("SELECT * FROM mysql.expr_pushdown_blacklist")).is_empty());
    assert!(row_text(session.run("SELECT * FROM mysql.opt_rule_blacklist")).is_empty());

    session
        .run("INSERT INTO mysql.expr_pushdown_blacklist VALUES ('<','tikv,tiflash,tidb','why')")
        .unwrap();
    assert_eq!(
        row_text(session.run("SELECT name, store_type, reason FROM mysql.expr_pushdown_blacklist")),
        vec![vec!["<", "tikv,tiflash,tidb", "why"]]
    );
    // The `store_type` default is Go's own column default.
    session
        .run("INSERT INTO mysql.expr_pushdown_blacklist(name) VALUES ('enum')")
        .unwrap();
    assert_eq!(
        row_text(
            session.run("SELECT store_type FROM mysql.expr_pushdown_blacklist WHERE name = 'enum'")
        ),
        vec![vec!["tikv,tiflash,tidb"]]
    );
}

/// Blacklisting a column TYPE removes the index path, not just the pushed
/// filter.
///
/// Go's `columnToPBExpr` refuses an `ENUM` column outright once `enum` is
/// blacklisted, and `DataSource.PredicatePushDown` filters predicates through
/// `PushDownExprs` BEFORE any access path is derived -- so the ranger never
/// sees the condition and the index it constrained stops being a candidate.
/// The condition still filters, from the `Selection` above the scan, so the
/// ROWS are unchanged.
#[test]
fn blacklisting_enum_drops_the_enum_index_path_and_keeps_the_rows() {
    let mut session = enum_fixture();

    let before = plan(&mut session, "SELECT * FROM t WHERE b = 'a'");
    assert!(
        before.contains("IndexRangeScan") && before.contains("range:[\"a\",\"a\"]"),
        "the enum index range is the starting point:\n{before}"
    );

    session
        .run("INSERT INTO mysql.expr_pushdown_blacklist(name) VALUES ('enum')")
        .unwrap();
    // Nothing changes until the reload: Go plans from the PUBLISHED copy.
    assert_eq!(plan(&mut session, "SELECT * FROM t WHERE b = 'a'"), before);

    session.run("ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST").unwrap();
    let after = plan(&mut session, "SELECT * FROM t WHERE b = 'a'");
    assert!(
        after.contains("TableFullScan") && !after.contains("IndexRangeScan"),
        "a blacklisted enum leaves no index path:\n{after}"
    );
    assert!(
        after.contains("eq(test.t.b, \"a\")"),
        "and the condition still filters:\n{after}"
    );
    assert_eq!(
        row_text(session.run("SELECT * FROM t WHERE b = 'a'")),
        vec![vec!["a", "a", "1"]]
    );

    // And it comes back.
    session
        .run("DELETE FROM mysql.expr_pushdown_blacklist")
        .unwrap();
    session.run("ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST").unwrap();
    assert_eq!(plan(&mut session, "SELECT * FROM t WHERE b = 'a'"), before);
}

/// An operator may name a function by the spelling they know.
///
/// Go's `funcName2Alias` rewrites `<` to `lt` while loading, so the two rows
/// the corpus writes -- `('<', ...)` and `('lt', ...)` -- blacklist the same
/// function and produce the same plan.
///
/// Both carry the corpus's own `'tikv,tiflash,tidb'`, and that is not
/// decoration: `IsPushDownEnabled(name, kv.UnSpecified)` masks against ALL
/// THREE store bits and refuses only when every one of them is set, so a row
/// naming `tikv` alone leaves the `kv.UnSpecified` question -- the one
/// `DataSource.PredicatePushDown` asks -- answered yes.
#[test]
fn the_operator_spelling_and_the_function_name_blacklist_the_same_function() {
    for name in ["<", "lt"] {
        let mut session = Session::new();
        session.run("CREATE TABLE t(a int, key ia(a))").unwrap();
        session.run("INSERT INTO t VALUES (1),(2),(3)").unwrap();

        let before = plan(&mut session, "SELECT * FROM t WHERE a < 3");
        assert!(
            before.contains("IndexRangeScan"),
            "`a < 3` ranges over `ia` to begin with:\n{before}"
        );

        session
            .run(&format!(
                "INSERT INTO mysql.expr_pushdown_blacklist VALUES \
                 ('{name}','tikv,tiflash,tidb','for test')"
            ))
            .unwrap();
        session.run("ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST").unwrap();

        let after = plan(&mut session, "SELECT * FROM t WHERE a < 3");
        assert!(
            !after.contains("IndexRangeScan"),
            "blacklisting `{name}` must remove the range:\n{after}"
        );
        assert_eq!(
            row_text(session.run("SELECT * FROM t WHERE a < 3")),
            vec![vec!["1"], vec!["2"]],
            "and `{name}` must not change the answer"
        );
    }
}

/// `mysql.opt_rule_blacklist` switches a logical rule off by its own
/// `Name()`.
///
/// Go's `isLogicalRuleDisabled` skips the rule entirely, so the `DataSource`
/// is handed no predicate at all and every path is a full scan --- while the
/// `WHERE` still filters from above.
#[test]
fn blacklisting_predicate_push_down_leaves_every_path_a_full_scan() {
    let mut session = Session::new();
    session.run("CREATE TABLE t(a int, key ia(a))").unwrap();
    session.run("INSERT INTO t VALUES (1),(2),(3)").unwrap();

    assert!(plan(&mut session, "SELECT * FROM t WHERE a < 3").contains("IndexRangeScan"));

    session
        .run("INSERT INTO mysql.opt_rule_blacklist VALUES ('predicate_push_down')")
        .unwrap();
    session.run("ADMIN RELOAD OPT_RULE_BLACKLIST").unwrap();

    let after = plan(&mut session, "SELECT * FROM t WHERE a < 3");
    assert!(
        !after.contains("IndexRangeScan"),
        "the rule is off, so no predicate reaches the ranger:\n{after}"
    );
    assert_eq!(
        row_text(session.run("SELECT * FROM t WHERE a < 3")),
        vec![vec!["1"], vec!["2"]]
    );

    session
        .run("DELETE FROM mysql.opt_rule_blacklist WHERE name='predicate_push_down'")
        .unwrap();
    session.run("ADMIN RELOAD OPT_RULE_BLACKLIST").unwrap();
    assert!(plan(&mut session, "SELECT * FROM t WHERE a < 3").contains("IndexRangeScan"));
}

/// An AGGREGATE is refused by its own name too.
///
/// Go asks the same question at the end of `CheckAggPushDown`
/// (`aggregation.go:263`): `ret = IsPushDownEnabled(aggFunc.Name,
/// storeType)`. Refusing it collapses the two-stage split -- a partial
/// `HashAgg` inside the coprocessor and a final one at the root -- back into
/// a single root aggregate over the whole scan.
#[test]
fn blacklisting_an_aggregate_function_keeps_the_whole_aggregate_at_the_root() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t(a int, b int, key ia(a))")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,1),(2,2),(3,3)")
        .unwrap();

    let before = plan(&mut session, "SELECT sum(b) FROM t GROUP BY a");
    assert!(
        before.contains("data:HashAgg") && before.contains("cop[tikv]"),
        "the split is the starting point:\n{before}"
    );

    session
        .run("INSERT INTO mysql.expr_pushdown_blacklist VALUES ('sum','tikv,tiflash,tidb','x')")
        .unwrap();
    session.run("ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST").unwrap();

    let after = plan(&mut session, "SELECT sum(b) FROM t GROUP BY a");
    assert!(
        !after.contains("data:HashAgg") && after.matches("HashAgg").count() == 1,
        "a blacklisted aggregate stays whole at the root:\n{after}"
    );
    assert!(
        after.contains("funcs:sum(Column#8)")
            && after.contains("cast(test.t.b, decimal(10,0) BINARY)->Column#8"),
        "and it is still one aggregate over the scanned column:\n{after}"
    );
    let mut rows = row_text(session.run("SELECT sum(b) FROM t GROUP BY a"));
    rows.sort();
    assert_eq!(rows, vec![vec!["1"], vec!["2"], vec!["3"]]);
}

/// A reload on ONE connection changes what every other connection plans.
///
/// Go's blacklists are package-level (`expression.DefaultExprPushDownBlacklist`,
/// `plannercore.DefaultDisabledLogicalRulesList`), so their scope is one
/// SERVER. A front end that opens more than one session hands them all the
/// same [`tidb_executor::blacklist::PushdownBlacklists`] handle to reproduce that.
#[test]
fn a_reload_on_one_session_changes_what_another_plans() {
    let shared = tidb_executor::blacklist::PushdownBlacklists::default();

    let mut writer = Session::new();
    let catalog = writer.shared_catalog();
    writer.attach_pushdown_blacklists(shared.clone());
    writer
        .run("CREATE TABLE t(a enum('a','b','c'), b int, index ia(a))")
        .unwrap();

    let mut reader = Session::with_catalog(crate::SharedCatalog::clone(&catalog));
    reader.attach_pushdown_blacklists(shared.clone());
    assert!(
        plan(&mut reader, "SELECT * FROM t WHERE a = 'a'").contains("IndexRangeScan"),
        "the reader ranges over the enum index to begin with"
    );

    writer
        .run("INSERT INTO mysql.expr_pushdown_blacklist(name) VALUES ('enum')")
        .unwrap();
    writer.run("ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST").unwrap();

    let after = plan(&mut reader, "SELECT * FROM t WHERE a = 'a'");
    assert!(
        !after.contains("IndexRangeScan"),
        "the OTHER session must see the reload:\n{after}"
    );
}

#[test]
fn tikv_only_blacklist_keeps_ordinary_scan_residuals_at_root() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE residual_policy(id bigint primary key,a bigint,b bigint,key ia(a))")
        .unwrap();
    session
        .run("INSERT INTO residual_policy VALUES (1,1,1),(2,1,3),(3,2,5)")
        .unwrap();
    let queries = [
        (
            "SELECT id FROM residual_policy IGNORE INDEX(ia) WHERE b+1>2",
            vec![vec!["2"], vec!["3"]],
        ),
        (
            "SELECT id FROM residual_policy FORCE INDEX(ia) WHERE a=1 AND id+1>2",
            vec![vec!["2"]],
        ),
        (
            "SELECT b FROM residual_policy FORCE INDEX(ia) WHERE a=1 AND b+1>2",
            vec![vec!["3"]],
        ),
        (
            "SELECT id FROM residual_policy FORCE INDEX(ia) WHERE a=1 AND id+1>2 AND id+2<6",
            vec![vec!["2"]],
        ),
        (
            "SELECT b FROM residual_policy FORCE INDEX(ia) WHERE a=1 AND id+1>2 AND id+2<6 AND b+2<6",
            vec![vec!["3"]],
        ),
    ];
    session
        .run("INSERT INTO mysql.expr_pushdown_blacklist VALUES ('gt','tikv','test')")
        .unwrap();
    session.run("ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST").unwrap();
    for (query, expected) in queries {
        let plan = row_text(session.run(&format!("EXPLAIN {query}")));
        assert!(
            plan.iter().any(|row| row[0].contains("Selection")
                && row[2] == "root"
                && row[4].contains("gt(")),
            "{query}: {plan:?}"
        );
        assert!(
            plan.iter()
                .all(|row| row[2] != "cop[tikv]" || !row[4].contains("gt(")),
            "{query}: {plan:?}"
        );
        if query.contains("FORCE INDEX") {
            assert!(
                plan.iter().any(|row| row[0].contains("IndexRangeScan")),
                "{plan:?}"
            );
        }
        let expected_rows = if query.contains("AND b+2<6") {
            "5.12"
        } else if query.contains("AND id+2<6") {
            "6.40"
        } else if query.contains("FORCE INDEX") {
            "8.00"
        } else {
            "8000.00"
        };
        assert!(
            plan.iter().any(|row| row[0].contains("Selection")
                && row[1] == expected_rows
                && row[2] == "root"),
            "Go residual estimate: {plan:?}"
        );
        assert_eq!(row_text(session.run(query)), expected);
    }
}

#[test]
fn analyzed_root_filter_uses_table_histogram_population() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE analyzed_residual(id bigint primary key,a bigint,b bigint,key ia(a))")
        .unwrap();
    session
        .run("INSERT INTO analyzed_residual VALUES (1,1,1),(2,1,3),(3,2,5)")
        .unwrap();
    session
        .run("ANALYZE TABLE analyzed_residual ALL COLUMNS")
        .unwrap();
    session
        .run("INSERT INTO mysql.expr_pushdown_blacklist VALUES ('gt','tikv','test')")
        .unwrap();
    session.run("ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST").unwrap();
    let query = "SELECT b FROM analyzed_residual FORCE INDEX(ia) WHERE a=1 AND b>2";
    let rows = row_text(session.run(&format!("EXPLAIN {query}")));
    assert!(
        rows.iter()
            .any(|row| row[0].contains("Selection") && row[1] == "1.33" && row[2] == "root"),
        "{rows:?}"
    );
    assert!(
        rows.iter()
            .any(|row| row[0].contains("IndexLookUp") && row[1] == "2.00"),
        "{rows:?}"
    );
    assert_eq!(row_text(session.run(query)), vec![vec!["3"]]);
}

/// Go's `LoadExprPushdownBlacklist` and `LoadOptRuleBlacklist` read through
/// `ExecRestrictedSQL(ctx, nil, ...)`, which runs on an internal session in
/// its own transaction (`withRestrictedSQLExecutor` -> `getInternalSession`):
/// an `ADMIN RELOAD` inside an open transaction sees committed rows, not that
/// transaction's own uncommitted ones.
#[test]
fn admin_reload_reads_committed_rows_not_the_open_transaction() {
    let mut session = Session::new();
    session.run("BEGIN").unwrap();
    session
        .run("INSERT INTO mysql.expr_pushdown_blacklist VALUES ('abs','tikv','why')")
        .unwrap();
    session
        .run("INSERT INTO mysql.opt_rule_blacklist VALUES ('decorrelate')")
        .unwrap();
    session.run("ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST").unwrap();
    session.run("ADMIN RELOAD OPT_RULE_BLACKLIST").unwrap();
    let (expressions, rules) = session.debug_blacklists();
    assert!(expressions.is_empty(), "{expressions:?}");
    assert!(rules.is_empty(), "{rules:?}");

    session.run("COMMIT").unwrap();
    session.run("ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST").unwrap();
    session.run("ADMIN RELOAD OPT_RULE_BLACKLIST").unwrap();
    let (expressions, rules) = session.debug_blacklists();
    assert_eq!(
        expressions.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(),
        vec!["abs"]
    );
    assert_eq!(rules, vec!["decorrelate"]);
}

/// Go `DoOptimize` over a write's read checks `isLogicalRuleDisabled` as a
/// query's does. Go tidb-server capture over two empty tables: blacklisting
/// `join_reorder` takes the multi-table DELETE's join from `HashJoin_11` to
/// `HashJoin_9`, the multi-table UPDATE's from `HashJoin_10` to `HashJoin_8`
/// and the `IN` DELETE's from `HashJoin_14` to `HashJoin_10`;
/// `predicate_push_down` leaves the DELETE a `Selection_12` over its join.
#[test]
fn a_write_reads_under_the_optimizer_rule_blacklist_like_go() {
    // Pinned from Go's classic kernel: NextGen runs autocommit DML
    // pessimistically (Go `DefaultPessimisticTxn`), which changes what it pins.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let mut session = Session::new();
    session.run("CREATE TABLE do2 (a INT, b INT)").unwrap();
    session.run("CREATE TABLE dt (a INT, b INT, KEY (b))").unwrap();
    let below_root = |session: &mut Session, sql: &str| {
        row_text(session.run(&format!("EXPLAIN {sql}")))[1][0]
            .trim_start_matches(['└', '─', '├', '│', ' '])
            .to_owned()
    };
    let delete = "DELETE dt FROM dt JOIN do2 ON do2.b = dt.b";
    let update = "UPDATE dt JOIN do2 ON do2.b = dt.b SET dt.a = 1";
    let delete_in = "DELETE FROM dt WHERE b IN (SELECT b FROM do2)";
    assert_eq!(below_root(&mut session, delete), "HashJoin_11");
    assert_eq!(below_root(&mut session, update), "HashJoin_10");
    assert_eq!(below_root(&mut session, delete_in), "HashJoin_14");
    for (rule, expected) in [
        ("join_reorder", ["HashJoin_9", "HashJoin_8", "HashJoin_10"]),
        ("predicate_push_down", ["Selection_12", "Projection_11", "HashJoin_14"]),
    ] {
        session.run("DELETE FROM mysql.opt_rule_blacklist").unwrap();
        session
            .run(&format!("INSERT INTO mysql.opt_rule_blacklist VALUES ('{rule}')"))
            .unwrap();
        session.run("ADMIN RELOAD OPT_RULE_BLACKLIST").unwrap();
        let got = [delete, update, delete_in].map(|sql| below_root(&mut session, sql));
        assert_eq!(got, expected, "{rule}");
    }
}

/// Go's DataSource keeps `_tidb_commit_ts` when `column_prune` is blacklisted,
/// and an index join's inner IndexLookUp carries it through to the Projection
/// above. Go tidb-server capture: both joins answer their two rows.
#[test]
fn an_index_join_reads_an_unpruned_commit_ts_column_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE do2 (a INT, b INT)").unwrap();
    session.run("CREATE TABLE dt (a INT, b INT, KEY (b))").unwrap();
    session.run("INSERT INTO do2 VALUES (1, 1), (2, 2)").unwrap();
    session.run("INSERT INTO dt VALUES (1, 1), (2, 2), (3, 3)").unwrap();
    session.run("INSERT INTO mysql.opt_rule_blacklist VALUES ('column_prune')").unwrap();
    session.run("ADMIN RELOAD OPT_RULE_BLACKLIST").unwrap();
    let sorted = |session: &mut Session, sql: &str| {
        let mut rows = row_text(session.run(sql));
        rows.sort();
        rows
    };
    let plan = plan(&mut session, "SELECT /*+ INL_JOIN(dt) */ dt._tidb_rowid FROM dt JOIN do2 ON do2.b = dt.b");
    assert!(plan.contains("IndexLookUp"), "{plan}");
    assert_eq!(
        sorted(&mut session, "SELECT /*+ INL_JOIN(dt) */ dt._tidb_rowid FROM dt JOIN do2 ON do2.b = dt.b"),
        [["1"], ["2"]]
    );
    assert_eq!(
        sorted(&mut session, "SELECT /*+ INL_JOIN(dt) */ dt.a, dt.b FROM dt JOIN do2 ON do2.b = dt.b"),
        [["1", "1"], ["2", "2"]]
    );
}

