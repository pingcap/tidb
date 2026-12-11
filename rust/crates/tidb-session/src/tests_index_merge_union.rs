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

//! OR (union) IndexMerge partials over the table path: Go
//! `accessPathsForConds` builds an `IsCommonHandlePath` partial for a
//! clustered composite primary key, ranged over the PRIMARY index's columns,
//! and keeps a partial whose range is empty.

use crate::tests_support::row_text;
use crate::Session;

fn plan_tree(session: &mut Session, sql: &str) -> Vec<String> {
    row_text(session.run(&format!("explain format='plan_tree' {sql}")))
        .into_iter()
        .map(|row| format!("{} {} {}", row[0].trim(), row[2], row[3]))
        .collect()
}

/// `planner/core/casetest/index/index.test`'s clustered `t1`: each OR branch
/// on the primary key is a TableRangeScan partial, as TiDB records. Before,
/// only an integer handle could serve a branch, so the union was never built
/// and the whole table was read.
#[test]
fn a_clustered_common_handle_serves_an_or_branch() {
    let mut session = Session::new();
    session.run("set tidb_enable_clustered_index=on").unwrap();
    session
        .run("create table t1 (a int, b varchar(20), c decimal(40,10), d int, primary key(a,b), key(c))")
        .unwrap();
    session
        .run(r#"insert into t1 values (1,"111",1.1,11), (2,"222",2.2,12), (3,"333",3.3,13)"#)
        .unwrap();
    assert_eq!(
        plan_tree(
            &mut session,
            "select /*+ use_index_merge(t1 primary, c) */ * from t1 where t1.a >= 1 or t1.c = 2.2"
        ),
        vec![
            "IndexMerge  type: union",
            "├─TableRangeScan(Build) table:t1 range:[1,+inf], keep order:false, stats:pseudo",
            "├─IndexRangeScan(Build) table:t1, index:c(c) range:[2.2000000000,2.2000000000], keep order:false, stats:pseudo",
            "└─TableRowIDScan(Probe) table:t1 keep order:false, stats:pseudo",
        ]
    );
    assert_eq!(
        plan_tree(
            &mut session,
            "select /*+ use_index_merge(t1 primary, c) */ * from t1 where t1.a = 1 and t1.b = '111' or t1.c = 3.3"
        )[1],
        r#"├─TableRangeScan(Build) table:t1 range:[1 "111",1 "111"], keep order:false, stats:pseudo"#
    );
    assert_eq!(
        row_text(session.run(
            "select /*+ use_index_merge(t1 primary, c) */ a from t1 \
             where t1.a = 1 and t1.b = '111' or t1.c = 3.3 order by a"
        )),
        vec![vec!["1"], vec!["3"]]
    );
}

/// `planner/core/indexmerge_path.test`'s TestIssue52395, as TiDB records it.
/// The empty `col_38` range is still a partial (Go drops only a full range),
/// named TableFullScan as Go's `IsFullScan` names a scan with no ranges; it
/// had disqualified the union. It reads no keys, as Go's partial table
/// worker does (read as a full scan it returned both rows). The Projection's 7.32 rows are Go's
/// `Selectivity` with the MV index estimating `json_contains` (10 of 10000
/// rows, `getMaskAndSelectivityForMVIndex`) and the empty range clamped to
/// one row; `idx_17` leads with its hidden column, which the statistics
/// collection must resolve against every table column, not the pruned
/// schema. Before, the OR fell to the 0.8 default: 5325.47 rows.
#[test]
fn an_empty_common_handle_range_stays_an_or_partial() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE t (col_37 json DEFAULT NULL, \
             col_38 timestamp NOT NULL DEFAULT '2010-07-09 00:00:00', \
             UNIQUE KEY idx_14 (col_38,(cast(col_37 as unsigned array))), \
             PRIMARY KEY (col_38) /*T![clustered_index] CLUSTERED */, \
             UNIQUE KEY idx_17 ((cast(col_37 as unsigned array)),col_38))",
        )
        .unwrap();
    session
        .run("INSERT INTO t VALUES ('[6085355592952464235]','1971-01-16 00:00:00'), (NULL,'1980-06-27 00:00:00')")
        .unwrap();
    let sql = "SELECT /*+ use_index_merge(t)*/ MIN(col_37) FROM t \
               WHERE col_38 BETWEEN '1984-12-13' AND '1975-01-28' \
               OR JSON_CONTAINS(col_37, '138480458355390957') \
               GROUP BY col_38 HAVING col_38 != '1988-03-22'";
    let rows = row_text(session.run(&format!("explain format='brief' {sql}")))
        .into_iter()
        .map(|row| format!("{} {} {}", row[0].trim(), row[1], row[3]))
        .collect::<Vec<_>>();
    assert_eq!(
        rows,
        vec![
            "Projection 7.32 ",
            "└─IndexMerge 6.66 ",
            "├─TableFullScan(Build) 0.00 table:t",
            "├─IndexRangeScan(Build) 10.00 table:t, index:idx_17(cast(`col_37` as unsigned array), col_38)",
            "└─Selection(Probe) 6.66 ",
            "└─TableRowIDScan 10.00 table:t",
        ]
    );
    assert!(row_text(session.run(sql)).is_empty());
}

/// `executor/explain.test`'s TestIssue49605: Go walks `PossibleAccessPaths`
/// with the table path first and `cmpAlternatives` keeps the first of equal
/// alternatives, so `h > 240817` reads through the clustered PRIMARY as a
/// TableRangeScan rather than the `idx_23 (h, f)` that ties with it; without
/// STREAM_AGG that union costs more than reading the table.
#[test]
fn a_table_partial_wins_a_tie_against_an_index() {
    let mut session = Session::new();
    session.run(r#"CREATE TABLE `t` (`a` mediumint(9) NOT NULL,`b` year(4) NOT NULL,`c` varbinary(62) NOT NULL,`d` text COLLATE utf8mb4_unicode_ci NOT NULL,`e` tinyint(4) NOT NULL DEFAULT '115',`f` smallint(6) DEFAULT '2675',`g` date DEFAULT '1981-09-17',`h` mediumint(8) unsigned NOT NULL,`i` varchar(384) CHARACTER SET gbk COLLATE gbk_bin DEFAULT NULL,UNIQUE KEY `idx_23` (`h`,`f`),PRIMARY KEY (`h`,`a`) /*T![clustered_index] CLUSTERED */,UNIQUE KEY `idx_25` (`h`,`i`(5),`e`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin PARTITION BY HASH (`h`) PARTITIONS 1"#).unwrap();
    session.run(r#"INSERT INTO `t` VALUES (2065948,1999,_binary '8jxN','rf',-54,-5656,'1987-07-03',259254,'7me坨'),(-8248164,2024,_binary 'zA5A','s)DAkX3',-93,-12983,'2027-12-18',299573,'LUf咲'),(-6131509,2023,_binary 'xdex#Y2','1th%h',-51,19149,'2013-10-28',428279,'矷莒X'),(7545837,1998,_binary 'PCVO','&(lJw6',30,4093,'1987-07-03',736235,'腏@TOIJ'),(-7449472,2029,_binary 'B7&jrl','EjbFfX!',80,-7590,'2011-11-03',765580,'堮ZQF_'),(-7176200,1988,_binary 'tiPglv7mX_#','CnCtNb',-25,NULL,'1987-07-03',842956,'Gq羣嗳殓'),(-115168,2036,_binary 'BqmX$-4It','!8#dvH',82,18787,'1991-09-20',921706,'椉2庘v'),(6665100,1987,_binary '4IJgk0fr4','(D',-73,28628,'1987-07-03',1149668,'摔玝S渉'),(-4065661,2021,_binary '8G%','xDO39xw#',-107,17356,'1970-12-20',1316239,'+0c35掬-阗'),(7622462,1990,_binary '&o+)s)D0','kjoS9Dzld',84,688,'1987-07-03',1403663,'$H鍿_M~'),(5269354,2018,_binary 'wq9hC8','s8XPrN+',-2,-31272,'2008-05-26',1534517,'y椁n躁Q'),(2065948,1982,_binary '8jxNjbksV','g$+i4dg',11,19800,'1987-07-03',1591457,'z^+H~薼A'),(4076971,2024,_binary '&!RrsH','7Mpvk',-63,-632,'2032-10-28',1611011,'鬰+EXmx'),(3522062,1981,_binary ')nq#!UiHKk8','j~wFe77ai',50,6951,'1987-07-03',1716854,'J'),(7859777,2012,_binary 'PBA5xgJ&G&','UM7o!u',18,-5978,'1987-07-03',1967012,'e)浢L獹'),(2065948,2028,_binary '8jxNjbk','JmsEki9t4',51,12002,'2017-12-23',1981288,'mp氏襚')"#).unwrap();
    assert_eq!(
        plan_tree(
            &mut session,
            r#"SELECT /*+ AGG_TO_COP() STREAM_AGG()*/ (NOT (`t`.`i`>=_UTF8MB4'j筧8') OR NOT (`t`.`i`=_UTF8MB4'暈lH忧ll6')) IS TRUE,MAX(`t`.`e`) AS `r0`,QUOTE(`t`.`i`) AS `r1` FROM `t` WHERE `t`.`h`>240817 OR `t`.`i` BETWEEN _UTF8MB4'WVz' AND _UTF8MB4'G#駧褉ZC領*lov' GROUP BY `t`.`i`"#
        )[3..],
        [
            "└─IndexMerge partition:all type: union",
            "├─TableRangeScan(Build) table:t range:(240817,+inf], keep order:false, stats:pseudo",
            "├─IndexFullScan(Build) table:t, index:idx_25(h, i, e) keep order:false, stats:pseudo",
            "└─TableRowIDScan(Probe) table:t keep order:false, stats:pseudo",
        ]
    );
    assert_eq!(
        plan_tree(&mut session, r#"SELECT /*+ AGG_TO_COP() */ (NOT (`t`.`i`>=_UTF8MB4'j筧8') OR NOT (`t`.`i`=_UTF8MB4'暈lH忧ll6')) IS TRUE,MAX(`t`.`e`) AS `r0`,QUOTE(`t`.`i`) AS `r1` FROM `t` WHERE `t`.`h`>240817 OR `t`.`i` BETWEEN _UTF8MB4'WVz' AND _UTF8MB4'G#駧褉ZC領*lov' GROUP BY `t`.`i`"#).last().map(String::as_str),
        Some("└─TableFullScan table:t keep order:false, stats:pseudo")
    );
}

/// `planner/core/casetest/integration.test`'s `t1`, plans captured from Go on
/// this branch. Without an index-merge hint Go's `generateOtherIndexMerge`
/// keeps its merges only when every condition can be pushed down, deleting
/// them in place while advancing its index, so of two (or three) OR merges
/// only the second survives. The `from_base64` no engine can evaluate stays
/// in the Selection above the DataSource, and Go's
/// `extractFiltersForIndexMerge` drops it from the merge's table filters
/// rather than adding a second root Selection.
#[test]
fn an_unpushable_condition_keeps_only_go_s_surviving_merges() {
    let mut session = Session::new();
    session
        .run("create table t1(c1 varchar(100), c2 varchar(100), key(c1), key(c2), c3 varchar(100))")
        .unwrap();
    session
        .run("insert into t1 values('ab', '10', '10')")
        .unwrap();
    assert_eq!(
        plan_tree(
            &mut session,
            "select 1 from t1 where c1 = 'de' or c2 = '10' and from_base64(to_base64(c1)) = 'ab'"
        )[2..],
        [
            "└─TableReader  data:TableFullScan",
            "└─TableFullScan table:t1 keep order:false, stats:pseudo",
        ]
    );
    assert_eq!(
        plan_tree(
            &mut session,
            "select /*+ use_index_merge(t1) */ 1 from t1 where c1 = 'de' or c2 = '10' and from_base64(to_base64(c1)) = 'ab'"
        )[2],
        "└─IndexMerge  type: union"
    );
    let survivor = [
        "Projection  1->Column",
        r#"└─Selection  eq(from_base64(test.t1.c3), "ab")"#,
        "└─IndexMerge  type: union",
        r#"├─IndexRangeScan(Build) table:t1, index:c1(c1) range:["x","x"], keep order:false, stats:pseudo"#,
        r#"├─IndexRangeScan(Build) table:t1, index:c2(c2) range:["y","y"], keep order:false, stats:pseudo"#,
    ];
    assert_eq!(
        plan_tree(
            &mut session,
            "select 1 from t1 where (c1 = 'de' or c2 = '10') and (c1 = 'x' or c2 = 'y') and from_base64(c3) = 'ab'"
        )[..5],
        survivor
    );
    assert_eq!(
        plan_tree(
            &mut session,
            "select 1 from t1 where (c1 = 'de' or c2 = '10') and (c1 = 'x' or c2 = 'y') and (c1 = 'p' or c2 = 'q') and from_base64(c3) = 'ab'"
        )[..5],
        survivor
    );
    // The dropped table filter is still evaluated by the Selection above.
    let filtered = |value: &str| {
        format!(
            "select c1 from t1 where (c1 = 'ab' or c2 = 'x') and (c1 = 'y' or c2 = '10') \
             and from_base64(to_base64(c3)) = '{value}'"
        )
    };
    assert_eq!(row_text(session.run(&filtered("10"))), vec![vec!["ab"]]);
    assert!(row_text(session.run(&filtered("ab"))).is_empty());
    // Fix control 52869 OFF: an index path with access conditions turns the
    // merges off too.
    session
        .run("set @@tidb_opt_fix_control = '52869:OFF'")
        .unwrap();
    assert_eq!(
        plan_tree(
            &mut session,
            "select 1 from t1 where (c1 = 'de' or c2 = '10') and c1 > 'a'"
        )[1],
        "└─TableReader  data:Selection"
    );
    assert_eq!(
        plan_tree(
            &mut session,
            "select 1 from t1 where (c1 = 'de' or c2 = '10') and c3 = 'a'"
        )[1],
        "└─IndexMerge  type: union"
    );
}

/// Go `TestOrderedIndexMergeLimitCost` (Go master 507265f23b): an ordered
/// union consumes all its partial scans before its first lookup, so a LIMIT
/// above it with residual table filters discounts the lookups but not the
/// partial scans; without the residual filter the limit is embedded, and an
/// unordered union still streams.
#[test]
fn test_ordered_index_merge_limit_cost() {
    let mut tk = Session::new();
    tk.run("use test").unwrap();
    tk.run("create table t (id int primary key, a int, b int, k int, r int, key ia(a, k), key ib(b, k), key ik(k))").unwrap();
    let values: Vec<String> = (0..256).map(|i| format!("({i},{},{},{i},{})", i % 10, i % 11, i % 2)).collect();
    tk.run(&format!("insert into t values {}", values.join(","))).unwrap();
    tk.run("analyze table t").unwrap();
    // The old estimate favors an ordered union even though its k < 255
    // branch must be exhausted before the first lookup.
    tk.run("set tidb_opt_fix_control='52869:ON'").unwrap();
    let plan = plan_tree(&mut tk, "select * from t where (k<255 or (b=2 and k>=255)) and r=1 order by k desc, id desc limit 1");
    assert!(plan.iter().any(|row| row.contains("IndexLookUp")), "{plan:?}");

    let keep_order =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/planner/core/forceIndexMergeKeepOrder", "return(true)");
    let verbose = |tk: &mut Session, sql: &str| row_text(tk.run(&format!("explain format=verbose {sql}")));
    let number = |value: &str| value.parse::<f64>().unwrap();
    for version in [1, 2] {
        tk.run(&format!("set tidb_cost_model_version={version}")).unwrap();
        for direction in ["asc", "desc"] {
            let case = format!("v{version}/{direction}");
            let query =
                format!("select /*+ use_index_merge(t, ia, ib) */ * from t where (a=1 or b=1) and r=1 order by k {direction}");
            let full = verbose(&mut tk, &query);
            let limited = verbose(&mut tk, &format!("{query} limit 1"));
            assert!(limited[0][0].contains("Limit"), "{case}: {limited:?}");
            assert!(limited[1][0].contains("IndexMerge"), "{case}: {limited:?}");
            assert!(limited[1][5].contains("type: union"), "{case}");
            assert!(!limited[1][5].contains("limit embedded"), "{case}");
            for i in 1..=2 {
                assert!(full[i][0].contains("IndexRangeScan"), "{case}: {full:?}");
                assert!(limited[i + 1][0].contains("IndexRangeScan"), "{case}: {limited:?}");
                assert!(limited[i + 1][5].contains("keep order:true"), "{case}");
                // The blocking ordered union reads every index candidate.
                assert_eq!(full[i][1], limited[i + 1][1], "{case}: LIMIT must not discount blocking index candidates");
                assert_eq!(full[i][2], limited[i + 1][2], "{case}: LIMIT must not discount blocking index scan cost");
            }
            assert!(
                number(&limited[limited.len() - 1][1]) < number(&full[full.len() - 1][1]),
                "{case}: table lookups can still stop after residual filters pass"
            );

            // An ordered single-index lookup streams its candidates.
            let lookup = format!("select * from t use index(ik) where (a=1 or b=1) and r=1 order by k {direction}");
            let lookup_full = verbose(&mut tk, &lookup);
            let lookup_limited = verbose(&mut tk, &format!("{lookup} limit 1"));
            assert!(lookup_limited[1][0].contains("IndexLookUp"), "{case}: {lookup_limited:?}");
            assert!(lookup_limited[2][0].contains("IndexFullScan"), "{case}");
            assert!(lookup_limited[2][5].contains("keep order:true"), "{case}");
            assert!(number(&lookup_limited[2][1]) < number(&lookup_full[1][1]), "{case}");
            assert!(number(&lookup_limited[0][2]) < number(&lookup_full[0][2]), "{case}");
            assert_eq!(
                row_text(tk.run(&format!("{query} limit 1"))),
                row_text(tk.run(&format!("{lookup} limit 1"))),
                "{case}"
            );

            // Without the residual filter, an embedded limit bounds the candidates.
            let unfiltered = query.replacen(" and r=1", "", 1);
            let embedded = verbose(&mut tk, &format!("{unfiltered} limit 1"));
            assert!(embedded[0][0].contains("IndexMerge"), "{case}: {embedded:?}");
            assert!(embedded[0][5].contains("limit embedded(offset:0, count:1)"), "{case}");
            assert!(number(&embedded[0][2]) < number(&limited[0][2]), "{case}");
            // A cop task without residual filters keeps the limit's expected
            // count for its partial scans too (Go's `partialScanProp` is `prop`).
            let unbounded = verbose(&mut tk, &unfiltered);
            let scans = |plan: &[Vec<String>]| -> Vec<f64> {
                plan.iter().filter(|row| row[0].contains("IndexRangeScan")).map(|row| number(&row[1])).collect()
            };
            let (embedded_scans, unbounded_scans) = (scans(&embedded), scans(&unbounded));
            assert_eq!(embedded_scans.len(), 2, "{case}: {embedded:?}");
            assert_eq!(unbounded_scans.len(), 2, "{case}: {unbounded:?}");
            for (bounded, all) in embedded_scans.iter().zip(&unbounded_scans) {
                assert!(bounded < all, "{case}: {embedded:?} {unbounded:?}");
            }
        }
    }

    // An unordered union streams candidates even with residual table filters.
    drop(keep_order);
    let scan_rows = |tk: &mut Session, sql: &str| {
        let rows: Vec<Vec<String>> = verbose(tk, sql).into_iter().filter(|row| row[0].contains("IndexRangeScan")).collect();
        assert_eq!(rows.len(), 2, "{sql}: {rows:?}");
        rows.iter()
            .map(|row| {
                assert!(row[5].contains("keep order:false"), "{sql}");
                number(&row[1])
            })
            .sum::<f64>()
    };
    let unordered = "select /*+ use_index_merge(t, ia, ib) */ * from t where (a=1 or b=1) and r=1";
    assert!(scan_rows(&mut tk, &format!("{unordered} limit 1")) < scan_rows(&mut tk, unordered));
}
